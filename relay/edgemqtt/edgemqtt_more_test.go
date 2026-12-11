package edgemqtt

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/redis/go-redis/v9"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/agentruntime-io/agentruntime-mcp-go/relay/edgeredis"
)

// A client that stops sending is dropped after 1.5 × keepalive, and the session reports heartbeat_timeout.
func TestKeepaliveDrop(t *testing.T) {
	keepaliveFloor = 1
	t.Cleanup(func() { keepaliveFloor = MinKeepalive })
	e := newEnv(t, "")
	c := newClient(t, dialWS(t, e), 4)
	if ack := c.connect("ep_1", key1, true, 1); ack.ReasonCode != 0 {
		t.Fatalf("connack %d", ack.ReasonCode)
	}
	c.subscribe(DownTopic("ep_1"))
	c.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"hello","fw":"ka","capabilities":`+testCaps+`}`)
	c.frameOf("welcome")
	// No PINGREQ from here on.
	c.expectEnd()
	waitFor(t, "offline", func() bool { cs, _, _ := e.be.snapshot(); return len(cs) == 2 })
	cs, _, _ := e.be.snapshot()
	if cs[1].Status != relay.EdgeOffline || cs[1].Reason != "heartbeat_timeout" || cs[1].Transport != relay.EdgeTransportMQTT {
		t.Fatalf("offline %+v, want heartbeat_timeout over mqtt", cs[1])
	}
}

// A client that sends PINGREQ within its keepalive stays connected; the relay sends it no ping frames.
func TestKeepaliveKeepsConnectionNoPingFrames(t *testing.T) {
	keepaliveFloor = 1
	t.Cleanup(func() { keepaliveFloor = MinKeepalive })
	e := newEnv(t, "")
	c := newClient(t, dialWS(t, e), 4)
	if ack := c.connect("ep_1", key1, true, 1); ack.ReasonCode != 0 {
		t.Fatalf("connack %d", ack.ReasonCode)
	}
	c.subscribe(DownTopic("ep_1"))
	c.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"hello","fw":"ka","capabilities":`+testCaps+`}`)
	c.frameOf("welcome")
	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		c.send(packetsPingreq())
		time.Sleep(400 * time.Millisecond)
	}
	if !e.srv.EdgeConnected("ep_1") {
		t.Fatal("dropped although it pinged")
	}
	for {
		select {
		case pk := <-c.in:
			if strings.Contains(string(pk.Payload), `"ping"`) {
				t.Fatalf("relay sent a ping frame over MQTT: %s", pk.Payload)
			}
			continue
		default:
		}
		break
	}
}

// Phase 3 registry: a command sent on a task that does not hold the MQTT device reaches it through the task that
// does. Needs EDGE_TEST_REDIS_ADDR.
func TestCrossTaskCommandToMQTTDevice(t *testing.T) {
	addr := os.Getenv("EDGE_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("EDGE_TEST_REDIS_ADDR not set; the cross-task test needs a Redis")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("redis %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	prefix := "edgemqtttest:" + uuid.NewString()[:8] + ":"
	be := newFakeBackend()
	newTask := func(id string, mqttOn bool) (*relay.Server, *Broker, *httptest.Server) {
		reg, err := edgeredis.New(edgeredis.Options{Client: rdb, Prefix: prefix, TaskID: id, TTL: 30 * time.Second, Logf: t.Logf})
		if err != nil {
			t.Fatal(err)
		}
		srv := relay.NewServer(relay.ServerConfig{AuthToken: "relay-token", EdgeBackend: be, EdgeMQTTWebSocket: mqttOn})
		if err := srv.SetEdgeRegistry(reg); err != nil {
			t.Fatal(err)
		}
		b, err := Attach(srv)
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		srv.RegisterRoutes(mux)
		ts := httptest.NewServer(mux)
		t.Cleanup(func() {
			ts.Close()
			if b != nil {
				_ = b.Close()
			}
			_ = reg.Close()
		})
		return srv, b, ts
	}
	srvA, bA, tsA := newTask("task-a", true)
	srvB, _, _ := newTask("task-b", false)
	e := &env{srv: srvA, b: bA, be: be, ts: tsA}
	c, _ := ready(t, e, 4)
	waitFor(t, "task b sees the device", func() bool { return srvB.EdgeConnected("ep_1") })

	res := make(chan relay.EdgeCommandResult, 1)
	go func() {
		res <- srvB.SendEdgeCommand(context.Background(), "ep_1", relay.EdgeCommand{Epoch: srvB.EdgeEpoch("ep_1"), ID: "cmd_remote", ResourceID: "res_relay1", Command: "set_relay", Args: json.RawMessage(`{"on":true}`)})
	}()
	if f := c.frameOf("command"); f["id"] != "cmd_remote" {
		t.Fatalf("command frame %v", f)
	}
	c.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"ack","id":"cmd_remote","status":"done","result":{"via":"a"}}`)
	select {
	case r := <-res:
		if r.Status != relay.EdgeCommandDone || string(r.Result) != `{"via":"a"}` {
			t.Fatalf("cross-task result %+v", r)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no cross-task result")
	}
}

func packetsPingreq() packets.Packet {
	return packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}}
}

// At most MaxUnackedDown QoS 1 frames wait for their PUBACK; a device that stops acknowledging is dropped.
func TestUnackedDownLimit(t *testing.T) {
	e := newEnv(t, "")
	c, _ := ready(t, e, 4)
	time.Sleep(100 * time.Millisecond) // the welcome's PUBACK (and the unsupported_transport error's) are in
	c.noAck.Store(true)
	for i := 0; i < MaxUnackedDown; i++ {
		if !e.srv.SendEdgeDesired("ep_1", "res_relay1", json.RawMessage(`{"relay":true}`)) {
			t.Fatalf("desired %d not sent", i+1)
		}
	}
	if e.srv.SendEdgeDesired("ep_1", "res_relay1", json.RawMessage(`{"relay":true}`)) {
		t.Fatalf("frame %d sent with %d unacknowledged", MaxUnackedDown+1, MaxUnackedDown)
	}
	c.expectEnd()
}
