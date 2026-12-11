package edgemqtt

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/agentruntime-io/agentruntime-mcp-go/relay/edgeadapt"
)

// Adapted devices (reliability spec 14.7): a simulated Shelly Gen2 and a simulated Tasmota against the embedded
// broker, the adapter and the relay core, with the fake backend standing in for control.

const (
	keyShelly  = "are_ep_sh_shellysecret"
	keyTasmota = "are_ep_tas_tasmotasecret"
	keyBadMap  = "are_ep_bad_badmapping"
	baseShelly = "edge/ext/ep_sh"
	baseTas    = "edge/ext/ep_tas"
)

// renderMapping renders a template and lets the test change the mapping before it goes in the verify answer.
func renderMapping(t *testing.T, template string, patch func(m map[string]any)) json.RawMessage {
	t.Helper()
	raw, err := edgeadapt.Render(template, nil)
	if err != nil {
		t.Fatal(err)
	}
	if patch == nil {
		return raw
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	patch(m)
	out, _ := json.Marshal(m)
	return out
}

// tasmotaMapping is tasmota_switch with a 1 s confirmation timeout (so no_ack comes quickly) and a confirm_by none
// command (blink) added.
func tasmotaMapping(t *testing.T) json.RawMessage {
	return renderMapping(t, "tasmota_switch", func(m map[string]any) {
		res := m["resources"].(map[string]any)["relay{relay}"].(map[string]any)
		cmds := res["commands"].(map[string]any)
		cmds["set"].(map[string]any)["timeout_s"] = 1
		cmds["blink"] = map[string]any{"class": "read_only", "input_schema": map[string]any{"type": "object"},
			"publish": map[string]any{"topic": "{base}/cmnd/Blink", "text": "1"}, "confirm_by": "none"}
	})
}

func newAdaptedEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t, "")
	e.be.mu.Lock()
	e.be.keys[keyShelly] = relay.EdgeIdentity{EndpointID: "ep_sh", TenantID: "t1", Status: "active",
		Protocol: relay.EdgeProtocolAdapted, Adapter: renderMapping(t, "shelly_gen2_switch", nil)}
	e.be.keys[keyTasmota] = relay.EdgeIdentity{EndpointID: "ep_tas", TenantID: "t1", Status: "active",
		Protocol: relay.EdgeProtocolAdapted, Adapter: tasmotaMapping(t)}
	e.be.keys[keyBadMap] = relay.EdgeIdentity{EndpointID: "ep_bad", TenantID: "t1", Status: "active",
		Protocol: relay.EdgeProtocolAdapted, Adapter: json.RawMessage(`{"v":1,"resources":{"x":{"commands":{"c":{"publish":{"topic":"elsewhere","text":"1"}}}}}}`)}
	e.be.mu.Unlock()
	return e
}

type will struct {
	topic, payload string
	retain         bool
}

// connectAs sends CONNECT with its own client id, username and will, as a device's MQTT stack does.
func (c *client) connectAs(clientID, username, password string, w *will) packets.Packet {
	c.t.Helper()
	pk := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Connect}}
	pk.Connect.ProtocolName = []byte("MQTT")
	pk.Connect.Clean = true
	pk.Connect.Keepalive = 60
	pk.Connect.ClientIdentifier = clientID
	if username != "" {
		pk.Connect.UsernameFlag = true
		pk.Connect.Username = []byte(username)
	}
	pk.Connect.PasswordFlag = true
	pk.Connect.Password = []byte(password)
	if w != nil {
		pk.Connect.WillFlag = true
		pk.Connect.WillTopic = w.topic
		pk.Connect.WillPayload = []byte(w.payload)
		pk.Connect.WillRetain = w.retain
		pk.Connect.WillQos = 1
	}
	c.send(pk)
	return c.expect(packets.Connack)
}

// subscribeQ subscribes at QoS 1 and returns the granted code.
func (c *client) subscribeQ(filter string) byte {
	c.t.Helper()
	sa := c.subscribe(filter)
	if len(sa.ReasonCodes) != 1 {
		c.t.Fatalf("suback %v", sa.ReasonCodes)
	}
	return sa.ReasonCodes[0]
}

// subscribeAll sends one SUBSCRIBE per filter at once, as a device does right after CONNACK, and waits for every
// SUBACK. Publishes that arrive meanwhile (the adapter's on_connect) are kept for expectTopic.
func (c *client) subscribeAll(filters ...string) []byte {
	c.t.Helper()
	ids := map[uint16]int{}
	for i, f := range filters {
		c.next++
		ids[c.next] = i
		c.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: c.next,
			Filters: packets.Subscriptions{{Filter: f, Qos: 1}}})
	}
	codes := make([]byte, len(filters))
	timeout := time.After(5 * time.Second)
	for len(ids) > 0 {
		select {
		case pk := <-c.in:
			switch pk.FixedHeader.Type {
			case packets.Suback:
				if i, ok := ids[pk.PacketID]; ok && len(pk.ReasonCodes) == 1 {
					codes[i] = pk.ReasonCodes[0]
					delete(ids, pk.PacketID)
				}
			case packets.Publish:
				c.kept = append(c.kept, pk)
			}
		case <-c.done:
			c.t.Fatalf("connection ended (%v) while subscribing", c.err)
		case <-timeout:
			c.t.Fatal("no SUBACK within 5 s")
		}
	}
	return codes
}

// expectTopic waits for the next publish to the device and checks its topic.
func (c *client) expectTopic(topic string) packets.Packet {
	c.t.Helper()
	var pk packets.Packet
	if len(c.kept) > 0 {
		pk, c.kept = c.kept[0], c.kept[1:]
	} else {
		pk = c.expect(packets.Publish)
	}
	if pk.TopicName != topic {
		c.t.Fatalf("publish on %q (%s), want %q", pk.TopicName, pk.Payload, topic)
	}
	if pk.FixedHeader.Retain {
		c.t.Fatalf("publish on %q is retained", pk.TopicName)
	}
	return pk
}

// pubOK publishes at QoS 1 and checks the PUBACK says success: the broker took it without disconnecting.
func (c *client) pubOK(topic string, retain bool, payload string) {
	c.t.Helper()
	id := c.publish(topic, 1, retain, payload)
	pa := c.expect(packets.Puback)
	if pa.PacketID != id || pa.ReasonCode != 0 {
		c.t.Fatalf("puback for %s: id %d (want %d) reason %#x", topic, pa.PacketID, id, pa.ReasonCode)
	}
}

// quiet checks that no publish reaches the device for d.
func (c *client) quiet(d time.Duration) {
	c.t.Helper()
	deadline := time.After(d)
	for {
		select {
		case pk := <-c.in:
			if pk.FixedHeader.Type == packets.Publish {
				c.t.Fatalf("unexpected publish on %q: %s", pk.TopicName, pk.Payload)
			}
		case <-deadline:
			return
		}
	}
}

// endWithDisconnect waits for the connection to end and returns the DISCONNECT the server sent, if any (it drains
// what was read before the end, which expectEnd may leave behind).
func (c *client) endWithDisconnect() *packets.Packet {
	c.t.Helper()
	select {
	case <-c.done:
	case <-time.After(5 * time.Second):
		c.t.Fatal("connection still open")
	}
	var disc *packets.Packet
	for {
		select {
		case pk := <-c.in:
			if pk.FixedHeader.Type == packets.Disconnect {
				p := pk
				disc = &p
			}
		default:
			return disc
		}
	}
}

func (f *fakeBackend) reportsOf(id string) []relay.EdgeCommandReport {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []relay.EdgeCommandReport
	for _, r := range f.reports {
		if r.ID == id {
			out = append(out, r)
		}
	}
	return out
}

func statesOf(be *fakeBackend, resource string) []relay.EdgeState {
	_, _, sts := be.snapshot()
	var out []relay.EdgeState
	for _, s := range sts {
		if s.Resource == resource {
			out = append(out, s)
		}
	}
	return out
}

func connectivityOf(be *fakeBackend, status string) []relay.EdgeConnectivity {
	cs, _, _ := be.snapshot()
	var out []relay.EdgeConnectivity
	for _, c := range cs {
		if c.Status == status {
			out = append(out, c)
		}
	}
	return out
}

func sendCommand(e *env, ep string, cmd relay.EdgeCommand) chan relay.EdgeCommandResult {
	cmd.Epoch = e.srv.EdgeEpoch(ep)
	ch := make(chan relay.EdgeCommandResult, 1)
	go func() { ch <- e.srv.SendEdgeCommand(context.Background(), ep, cmd) }()
	return ch
}

func result(t *testing.T, ch chan relay.EdgeCommandResult) relay.EdgeCommandResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(8 * time.Second):
		t.Fatal("no command result")
	}
	return relay.EdgeCommandResult{}
}

// shellyUp connects the simulated Shelly the way its firmware does: its own client id, user = endpoint id, will
// online=false, subscriptions to its rpc topic and the group topic shellies/command, then online=true retained.
func shellyUp(t *testing.T, e *env) *client {
	t.Helper()
	c := newClient(t, dialWS(t, e), 4)
	if ack := c.connectAs("shellyplus1pm-a8032ab720ac", "ep_sh", keyShelly, &will{topic: baseShelly + "/online", payload: "false", retain: true}); ack.ReasonCode != 0 {
		t.Fatalf("shelly connack %#x", ack.ReasonCode)
	}
	if q := c.subscribeAll(baseShelly+"/rpc", "shellies/command"); q[0] != 1 || q[1] != 0 {
		t.Fatalf("own rpc subscription granted %d (want 1), group topic %d (want 0)", q[0], q[1])
	}
	if p := c.expectTopic(baseShelly + "/command"); string(p.Payload) != "status_update" {
		t.Fatalf("on_connect payload %q", p.Payload)
	}
	c.pubOK(baseShelly+"/online", true, "true")
	return c
}

func TestAdaptedLoginRules(t *testing.T) {
	e := newAdaptedEnv(t)
	cases := []struct {
		name                string
		clientID, user, key string
		want                byte
	}{
		{"username is not the endpoint id", "shelly-1", "admin", keyShelly, 0x05},
		{"no username", "shelly-1", "", keyShelly, 0x05},
		{"key of another endpoint", "shelly-1", "ep_sh", keyTasmota, 0x05},
		{"wrong key", "shelly-1", "ep_sh", "are_ep_sh_wrong", 0x05},
		{"client id over 128", strings.Repeat("x", 129), "ep_sh", keyShelly, 0x02},
		{"mapping that does not compile", "dev", "ep_bad", keyBadMap, 0x05},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newClient(t, dialWS(t, e), 4)
			if ack := c.connectAs(tc.clientID, tc.user, tc.key, nil); ack.ReasonCode != tc.want {
				t.Fatalf("connack %#x, want %#x", ack.ReasonCode, tc.want)
			}
			c.expectEnd()
		})
	}

	// The adapted key never opens a native WebSocket session.
	req, _ := http.NewRequest(http.MethodGet, e.ts.URL+relay.EdgeConnectPath, nil)
	req.Header.Set("Authorization", "Bearer "+keyShelly)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("WebSocket connect with an adapted key: %d, want 403", resp.StatusCode)
	}

	// The client id is rewritten to the endpoint id: the broker keys the session on it, and a second device of the
	// same endpoint (another client id) replaces the first.
	c1 := shellyUp(t, e)
	if cl, ok := e.b.mq.Clients.Get("ep_sh"); !ok || cl.ID != "ep_sh" {
		t.Fatal("the adapted client is not keyed on its endpoint id")
	}
	waitFor(t, "online", func() bool { return len(connectivityOf(e.be, relay.EdgeOnline)) == 1 })
	c2 := newClient(t, dialWS(t, e), 4)
	if ack := c2.connectAs("shellyplus1pm-other", "ep_sh", keyShelly, nil); ack.ReasonCode != 0 {
		t.Fatalf("second connack %#x", ack.ReasonCode)
	}
	c1.expectEnd()
	c2.subscribeAll(baseShelly + "/rpc")
	c2.expectTopic(baseShelly + "/command") // on_connect again on the new session
	waitFor(t, "second online", func() bool { return len(connectivityOf(e.be, relay.EdgeOnline)) == 2 })

	// A native endpoint can never use edge/ext/... (3.1.1: disconnected).
	n := newClient(t, dialWS(t, e), 4)
	if ack := n.connect("ep_1", key1, true, 60); ack.ReasonCode != 0 {
		t.Fatalf("native connack %#x", ack.ReasonCode)
	}
	n.publish("edge/ext/ep_1/status", 1, false, `{}`)
	n.expectEnd()
	n2 := newClient(t, dialWS(t, e), 4)
	n2.connect("ep_1", key1, true, 60)
	n2.subscribeNoWait("edge/ext/ep_1/#")
	n2.expectEnd()
}

func TestShellyGen2Simulated(t *testing.T) {
	e := newAdaptedEnv(t)
	c := shellyUp(t, e)
	waitFor(t, "online", func() bool { return len(connectivityOf(e.be, relay.EdgeOnline)) == 1 })
	if on := connectivityOf(e.be, relay.EdgeOnline)[0]; on.Transport != relay.EdgeTransportMQTT || on.FirmwareVersion != "adapter/shelly_gen2_switch@1" {
		t.Fatalf("online %+v", on)
	}

	// ACL: firmware chatter outside the space is dropped without a disconnect; the broker's own topics and the
	// native topics give nothing.
	c.pubOK("shellies/announce", false, `{"id":"shellyplus1pm-a8032ab720ac","model":"SNSW-001P16EU"}`)
	c.publish("shellies/announce", 0, false, `{}`)
	c.pubOK(relay.EdgeMQTTPath, false, `x`)
	c.pubOK(UpTopic("ep_sh"), false, `{"v":2,"type":"hello","fw":"x","capabilities":{"resources":[]}}`)
	c.pubOK(baseTas+"/stat/POWER", false, "ON") // another endpoint's space
	if q := c.subscribeQ("$SYS/#"); q != 0 {
		t.Fatalf("$SYS granted %d", q)
	}
	if q := c.subscribeQ(baseShelly + "/+/rpc"); q != 1 {
		t.Fatalf("wildcard inside the space granted %d", q)
	}

	// State from the status topic.
	c.pubOK(baseShelly+"/status/switch:0", false, `{"id":0,"source":"init","output":false,"apower":0,"aenergy":{"total":11.5},"temperature":{"tC":46.5}}`)
	waitFor(t, "state", func() bool { return len(statesOf(e.be, "switch0")) == 1 })
	st := statesOf(e.be, "switch0")[0]
	var state map[string]any
	_ = json.Unmarshal(st.State, &state)
	if state["on"] != false || st.Epoch != e.srv.EdgeEpoch("ep_sh") || st.SSeq != 1 {
		t.Fatalf("state %+v (%s)", st, st.State)
	}

	// Command round trip: Switch.Set RPC, confirmed by the reply with the command's seq as the RPC id.
	res := sendCommand(e, "ep_sh", relay.EdgeCommand{ID: "cmd_set", Seq: 7, Resource: "switch0", Command: "set", Args: json.RawMessage(`{"on":true}`), Timeout: 5 * time.Second})
	pk := c.expectTopic(baseShelly + "/rpc")
	var rpc map[string]any
	_ = json.Unmarshal(pk.Payload, &rpc)
	params, _ := rpc["params"].(map[string]any)
	if rpc["id"] != float64(7) || rpc["method"] != "Switch.Set" || params["on"] != true || rpc["src"] != baseShelly+"/ar" || pk.FixedHeader.Qos != 1 {
		t.Fatalf("rpc %s qos %d", pk.Payload, pk.FixedHeader.Qos)
	}
	c.pubOK(baseShelly+"/ar/rpc", false, `{"id":7,"src":"shellyplus1pm-a8032ab720ac","dst":"`+baseShelly+`/ar","result":{"was_on":false}}`)
	if r := result(t, res); r.Status != relay.EdgeCommandDone || string(r.Result) != `{"was_on":false}` {
		t.Fatalf("set result %+v", r)
	}
	// An error reply fails the command with the device's message.
	res = sendCommand(e, "ep_sh", relay.EdgeCommand{ID: "cmd_toggle", Seq: 8, Resource: "switch0", Command: "toggle", Args: json.RawMessage(`{}`), Timeout: 5 * time.Second})
	c.expectTopic(baseShelly + "/rpc")
	c.pubOK(baseShelly+"/ar/rpc", false, `{"id":8,"src":"s","dst":"d","error":{"code":-103,"message":"Bad id=12"}}`)
	if r := result(t, res); r.Status != relay.EdgeCommandFailed || r.Error != "Bad id=12" {
		t.Fatalf("toggle result %+v", r)
	}

	// NotifyStatus merges into the state (after the 1 s coalescing window).
	c.pubOK(baseShelly+"/events/rpc", false, `{"src":"s","dst":"d","method":"NotifyStatus","params":{"ts":1,"switch:0":{"id":0,"output":true,"apower":12.5}}}`)
	waitFor(t, "merged state", func() bool { return len(statesOf(e.be, "switch0")) == 2 })
	_ = json.Unmarshal(statesOf(e.be, "switch0")[1].State, &state)
	if state["on"] != true || state["power_w"] != 12.5 {
		t.Fatalf("merged state %v", state)
	}

	// Events: a button push, sent twice (QoS 1 resend) inside the dedupe window: one event, with the device's ts.
	ts := time.Now().Add(-2 * time.Second).Unix()
	ev := fmt.Sprintf(`{"src":"s","dst":"d","method":"NotifyEvent","params":{"ts":%d.25,"events":[{"component":"input:0","id":0,"event":"single_push","ts":%d.25}]}}`, ts, ts)
	c.pubOK(baseShelly+"/events/rpc", false, ev)
	c.pubOK(baseShelly+"/events/rpc", false, ev)
	waitFor(t, "event", func() bool { _, evs, _ := e.be.snapshot(); return len(evs) == 1 })
	time.Sleep(300 * time.Millisecond)
	_, evs, _ := e.be.snapshot()
	if len(evs) != 1 {
		t.Fatalf("dedupe window: %d events", len(evs))
	}
	got := evs[0]
	epoch := e.srv.EdgeEpoch("ep_sh")
	if got.Resource != "switch0" || got.Event != "input" || got.ID != "1."+strconv.FormatInt(epoch, 10)+".1" || got.Boot != epoch ||
		got.OccurredAtSource != relay.EdgeOccurredDeviceClock || got.OccurredAt.Unix() != ts || string(got.Payload) != `{"event":"single_push"}` {
		t.Fatalf("event %+v (%s)", got, got.Payload)
	}

	// A recheck is answered forgotten: an adapted device keeps no journal.
	e.srv.SendEdgeRecheck("ep_sh", []relay.EdgeRecheck{{ID: "cmd_old", Seq: 3, Generation: 1, Boot: epoch, Tracking: "ack"}})
	waitFor(t, "recheck report", func() bool {
		rs := e.be.reportsOf("cmd_old")
		return len(rs) == 1 && rs[0].Report == relay.EdgeReportRecheckForgotten
	})

	// Nothing was ever delivered by topic: not the group topic, not $SYS, not the dropped publishes.
	c.quiet(300 * time.Millisecond)

	// online=false ends the session as a disconnect; reconnecting resyncs (on_connect again).
	c.publish(baseShelly+"/online", 0, true, "false") // QoS 0: the session may end before a PUBACK goes out
	c.expectEnd()
	waitFor(t, "offline", func() bool { return len(connectivityOf(e.be, relay.EdgeOffline)) == 1 })
	if off := connectivityOf(e.be, relay.EdgeOffline)[0]; off.Reason != "disconnect" {
		t.Fatalf("offline %+v", off)
	}
	shellyUp(t, e)
	waitFor(t, "online again", func() bool { return len(connectivityOf(e.be, relay.EdgeOnline)) == 2 })
}

// tasmotaUp connects the simulated Tasmota: MqttClient DVES_…, MqttUser = endpoint id, LWT tele/LWT Offline
// retained, subscriptions cmnd/# and the GroupTopic, then LWT Online retained.
func tasmotaUp(t *testing.T, e *env, v byte) *client {
	t.Helper()
	c := newClient(t, dialWS(t, e), v)
	if ack := c.connectAs("DVES_4A3F2C", "ep_tas", keyTasmota, &will{topic: baseTas + "/tele/LWT", payload: "Offline", retain: true}); ack.ReasonCode != 0 {
		t.Fatalf("tasmota connack %#x", ack.ReasonCode)
	}
	if q := c.subscribeAll(baseTas+"/cmnd/#", "cmnds/tasmotas/#"); q[0] != 1 || q[1] != 0 {
		t.Fatalf("cmnd/# granted %d (want 1), GroupTopic %d (want 0)", q[0], q[1])
	}
	if p := c.expectTopic(baseTas + "/cmnd/STATE"); len(p.Payload) != 0 {
		t.Fatalf("on_connect payload %q", p.Payload)
	}
	c.pubOK(baseTas+"/tele/LWT", true, "Online")
	return c
}

func TestTasmotaSimulated(t *testing.T) {
	e := newAdaptedEnv(t)
	c := tasmotaUp(t, e, 4)
	waitFor(t, "online", func() bool { return len(connectivityOf(e.be, relay.EdgeOnline)) == 1 })

	// The answer to cmnd/STATE: stat/RESULT with POWER.
	c.pubOK(baseTas+"/stat/RESULT", false, `{"Time":"2026-12-12T10:00:00","Uptime":"0T00:00:13","POWER":"OFF"}`)
	waitFor(t, "state off", func() bool { return len(statesOf(e.be, "relay1")) == 1 })

	// set on: cmnd/POWER ON, confirmed by the state that comes back.
	res := sendCommand(e, "ep_tas", relay.EdgeCommand{ID: "t_on", Seq: 11, Resource: "relay1", Command: "set", Args: json.RawMessage(`{"on":true}`), Timeout: 5 * time.Second})
	if p := c.expectTopic(baseTas + "/cmnd/POWER"); string(p.Payload) != "ON" {
		t.Fatalf("cmnd/POWER %q", p.Payload)
	}
	c.pubOK(baseTas+"/stat/RESULT", false, `{"POWER":"ON"}`)
	c.pubOK(baseTas+"/stat/POWER", false, "ON")
	if r := result(t, res); r.Status != relay.EdgeCommandDone || string(r.Result) != `{"state":{"on":true}}` {
		t.Fatalf("set on %+v", r)
	}
	waitFor(t, "state on", func() bool { return len(statesOf(e.be, "relay1")) == 2 })

	// set off with no answer: unknown no_ack after the mapping's timeout_s (1 s), before the relay's own 5 s.
	start := time.Now()
	res = sendCommand(e, "ep_tas", relay.EdgeCommand{ID: "t_off", Seq: 12, Resource: "relay1", Command: "set", Args: json.RawMessage(`{"on":false}`), Timeout: 5 * time.Second})
	if p := c.expectTopic(baseTas + "/cmnd/POWER"); string(p.Payload) != "OFF" {
		t.Fatalf("cmnd/POWER %q", p.Payload)
	}
	c.pubOK(baseTas+"/stat/RESULT", false, `{"TelePeriod":60}`) // another command's RESULT
	r := result(t, res)
	if r.Status != relay.EdgeCommandUnknown || r.UnknownReason != relay.EdgeUnknownNoAck || time.Since(start) > 3*time.Second {
		t.Fatalf("no answer %+v after %s", r, time.Since(start))
	}

	// confirm_by none: unknown not_confirmable at once, the publish made.
	res = sendCommand(e, "ep_tas", relay.EdgeCommand{ID: "t_blink", Seq: 13, Resource: "relay1", Command: "blink", Args: json.RawMessage(`{}`), Timeout: 5 * time.Second})
	if p := c.expectTopic(baseTas + "/cmnd/Blink"); string(p.Payload) != "1" {
		t.Fatalf("cmnd/Blink %q", p.Payload)
	}
	if r := result(t, res); r.Status != relay.EdgeCommandUnknown || r.UnknownReason != relay.EdgeUnknownNotConfirmable {
		t.Fatalf("blink %+v", r)
	}

	// Nobody waits any more when the adapter gives up: the relay reports no_answer no_ack itself.
	res = sendCommand(e, "ep_tas", relay.EdgeCommand{ID: "t_late", Seq: 14, Resource: "relay1", Command: "set", Args: json.RawMessage(`{"on":true}`), Timeout: 200 * time.Millisecond})
	c.expectTopic(baseTas + "/cmnd/POWER")
	if r := result(t, res); r.Status != relay.EdgeCommandUnknown || r.UnknownReason != relay.EdgeUnknownNoAck {
		t.Fatalf("relay timeout %+v", r)
	}
	waitFor(t, "no_answer report", func() bool {
		rs := e.be.reportsOf("t_late")
		return len(rs) == 1 && rs[0].Report == relay.EdgeReportNoAnswer && rs[0].UnknownReason == relay.EdgeUnknownNoAck && rs[0].Seq == 14
	})
	if rs := e.be.reportsOf("t_blink"); len(rs) != 0 {
		t.Fatalf("a waited command is the router's to report: %+v", rs)
	}

	// Duplicate commands are not suppressed on the device (best effort): the same id runs again.
	res = sendCommand(e, "ep_tas", relay.EdgeCommand{ID: "t_on", Seq: 11, Resource: "relay1", Command: "set", Args: json.RawMessage(`{"on":true}`), Timeout: 5 * time.Second})
	c.expectTopic(baseTas + "/cmnd/POWER")
	c.pubOK(baseTas+"/stat/POWER", false, "ON")
	if r := result(t, res); r.Status != relay.EdgeCommandDone {
		t.Fatalf("repeat %+v", r)
	}

	// The device drops without DISCONNECT: its will (LWT Offline) is read, never published, and the session ends.
	_ = c.conn.Close()
	waitFor(t, "offline", func() bool { return len(connectivityOf(e.be, relay.EdgeOffline)) == 1 })
	if off := connectivityOf(e.be, relay.EdgeOffline)[0]; off.Reason != "disconnect" && off.Reason != "heartbeat_timeout" {
		t.Fatalf("offline %+v", off)
	}

	// A reconnect re-runs on_connect.
	tasmotaUp(t, e, 4)
	waitFor(t, "online again", func() bool { return len(connectivityOf(e.be, relay.EdgeOnline)) == 2 })
}

func TestAdaptedSessionsAreIsolated(t *testing.T) {
	e := newAdaptedEnv(t)
	sh := shellyUp(t, e)
	tas := tasmotaUp(t, e, 4)
	waitFor(t, "both online", func() bool { return len(connectivityOf(e.be, relay.EdgeOnline)) == 2 })
	// Each publishes into the other's space and on the other's group topic: dropped, nothing reaches the other.
	sh.pubOK(baseTas+"/stat/RESULT", false, `{"POWER":"ON"}`)
	sh.pubOK("cmnds/tasmotas/POWER", false, "ON")
	tas.pubOK(baseShelly+"/rpc", false, `{"id":1,"method":"Switch.Set","params":{"id":0,"on":true}}`)
	tas.pubOK("shellies/command", false, "status_update")
	sh.quiet(300 * time.Millisecond)
	tas.quiet(50 * time.Millisecond)
	if n := len(statesOf(e.be, "relay1")); n != 0 {
		t.Fatalf("a publish into another endpoint's space made %d states", n)
	}
}

func TestReconfiguredClose(t *testing.T) {
	e := newAdaptedEnv(t)
	c := tasmotaUp(t, e, 5)
	waitFor(t, "online", func() bool { return len(connectivityOf(e.be, relay.EdgeOnline)) == 1 })
	req, _ := http.NewRequest(http.MethodPost, e.ts.URL+relay.EdgeEndpointPrefix+"ep_tas/close", strings.NewReader(`{"reason":"reconfigured"}`))
	req.Header.Set("Authorization", "Bearer relay-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || body["closed"] != true {
		t.Fatalf("close route %d %v", resp.StatusCode, body)
	}
	if d := c.endWithDisconnect(); d == nil || d.ReasonCode != packets.ErrAdministrativeAction.Code {
		t.Fatalf("v5 disconnect %+v, want administrative action", d)
	}
	waitFor(t, "offline", func() bool { return len(connectivityOf(e.be, relay.EdgeOffline)) == 1 })
	if off := connectivityOf(e.be, relay.EdgeOffline)[0]; off.Reason != relay.EdgeCloseReconfigured {
		t.Fatalf("offline %+v", off)
	}
	// The verify cache was dropped: a changed mapping applies on the next connect.
	e.be.mu.Lock()
	id := e.be.keys[keyTasmota]
	id.Adapter = renderMapping(t, "tasmota_switch", func(m map[string]any) {
		m["on_connect"] = []any{map[string]any{"topic": "{base}/cmnd/Status", "text": "11"}}
	})
	e.be.keys[keyTasmota] = id
	e.be.mu.Unlock()
	c2 := newClient(t, dialWS(t, e), 4)
	if ack := c2.connectAs("DVES_4A3F2C", "ep_tas", keyTasmota, nil); ack.ReasonCode != 0 {
		t.Fatalf("reconnect %#x", ack.ReasonCode)
	}
	if p := c2.expectTopic(baseTas + "/cmnd/Status"); string(p.Payload) != "11" {
		t.Fatalf("new on_connect %q", p.Payload)
	}
}
