package edgemqtt

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
)

const (
	key1 = "are_ep_1_secretsecret"
	key2 = "are_ep_2_othersecret" // another tenant's endpoint
)

const testCaps = `{"resources":[
 {"key":"relay1","resource_type":"device",
  "commands":{"set_relay":{"input_schema":{"type":"object","properties":{"on":{"type":"boolean"}},"required":["on"]}}},
  "events":{"button_pressed":{}},
  "state_schema":{"type":"object","properties":{"relay":{"type":"boolean"}},"required":["relay"]}},
 {"key":"local","resource_type":"mcp_server","mcp_url":"http://127.0.0.1:8000/mcp"}]}`

// ---------------------------------------------------------------------------------------------------------------
// Fake backend.

type fakeBackend struct {
	mu           sync.Mutex
	keys         map[string]relay.EdgeIdentity
	verifyErr    error
	queued       int
	connectivity []relay.EdgeConnectivity
	events       []relay.EdgeEvent
	states       []relay.EdgeState
	epoch        int64
	reports      []relay.EdgeCommandReport
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{keys: map[string]relay.EdgeIdentity{
		key1: {EndpointID: "ep_1", TenantID: "t1", Status: "active"},
		key2: {EndpointID: "ep_2", TenantID: "t2", Status: "active"},
	}}
}

func (f *fakeBackend) Verify(_ context.Context, key string) (relay.EdgeIdentity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.verifyErr != nil {
		return relay.EdgeIdentity{}, f.verifyErr
	}
	id, ok := f.keys[key]
	if !ok {
		return relay.EdgeIdentity{}, relay.ErrEdgeInvalidKey
	}
	return id, nil
}

func (f *fakeBackend) Announce(_ context.Context, _ relay.EdgeEndpoint, a relay.EdgeAnnouncement) (relay.EdgeWelcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var doc struct {
		Resources []struct {
			Key          string `json:"key"`
			ResourceType string `json:"resource_type"`
			relay.EdgeCapabilities
		} `json:"resources"`
	}
	if err := json.Unmarshal(a.Capabilities, &doc); err != nil {
		return relay.EdgeWelcome{}, &relay.EdgeRefusal{Code: "invalid_capabilities", Message: err.Error()}
	}
	f.epoch++
	w := relay.EdgeWelcome{Queued: f.queued, Epoch: f.epoch, Generation: 1}
	for _, r := range doc.Resources {
		w.Resources = append(w.Resources, relay.EdgeResource{ID: "res_" + r.Key, Key: r.Key, ResourceType: r.ResourceType, Capabilities: r.EdgeCapabilities})
	}
	return w, nil
}

func (f *fakeBackend) Connectivity(_ context.Context, _ relay.EdgeEndpoint, c relay.EdgeConnectivity) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connectivity = append(f.connectivity, c)
	return nil
}

func (f *fakeBackend) Events(_ context.Context, _ relay.EdgeEndpoint, _ int64, evs []relay.EdgeEvent) ([]relay.EdgeEventReceipt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]relay.EdgeEventReceipt, 0, len(evs))
	for _, ev := range evs {
		f.events = append(f.events, ev)
		out = append(out, relay.EdgeEventReceipt{ID: ev.ID, Status: relay.EdgeEventStored})
	}
	return out, nil
}

func (f *fakeBackend) CommandReport(_ context.Context, _ relay.EdgeEndpoint, _ int64, r relay.EdgeCommandReport) (relay.EdgeReportAnswer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reports = append(f.reports, r)
	return relay.EdgeReportAnswer{Changed: true}, nil
}

func (f *fakeBackend) RecheckNext(context.Context, relay.EdgeEndpoint, int64, relay.EdgeRecheckFrame) ([]relay.EdgeRecheck, bool, error) {
	return nil, false, nil
}

func (f *fakeBackend) Health(context.Context, relay.EdgeEndpoint, int64, json.RawMessage) error {
	return nil
}

func (f *fakeBackend) State(_ context.Context, _ relay.EdgeEndpoint, st relay.EdgeState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.states = append(f.states, st)
	return nil
}

func (f *fakeBackend) snapshot() ([]relay.EdgeConnectivity, []relay.EdgeEvent, []relay.EdgeState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]relay.EdgeConnectivity(nil), f.connectivity...), append([]relay.EdgeEvent(nil), f.events...), append([]relay.EdgeState(nil), f.states...)
}

// ---------------------------------------------------------------------------------------------------------------
// Server under test.

type env struct {
	srv *relay.Server
	b   *Broker
	be  *fakeBackend
	ts  *httptest.Server
}

func newEnv(t *testing.T, tcpAddr string) *env {
	t.Helper()
	be := newFakeBackend()
	srv := relay.NewServer(relay.ServerConfig{AuthToken: "relay-token", EdgeBackend: be, EdgeMQTTWebSocket: true, EdgeMQTTAddr: tcpAddr})
	b, err := Attach(srv)
	if err != nil {
		t.Fatalf("attach: %v", err)
	}
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	ts := httptest.NewServer(mux)
	t.Cleanup(func() {
		ts.Close()
		_ = b.Close()
	})
	return &env{srv: srv, b: b, be: be, ts: ts}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// ---------------------------------------------------------------------------------------------------------------
// A raw MQTT client on mochi's packet codec, so tests can send what a real client library would refuse to.

type client struct {
	t     *testing.T
	conn  net.Conn
	v     byte
	in    chan packets.Packet
	done  chan struct{}
	err   error
	noAck atomic.Bool // stop answering QoS 1 publishes with PUBACK
	next  uint16
	wmu   sync.Mutex
	kept  []packets.Packet // publishes put aside by subscribeAll (adapter_test.go)
}

func dialWS(t *testing.T, e *env) net.Conn {
	t.Helper()
	return dialWSHeader(t, e, nil)
}

func dialWSHeader(t *testing.T, e *env, h http.Header) net.Conn {
	t.Helper()
	d := websocket.Dialer{Subprotocols: []string{"mqtt"}}
	c, resp, err := d.Dial("ws"+strings.TrimPrefix(e.ts.URL, "http")+relay.EdgeMQTTPath, h)
	if err != nil {
		t.Fatalf("ws dial: %v (%v)", err, resp)
	}
	if c.Subprotocol() != "mqtt" {
		t.Fatalf("subprotocol %q", c.Subprotocol())
	}
	return &wsConn{Conn: c.UnderlyingConn(), c: c}
}

func newClient(t *testing.T, conn net.Conn, v byte) *client {
	c := &client{t: t, conn: conn, v: v, in: make(chan packets.Packet, 64), done: make(chan struct{})}
	t.Cleanup(func() { _ = conn.Close() })
	go c.readLoop()
	return c
}

func (c *client) readLoop() {
	defer close(c.done)
	r := bufio.NewReader(c.conn)
	for {
		hb, err := r.ReadByte()
		if err != nil {
			c.err = err
			return
		}
		var fh packets.FixedHeader
		if err := fh.Decode(hb); err != nil {
			c.err = err
			return
		}
		n, _, err := packets.DecodeLength(r)
		if err != nil {
			c.err = err
			return
		}
		fh.Remaining = n
		body := make([]byte, n)
		if _, err := io.ReadFull(r, body); err != nil {
			c.err = err
			return
		}
		pk := packets.Packet{FixedHeader: fh, ProtocolVersion: c.v}
		switch fh.Type {
		case packets.Connack:
			err = pk.ConnackDecode(body)
		case packets.Publish:
			err = pk.PublishDecode(body)
			if err == nil && fh.Qos == 1 && !c.noAck.Load() {
				c.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: pk.PacketID})
			}
		case packets.Puback:
			err = pk.PubackDecode(body)
		case packets.Suback:
			err = pk.SubackDecode(body)
		case packets.Disconnect:
			err = pk.DisconnectDecode(body)
		case packets.Pingresp:
		}
		if err != nil {
			c.err = err
			return
		}
		c.in <- pk
	}
}

func (c *client) send(pk packets.Packet) {
	pk.ProtocolVersion = c.v
	var buf bytes.Buffer
	var err error
	switch pk.FixedHeader.Type {
	case packets.Connect:
		err = pk.ConnectEncode(&buf)
	case packets.Publish:
		err = pk.PublishEncode(&buf)
	case packets.Puback:
		err = pk.PubackEncode(&buf)
	case packets.Subscribe:
		err = pk.SubscribeEncode(&buf)
	case packets.Disconnect:
		err = pk.DisconnectEncode(&buf)
	case packets.Pingreq:
		err = pk.PingreqEncode(&buf)
	}
	if err != nil {
		c.t.Errorf("encode: %v", err)
		return
	}
	c.wmu.Lock()
	_, _ = c.conn.Write(buf.Bytes())
	c.wmu.Unlock()
}

// next returns the next packet of type typ, skipping others; it fails when the connection ends first.
func (c *client) expect(typ byte) packets.Packet {
	c.t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case pk := <-c.in:
			if pk.FixedHeader.Type == typ {
				return pk
			}
		case <-c.done:
			select {
			case pk := <-c.in:
				if pk.FixedHeader.Type == typ {
					return pk
				}
				continue
			default:
			}
			c.t.Fatalf("connection ended (%v) before packet type %d", c.err, typ)
		case <-timeout:
			c.t.Fatalf("no packet type %d within 5 s", typ)
		}
	}
}

// expectEnd waits for the server to drop the connection, returning a DISCONNECT if it sent one first.
func (c *client) expectEnd() *packets.Packet {
	c.t.Helper()
	var disc *packets.Packet
	timeout := time.After(5 * time.Second)
	for {
		select {
		case pk := <-c.in:
			if pk.FixedHeader.Type == packets.Disconnect {
				p := pk
				disc = &p
			}
		case <-c.done:
			return disc
		case <-timeout:
			c.t.Fatal("connection still open")
		}
	}
}

func (c *client) connect(clientID, password string, clean bool, keepalive uint16) packets.Packet {
	c.t.Helper()
	pk := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Connect}}
	pk.Connect.ProtocolName = []byte("MQTT")
	pk.Connect.Clean = clean
	pk.Connect.Keepalive = keepalive
	pk.Connect.ClientIdentifier = clientID
	pk.Connect.UsernameFlag = true
	pk.Connect.Username = []byte(clientID)
	if password != "" {
		pk.Connect.PasswordFlag = true
		pk.Connect.Password = []byte(password)
	}
	c.send(pk)
	return c.expect(packets.Connack)
}

func (c *client) subscribe(filter string) packets.Packet {
	c.t.Helper()
	c.next++
	c.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: c.next,
		Filters: packets.Subscriptions{{Filter: filter, Qos: 1}}})
	return c.expect(packets.Suback)
}

func (c *client) publish(topic string, qos byte, retain bool, payload string) uint16 {
	c.next++
	c.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: qos, Retain: retain}, TopicName: topic, PacketID: c.next, Payload: []byte(payload)})
	return c.next
}

// frame waits for the next down publish and decodes its frame.
func (c *client) frame() map[string]any {
	c.t.Helper()
	pk := c.expect(packets.Publish)
	var m map[string]any
	if err := json.Unmarshal(pk.Payload, &m); err != nil {
		c.t.Fatalf("down payload %q: %v", pk.Payload, err)
	}
	return m
}

func (c *client) frameOf(typ string) map[string]any {
	c.t.Helper()
	for i := 0; i < 10; i++ {
		f := c.frame()
		if f["type"] == typ {
			return f
		}
	}
	c.t.Fatalf("no %s frame", typ)
	return nil
}

// ready connects ep_1 over WebSocket, subscribes, says hello and returns the client and the welcome.
func ready(t *testing.T, e *env, v byte) (*client, map[string]any) {
	t.Helper()
	c := newClient(t, dialWS(t, e), v)
	if ack := c.connect("ep_1", key1, true, 60); ack.ReasonCode != 0 {
		t.Fatalf("connack %d", ack.ReasonCode)
	}
	if sa := c.subscribe(DownTopic("ep_1")); len(sa.ReasonCodes) != 1 || sa.ReasonCodes[0] != 1 {
		t.Fatalf("suback %v", sa.ReasonCodes)
	}
	c.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"hello","fw":"mqtt-1.0","capabilities":`+testCaps+`}`)
	if pa := c.expect(packets.Puback); pa.ReasonCode != 0 {
		t.Fatalf("hello puback %d", pa.ReasonCode)
	}
	return c, c.frameOf("welcome")
}

// ---------------------------------------------------------------------------------------------------------------
// Tests.

func TestConnectRefusals(t *testing.T) {
	e := newEnv(t, "")
	cases := []struct {
		name     string
		v        byte
		clientID string
		password string
		want     byte
	}{
		{"3.1.1 unknown key", 4, "ep_1", "are_ep_1_wrong", 0x05},
		{"3.1.1 not an edge key", 4, "ep_1", "hunter2", 0x05},
		{"3.1.1 no password", 4, "ep_1", "", 0x05},
		{"3.1.1 client id of another endpoint", 4, "ep_2", key1, 0x02},
		{"5 unknown key", 5, "ep_1", "are_ep_1_wrong", 0x87},
		{"5 client id of another endpoint", 5, "ep_2", key1, 0x85},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newClient(t, dialWS(t, e), tc.v)
			ack := c.connect(tc.clientID, tc.password, true, 60)
			if ack.ReasonCode != tc.want {
				t.Fatalf("connack %#x, want %#x", ack.ReasonCode, tc.want)
			}
			c.expectEnd()
		})
	}
	if c, _, _ := e.be.snapshot(); len(c) != 0 {
		t.Fatalf("connectivity after refusals: %+v", c)
	}
}

// connectors#266: MQTT over WebSocket ignores the Origin header too; the key in CONNECT decides.
func TestWSIgnoresOrigin(t *testing.T) {
	e := newEnv(t, "")
	for _, origin := range []string{"file://", "null", "https://attacker.example"} {
		h := http.Header{"Origin": {origin}}
		c := newClient(t, dialWSHeader(t, e, h), 4)
		if ack := c.connect("ep_1", key1, true, 60); ack.ReasonCode != 0 {
			t.Fatalf("Origin %q with a valid key: connack %#x", origin, ack.ReasonCode)
		}
		_ = c.conn.Close()

		c = newClient(t, dialWSHeader(t, e, h), 4)
		if ack := c.connect("ep_1", "are_ep_1_wrong", true, 60); ack.ReasonCode != 0x05 {
			t.Fatalf("Origin %q with a bad key: connack %#x, want 0x05", origin, ack.ReasonCode)
		}
		c.expectEnd()
	}
}

func TestVerifyUnavailableFailsClosed(t *testing.T) {
	e := newEnv(t, "")
	e.be.mu.Lock()
	e.be.verifyErr = errors.New("control down")
	e.be.mu.Unlock()
	for v, want := range map[byte]byte{4: 0x03, 5: 0x88} {
		c := newClient(t, dialWS(t, e), v)
		if ack := c.connect("ep_1", key1, true, 60); ack.ReasonCode != want {
			t.Fatalf("v%d connack %#x, want %#x", v, ack.ReasonCode, want)
		}
		c.expectEnd()
	}
}

func TestHelloCommandRoundTripAndUnsupportedTransport(t *testing.T) {
	e := newEnv(t, "")
	e.be.queued = 2
	c, w := ready(t, e, 4)
	if w["queued"] != float64(2) || w["endpoint_id"] != "ep_1" {
		t.Fatalf("welcome %v", w)
	}
	acc, _ := w["accepted"].(map[string]any)
	if _, ok := acc["local"]; ok || acc["relay1"] == nil {
		t.Fatalf("accepted %v: the mcp_server resource must stay out on MQTT", acc)
	}
	if f := c.frameOf("error"); f["code"] != "unsupported_transport" || !strings.Contains(f["message"].(string), "local") {
		t.Fatalf("error frame %v", f)
	}
	waitFor(t, "online", func() bool { cs, _, _ := e.be.snapshot(); return len(cs) == 1 })
	if cs, _, _ := e.be.snapshot(); cs[0].Status != relay.EdgeOnline || cs[0].Transport != relay.EdgeTransportMQTT || cs[0].FirmwareVersion != "mqtt-1.0" {
		t.Fatalf("online %+v", cs[0])
	}

	res := make(chan relay.EdgeCommandResult, 1)
	go func() {
		res <- e.srv.SendEdgeCommand(context.Background(), "ep_1", relay.EdgeCommand{Epoch: e.srv.EdgeEpoch("ep_1"), ID: "cmd_1", ResourceID: "res_relay1", Command: "set_relay", Args: json.RawMessage(`{"on":true}`)})
	}()
	pk := c.expect(packets.Publish)
	if pk.TopicName != DownTopic("ep_1") || pk.FixedHeader.Qos != 1 {
		t.Fatalf("command publish topic %q qos %d", pk.TopicName, pk.FixedHeader.Qos)
	}
	var cmd map[string]any
	_ = json.Unmarshal(pk.Payload, &cmd)
	if cmd["type"] != "command" || cmd["id"] != "cmd_1" || cmd["resource"] != "relay1" {
		t.Fatalf("command frame %v", cmd)
	}
	c.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"ack","id":"cmd_1","status":"done","result":{"relay":true}}`)
	select {
	case r := <-res:
		if r.Status != relay.EdgeCommandDone || string(r.Result) != `{"relay":true}` {
			t.Fatalf("result %+v", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no command result")
	}
	if !e.srv.EdgeConnected("ep_1") {
		t.Fatal("EdgeConnected false for an MQTT device")
	}
}

func TestEventsStateAndQoS1Duplicates(t *testing.T) {
	e := newEnv(t, "")
	c, _ := ready(t, e, 4)
	ev := `{"v":2,"type":"event","id":"1.1.1","resource":"relay1","event":"button_pressed","key":"k1","payload":{}}`
	id := c.publish(UpTopic("ep_1"), 1, false, ev)
	c.expect(packets.Puback)
	// The same QoS 1 publish again (DUP set, same packet id), as a client does when the PUBACK was lost.
	c.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Dup: true}, TopicName: UpTopic("ep_1"), PacketID: id, Payload: []byte(ev)})
	c.expect(packets.Puback)
	c.publish(UpTopic("ep_1"), 0, false, `{"v":2,"type":"state","resource":"relay1","state":{"relay":true},"sseq":1}`)
	// The duplicate arrives within the same batch: it is answered by the first one's ack, and stored once.
	waitFor(t, "an event and a state", func() bool { _, evs, sts := e.be.snapshot(); return len(evs) == 1 && len(sts) == 1 })
	_, evs, sts := e.be.snapshot()
	if evs[0].ID != "1.1.1" || evs[0].EventKey != "ep_1:k1" {
		t.Fatalf("event %+v", evs[0])
	}
	if string(sts[0].State) != `{"relay":true}` {
		t.Fatalf("state %s", sts[0].State)
	}
	// The device hears event_ack for the record (the platform's guarantee; PUBACK only means the broker got it).
	if f := c.frameOf("event_ack"); fmt.Sprint(f["ids"]) != "[1.1.1]" {
		t.Fatalf("event_ack %v", f)
	}
	// A repeated ack for a command nobody waits for is harmless.
	c.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"ack","id":"cmd_gone","status":"done"}`)
	c.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"ack","id":"cmd_gone","status":"done"}`)
	c.expect(packets.Puback)
	c.expect(packets.Puback)
}

func TestTopicACL311(t *testing.T) {
	cases := []struct {
		name string
		act  func(c *client)
	}{
		{"subscribe to another endpoint's down", func(c *client) { c.subscribeNoWait(DownTopic("ep_2")) }},
		{"subscribe to own up", func(c *client) { c.subscribeNoWait(UpTopic("ep_1")) }},
		{"wildcard +", func(c *client) { c.subscribeNoWait("edge/v1/+/down") }},
		{"wildcard #", func(c *client) { c.subscribeNoWait("#") }},
		{"own wildcard", func(c *client) { c.subscribeNoWait("edge/v1/ep_1/#") }},
		{"publish on another endpoint's up", func(c *client) { c.publish(UpTopic("ep_2"), 1, false, `{}`) }},
		{"publish on own down", func(c *client) { c.publish(DownTopic("ep_1"), 0, false, `{}`) }},
		{"retained publish on own up", func(c *client) { c.publish(UpTopic("ep_1"), 1, true, `{}`) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, "")
			c := newClient(t, dialWS(t, e), 4)
			if ack := c.connect("ep_1", key1, true, 60); ack.ReasonCode != 0 {
				t.Fatalf("connack %d", ack.ReasonCode)
			}
			tc.act(c)
			c.expectEnd()
		})
	}
}

func (c *client) subscribeNoWait(filter string) {
	c.next++
	c.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: c.next,
		Filters: packets.Subscriptions{{Filter: filter, Qos: 1}}})
}

func TestTopicACL5(t *testing.T) {
	e := newEnv(t, "")
	c := newClient(t, dialWS(t, e), 5)
	if ack := c.connect("ep_1", key1, true, 60); ack.ReasonCode != 0 {
		t.Fatalf("connack %#x", ack.ReasonCode)
	}
	for _, f := range []string{DownTopic("ep_2"), "edge/v1/+/down", "#", UpTopic("ep_1")} {
		if sa := c.subscribe(f); len(sa.ReasonCodes) != 1 || sa.ReasonCodes[0] < 0x80 {
			t.Fatalf("subscribe %s: suback %v, want a refusal", f, sa.ReasonCodes)
		}
	}
	if sa := c.subscribe(DownTopic("ep_1")); sa.ReasonCodes[0] != 1 {
		t.Fatalf("own down: suback %v", sa.ReasonCodes)
	}
	c.publish(UpTopic("ep_2"), 1, false, `{}`)
	if pa := c.expect(packets.Puback); pa.ReasonCode != 0x87 {
		t.Fatalf("publish on another endpoint's up: puback %#x, want 0x87", pa.ReasonCode)
	}
	c.publish(UpTopic("ep_1"), 1, true, `{}`)
	if d := c.expectEnd(); d == nil || d.ReasonCode != 0x9A {
		t.Fatalf("retained publish: disconnect %+v, want reason 0x9A", d)
	}
}

func TestCrossEndpointIsolation(t *testing.T) {
	e := newEnv(t, "")
	// ep_2 (another tenant) is connected and subscribed to its own down topic.
	c2 := newClient(t, dialWS(t, e), 4)
	if ack := c2.connect("ep_2", key2, true, 60); ack.ReasonCode != 0 {
		t.Fatalf("ep_2 connack %d", ack.ReasonCode)
	}
	c2.subscribe(DownTopic("ep_2"))
	c1, _ := ready(t, e, 4)
	go e.srv.SendEdgeCommand(context.Background(), "ep_1", relay.EdgeCommand{Epoch: e.srv.EdgeEpoch("ep_1"), ID: "cmd_x", ResourceID: "res_relay1", Command: "set_relay", Args: json.RawMessage(`{"on":false}`), Timeout: time.Second})
	if f := c1.frameOf("command"); f["id"] != "cmd_x" {
		t.Fatalf("ep_1 command %v", f)
	}
	select {
	case pk := <-c2.in:
		t.Fatalf("ep_2 received %s on %s", pk.Payload, pk.TopicName)
	case <-time.After(300 * time.Millisecond):
	}
}

func TestTakeoverReplaced(t *testing.T) {
	e := newEnv(t, "")
	c1, _ := ready(t, e, 4)
	waitFor(t, "online", func() bool { cs, _, _ := e.be.snapshot(); return len(cs) == 1 })
	c2 := newClient(t, dialWS(t, e), 4)
	connDone := make(chan packets.Packet, 1)
	go func() { connDone <- c2.connect("ep_1", key1, true, 60) }()
	if f := c1.frameOf("close"); f["reason"] != relay.EdgeCloseReplaced {
		t.Fatalf("old connection: close frame %v, want replaced", f)
	}
	c1.expectEnd()
	if ack := <-connDone; ack.ReasonCode != 0 || ack.SessionPresent {
		t.Fatalf("new connection connack %d present=%v", ack.ReasonCode, ack.SessionPresent)
	}
	c2.subscribe(DownTopic("ep_1"))
	c2.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"hello","fw":"mqtt-2","capabilities":`+testCaps+`}`)
	c2.frameOf("welcome")
	waitFor(t, "second online", func() bool { cs, _, _ := e.be.snapshot(); return len(cs) == 2 })
	time.Sleep(200 * time.Millisecond)
	for _, c := range func() []relay.EdgeConnectivity { cs, _, _ := e.be.snapshot(); return cs }() {
		if c.Status == relay.EdgeOffline {
			t.Fatalf("a replaced connection must not report offline: %+v", c)
		}
	}
}

func TestCloseOnRevoke(t *testing.T) {
	for _, v := range []byte{4, 5} {
		e := newEnv(t, "")
		c, _ := ready(t, e, v)
		waitFor(t, "online", func() bool { cs, _, _ := e.be.snapshot(); return len(cs) == 1 })
		go e.srv.CloseEdgeEndpoint("ep_1", relay.EdgeCloseRevoked)
		if f := c.frameOf("close"); f["reason"] != relay.EdgeCloseRevoked {
			t.Fatalf("v%d close frame %v", v, f)
		}
		d := c.expectEnd()
		if v == 5 && (d == nil || d.ReasonCode != 0x87) {
			t.Fatalf("v5 disconnect %+v, want reason 0x87", d)
		}
		waitFor(t, "offline", func() bool { cs, _, _ := e.be.snapshot(); return len(cs) == 2 })
		cs, _, _ := e.be.snapshot()
		if cs[1].Status != relay.EdgeOffline || cs[1].Reason != relay.EdgeCloseRevoked || cs[1].Transport != relay.EdgeTransportMQTT {
			t.Fatalf("v%d offline %+v", v, cs[1])
		}
	}
}

func TestMaxPacket(t *testing.T) {
	e := newEnv(t, "")
	c, _ := ready(t, e, 4)
	c.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"event","pad":"`+strings.Repeat("x", MaxPacketBytes)+`"}`)
	c.expectEnd()
}

func TestSleepCycle(t *testing.T) {
	e := newEnv(t, "")
	c, _ := ready(t, e, 4)
	waitFor(t, "online", func() bool { cs, _, _ := e.be.snapshot(); return len(cs) == 1 })
	before := time.Now()
	c.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"sleep","for_s":300}`)
	c.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Disconnect}})
	waitFor(t, "offline", func() bool { cs, _, _ := e.be.snapshot(); return len(cs) == 2 })
	cs, _, _ := e.be.snapshot()
	off := cs[1]
	if off.Reason != relay.EdgeReasonSleep || off.Transport != relay.EdgeTransportMQTT {
		t.Fatalf("offline %+v, want reason sleep over mqtt", off)
	}
	if d := off.WakeAt.Sub(before); d < 299*time.Second || d > 305*time.Second {
		t.Fatalf("wake_at %s after the frame, want about 300 s", d)
	}
	res := e.srv.SendEdgeCommand(context.Background(), "ep_1", relay.EdgeCommand{Epoch: e.srv.EdgeEpoch("ep_1"), ResourceID: "res_relay1", Command: "set_relay", Args: json.RawMessage(`{"on":true}`)})
	if res.Status != relay.EdgeCommandNotConnected {
		t.Fatalf("command to a sleeping device: %+v", res)
	}
}

func TestCleanSessionAndKeepaliveClamp(t *testing.T) {
	e := newEnv(t, "")
	c := newClient(t, dialWS(t, e), 4)
	if ack := c.connect("ep_1", key1, false, 60); ack.ReasonCode != 0 || ack.SessionPresent {
		t.Fatalf("persistent session asked: connack %d present=%v, want 0 and no session", ack.ReasonCode, ack.SessionPresent)
	}
	c5 := newClient(t, dialWS(t, e), 5)
	ack := c5.connect("ep_1", key1, true, 5)
	if ack.ReasonCode != 0 || !ack.Properties.ServerKeepAliveFlag || ack.Properties.ServerKeepAlive != MinKeepalive {
		t.Fatalf("v5 keepalive 5: connack %#x server keepalive %v/%d, want %d", ack.ReasonCode, ack.Properties.ServerKeepAliveFlag, ack.Properties.ServerKeepAlive, MinKeepalive)
	}
}

func TestTCPListener(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	newEnv(t, addr)
	var conn net.Conn
	waitFor(t, "tcp listener", func() bool { conn, err = net.Dial("tcp", addr); return err == nil })
	c := newClient(t, conn, 4)
	if ack := c.connect("ep_1", key1, true, 60); ack.ReasonCode != 0 {
		t.Fatalf("connack %d", ack.ReasonCode)
	}
	c.subscribe(DownTopic("ep_1"))
	c.publish(UpTopic("ep_1"), 1, false, `{"v":2,"type":"hello","fw":"tcp","capabilities":`+testCaps+`}`)
	c.frameOf("welcome")
}

func TestAttachOffByDefault(t *testing.T) {
	srv := relay.NewServer(relay.ServerConfig{EdgeBackend: newFakeBackend()})
	b, err := Attach(srv)
	if b != nil || err != nil {
		t.Fatalf("attach with both settings off: %v %v", b, err)
	}
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, relay.EdgeMQTTPath, nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("%s with MQTT off: %d, want 404", relay.EdgeMQTTPath, rec.Code)
	}
}
