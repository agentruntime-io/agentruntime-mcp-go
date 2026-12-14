package relay

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay/edgecodec"
)

// Compact protocol (monorepo docs/architecture/EDGE_COMPACT_PROTOCOL_SPEC.md): codec picked by the hello, compact
// frames through the same engine, profile hellos, signatures, seq-only answers, max_rx.

// compactDevice is a test device speaking the compact codec.
type compactDevice struct {
	t  *testing.T
	ws *websocket.Conn
	s  *edgecodec.Session
}

func (d *compactDevice) send(js string) {
	d.t.Helper()
	frames, err := d.s.Encode([]byte(js))
	if err != nil {
		d.t.Fatalf("encode %s: %v", js, err)
	}
	for _, f := range frames {
		if err := d.ws.WriteMessage(websocket.BinaryMessage, f); err != nil {
			d.t.Fatal(err)
		}
	}
}

func (d *compactDevice) sendRaw(f []byte) {
	d.t.Helper()
	if err := d.ws.WriteMessage(websocket.BinaryMessage, f); err != nil {
		d.t.Fatal(err)
	}
}

// read returns the next frame decoded to JSON; text frames fail the test.
func (d *compactDevice) read() map[string]any {
	d.t.Helper()
	_ = d.ws.SetReadDeadline(time.Now().Add(3 * time.Second))
	mt, data, err := d.ws.ReadMessage()
	if err != nil {
		d.t.Fatal(err)
	}
	if mt != websocket.BinaryMessage {
		d.t.Fatalf("a compact session got a text frame: %s", data)
	}
	js, err := d.s.Decode(data)
	if err != nil {
		d.t.Fatalf("decode % x: %v", data, err)
	}
	var m map[string]any
	_ = json.Unmarshal(js, &m)
	return m
}

func (d *compactDevice) readType(typ string) map[string]any {
	d.t.Helper()
	for i := 0; i < 10; i++ {
		if m := d.read(); m["type"] == typ {
			return m
		}
	}
	d.t.Fatalf("no %s frame", typ)
	return nil
}

func dialCompact(t *testing.T, srvURL func() (*websocket.Conn, error), table *edgecodec.Table) *compactDevice {
	t.Helper()
	ws, err := srvURL()
	if err != nil {
		t.Fatal(err)
	}
	s := edgecodec.NewSession()
	s.SetTable(table)
	return &compactDevice{t: t, ws: ws, s: s}
}

func TestEdgeCompactSessionDynamic(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	tab, err := edgecodec.DynamicTable([]byte(testCaps))
	if err != nil {
		t.Fatal(err)
	}
	d := dialCompact(t, func() (*websocket.Conn, error) { ws, _, err := dialEdge(t, ts, edgeTestKey); return ws, err }, tab)
	d.send(`{"v":2,"type":"hello","fw":"compact-1.0","heartbeat_s":60,"capabilities":` + testCaps + `,"device":{"lib":"edge-arduino/0.3.0","features":[],"boot":3,"generation":0}}`)
	w := d.readType("welcome")
	if w["heartbeat_s"] != float64(60) || w["epoch"] != float64(1) {
		t.Fatalf("welcome %v", w)
	}
	b.mu.Lock()
	a := b.announced[0]
	b.mu.Unlock()
	if a.Codec != EdgeCodecCompact || a.HeartbeatS != 60 || a.Profile != nil || !strings.Contains(string(a.Capabilities), "set_relay") {
		t.Fatalf("announcement: codec %q heartbeat %d profile %v", a.Codec, a.HeartbeatS, a.Profile)
	}

	// A command through the engine, encoded on the way out; the compact ack answers it.
	res := make(chan EdgeCommandResult, 1)
	go func() {
		res <- srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{ID: "cmd_1", Resource: "relay1", Command: "set_relay",
			Args: json.RawMessage(`{"on":true}`), Seq: 11, Epoch: 1, Timeout: 3 * time.Second})
	}()
	cmd := d.readType("command")
	if cmd["command"] != "set_relay" || cmd["seq"] != float64(11) || cmd["args"].(map[string]any)["on"] != true {
		t.Fatalf("command %v", cmd)
	}
	d.send(`{"v":2,"type":"ack","id":"` + cmd["id"].(string) + `","status":"done","result":{"relay":true},"replayed":false}`)
	if r := <-res; r.Status != EdgeCommandDone || string(r.Result) != `{"relay":true}` {
		t.Fatalf("result %+v", r)
	}

	// An event: decoded, checked and batched as JSON; the event_ack comes back compact.
	d.send(`{"v":2,"type":"event","id":"1.3.1","resource":"relay1","event":"button_pressed","payload":{"count":2},"age_ms":0,"replay":false}`)
	ack := d.readType("event_ack")
	if ids := ack["ids"].([]any); len(ids) != 1 || ids[0] != "1.3.1" {
		t.Fatalf("event_ack %v", ack)
	}
	b.mu.Lock()
	ev := b.events[0]
	b.mu.Unlock()
	if ev.Event != "button_pressed" || string(ev.Payload) != `{"count":2}` || ev.HSeq != 1 || ev.Boot != 3 {
		t.Fatalf("event %+v", ev)
	}

	// Ping is answered with a compact pong.
	d.send(`{"v":2,"type":"ping"}`)
	d.readType("pong")

	// A late ack whose seq the session does not know goes to the backend by seq.
	d.sendRaw([]byte{0x11, 0, 7, 0, 0, 0, 77, 255, 255, 0})
	edgeWaitFor(t, "seq-only report", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		for _, r := range b.reports {
			if r.ID == "" && r.Seq == 77 && r.Report == EdgeCommandDone {
				return true
			}
		}
		return false
	})

	// A body that does not fit its layout is refused and the session stays.
	d.sendRaw([]byte{0x03, 0, 1, 9})
	if e := d.readType("error"); e["code"] != "invalid_frame" {
		t.Fatalf("bad ping body: %v", e)
	}
	d.send(`{"v":2,"type":"ping"}`)
	d.readType("pong")

	// A text frame on a compact session is refused and closes it (spec 4, conformance C1).
	_ = d.ws.WriteMessage(websocket.TextMessage, []byte(`{"v":2,"type":"ping"}`))
	if e := d.readType("error"); e["code"] != "invalid_frame" {
		t.Fatalf("text on compact: %v", e)
	}
	if c := d.readType("close"); c["reason"] != "protocol_error" {
		t.Fatalf("close after text on compact: %v", c)
	}
}

const profileTable = `{"mode":"profile","profile":{"number":1042,"version":3,"hash":"924d33601fda955e"},
 "resources":[{"index":0,"key":"relay1","commands":[{"id":1,"name":"set_relay","sig":"1111111111111111",
  "args":[{"n":1,"name":"on","type":"bool","required":true}],"result":[{"n":1,"name":"relay","type":"bool"}],
  "args_encoding":"fixed","result_encoding":"fixed"}],
  "events":[{"id":1,"name":"button_pressed","fields":[{"n":1,"name":"count","type":"uint16"}],"encoding":"fixed"}],
  "state":[{"n":1,"name":"relay","type":"bool"}],"state_encoding":"fixed"}]}`

const profileDoc = `{"resources":[{"key":"relay1","resource_type":"device","commands":{"set_relay":{"class":"undoable",
 "input_schema":{"type":"object","properties":{"on":{"type":"boolean"}},"required":["on"],"additionalProperties":false}}},
 "events":{"button_pressed":{"payload_schema":{"type":"object","properties":{"count":{"type":"integer","minimum":0,"maximum":65535}},"additionalProperties":false}}},
 "state_schema":{"type":"object","properties":{"relay":{"type":"boolean"}},"additionalProperties":false}}]}`

func TestEdgeCompactProfileSession(t *testing.T) {
	b := newFakeEdgeBackend()
	var tab edgecodec.Table
	_ = json.Unmarshal([]byte(profileTable), &tab)
	b.profileDoc, b.wire = profileDoc, &tab
	srv, ts := newEdgeServer(t, b)
	d := dialCompact(t, func() (*websocket.Conn, error) { ws, _, err := dialEdge(t, ts, edgeTestKey); return ws, err }, &tab)
	d.send(`{"v":2,"type":"hello","fw":"relay-1.0","heartbeat_s":5,"max_rx":1024,"profile":{"number":1042,"version":3,"hash":"924d33601fda955e"},
	 "device":{"lib":"edge-arduino/0.3.0","features":[],"boot":1,"generation":0}}`)
	w := d.readType("welcome")
	if w["heartbeat_s"] != float64(30) {
		t.Fatalf("heartbeat clamped to the minimum: %v", w["heartbeat_s"])
	}
	b.mu.Lock()
	a := b.announced[0]
	b.mu.Unlock()
	if a.Profile == nil || a.Profile.Number != 1042 || a.Capabilities != nil || a.HeartbeatS != 30 {
		t.Fatalf("announcement: %+v", a)
	}
	// A command authorized against another signature is not sent.
	r := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{ID: "cmd_x", Resource: "relay1", Command: "set_relay",
		Args: json.RawMessage(`{"on":true}`), Seq: 3, Epoch: 1, Sig: "2222222222222222"})
	if r.Status != EdgeCommandFailed || r.Code != EdgeCodeIncompatibleProfile || !r.NotExecuted {
		t.Fatalf("signature mismatch: %+v", r)
	}
	// The matching signature goes out with fixed args.
	res := make(chan EdgeCommandResult, 1)
	go func() {
		res <- srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{ID: "cmd_y", Resource: "relay1", Command: "set_relay",
			Args: json.RawMessage(`{"on":false}`), Seq: 4, Epoch: 1, Sig: "1111111111111111", Timeout: 3 * time.Second})
	}()
	cmd := d.readType("command")
	if cmd["args"].(map[string]any)["on"] != false {
		t.Fatalf("command %v", cmd)
	}
	d.send(`{"v":2,"type":"ack","id":"` + cmd["id"].(string) + `","status":"done","result":{"relay":false},"replayed":false}`)
	if r := <-res; r.Status != EdgeCommandDone || string(r.Result) != `{"relay":false}` {
		t.Fatalf("result %+v", r)
	}
	d.send(`{"v":2,"type":"state","resource":"relay1","state":{"relay":false},"sseq":1,"age_ms":0}`)
	edgeWaitFor(t, "state", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.states) == 1 && string(b.states[0].State) == `{"relay":false}`
	})

	// A length that does not match the bytes that follow closes the connection (spec 3.1, conformance C2).
	d.sendRaw([]byte{0x03, 0, 5})
	if e := d.readType("error"); e["code"] != "invalid_frame" {
		t.Fatalf("bad length: %v", e)
	}
	if c := d.readType("close"); c["reason"] != "protocol_error" {
		t.Fatalf("close after a bad length: %v", c)
	}
}

func TestEdgeMaxRxSplitsRecheck(t *testing.T) {
	b := newFakeEdgeBackend()
	for i := 0; i < 32; i++ {
		b.recheck = append(b.recheck, EdgeRecheck{ID: "cmd_" + string(rune('a'+i%26)) + strings.Repeat("x", i/26+1), Seq: int64(100 + i), Generation: 1, Boot: 1, Tracking: "volatile"})
	}
	_, ts := newEdgeServer(t, b)
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	sendJSON(t, ws, `{"v":2,"type":"hello","fw":"t","max_rx":1024,"capabilities":`+testCaps+`}`)
	w := readFrame(t, ws)
	if items := w["recheck"].([]any); len(items) != 5 || w["recheck_more"] != true {
		t.Fatalf("a 1 KB device gets 5 recheck items and recheck_more: %d %v", len(items), w["recheck_more"])
	}
}
