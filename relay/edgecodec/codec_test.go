package edgecodec

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "rewrite testdata/compact_frames.json")

// relayTable is the profile table control answers for the RelayButton profile (acme.relay_button v3).
const relayTableJSON = `{"mode":"profile","profile":{"number":1042,"version":3,"hash":"924d33601fda955e"},
 "resources":[{"index":0,"key":"relay1",
  "commands":[{"id":1,"name":"set_relay","sig":"0011223344556677","args":[{"n":1,"name":"on","type":"bool","required":true}],
    "result":[{"n":1,"name":"relay","type":"bool"}],"args_encoding":"fixed","result_encoding":"fixed"},
   {"id":2,"name":"configure","sig":"8899aabbccddeeff","args":[{"n":1,"name":"label","type":"string","max_len":300},
    {"n":2,"name":"mode","type":"enum","values":["off","auto","on"]},{"n":3,"name":"levels","type":"array","items":{"type":"uint8"}},
    {"n":4,"name":"blob","type":"bytes","max_len":16},{"n":5,"name":"gain","type":"float"}],
    "result":[{"n":1,"name":"ok","type":"bool"}],"args_encoding":"cbor","result_encoding":"cbor"}],
  "events":[{"id":1,"name":"button_pressed","fields":[{"n":1,"name":"count","type":"uint16"}],"encoding":"fixed"},
   {"id":2,"name":"reading","fields":[{"n":1,"name":"celsius","type":"float32","required":true},{"n":2,"name":"note","type":"string","max_len":20},
    {"n":3,"name":"delta","type":"int16"}],"encoding":"fixed"}],
  "state":[{"n":1,"name":"relay","type":"bool"}],"state_encoding":"fixed"}]}`

const dynamicCaps = `{"resources":[{"key":"relay1","resource_type":"device","name":"Living room switch",
 "commands":{"set_relay":{"class":"undoable","input_schema":{"type":"object","properties":{"on":{"type":"boolean"}}}}},
 "events":{"button_pressed":{}},"state_schema":{"type":"object"}}]}`

func table(t *testing.T, raw string) *Table {
	t.Helper()
	var tab Table
	if err := json.Unmarshal([]byte(raw), &tab); err != nil {
		t.Fatal(err)
	}
	return &tab
}

// pair is a device session and a relay session sharing a table.
func pair(t *testing.T, tab *Table) (dev, rel *Session) {
	dev, rel = NewSession(), NewSession()
	dev.SetTable(tab)
	rel.SetTable(tab)
	return
}

// send encodes js on from, decodes on to, and returns the frames and the decoded JSON.
func send(t *testing.T, from, to *Session, js string) ([][]byte, map[string]any) {
	t.Helper()
	frames, err := from.Encode([]byte(js))
	if err != nil {
		t.Fatalf("encode %s: %v", js, err)
	}
	var got map[string]any
	for _, f := range frames {
		out, err := to.Decode(f)
		if err != nil {
			t.Fatalf("decode % x: %v", f, err)
		}
		got = jsonMap(t, out)
	}
	return frames, got
}

func jsonMap(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var m map[string]any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("%s: %v", b, err)
	}
	return m
}

// same compares a decoded frame with the expected JSON on the expected keys only.
func same(t *testing.T, got map[string]any, want string) {
	t.Helper()
	w := jsonMap(t, []byte(want))
	for k, v := range w {
		if !reflect.DeepEqual(norm(got[k]), norm(v)) {
			t.Errorf("%s: got %v, want %v (frame %v)", k, got[k], v, got)
		}
	}
}

func norm(v any) any {
	b, _ := json.Marshal(v)
	var out any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	_ = dec.Decode(&out)
	return out
}

func TestRoundTripProfile(t *testing.T) {
	tab := table(t, relayTableJSON)
	dev, rel := pair(t, tab)

	hello := `{"v":2,"type":"hello","fw":"relay-button-1.0","heartbeat_s":120,"max_rx":1024,
	 "profile":{"number":1042,"version":3,"hash":"924d33601fda955e"},
	 "device":{"lib":"edge-arduino/0.3.0","features":["journal","outbox","rekey"],"boot":7,"generation":2,
	  "journal":{"id":"0a1b2c3d","slots":8},"outbox":{"ram":16,"persistent":16},
	  "storage":{"persistent":true,"journal":{"slots":8,"free":6,"blocked":1,"evicted_unretired":0},
	   "outbox":{"ram":[1,16],"persistent":[2,16]},"budget":{"left":40,"per_hour":288},"oldest_undelivered_s":5,
	   "dropped_total":3,"fallbacks_total":0,"write_failures":1,"degraded":["journal_full"]}}}`
	f, got := send(t, dev, rel, hello)
	same(t, got, hello)
	if len(f[0]) > 120 {
		t.Errorf("hello is %d bytes", len(f[0]))
	}

	welcome := `{"v":2,"type":"welcome","endpoint_id":"ep_x","epoch":41,"generation":2,"heartbeat_s":120,"queued":0,
	 "accepted":{"relay1":["configure","set_relay"]},"pending":{},"unavailable":{"relay1":{"configure":"journal_required"}},
	 "limits":{"mcp_frame_bytes":65536,"events_per_s":10,"event_burst":50,"replay_per_s":20,"replay_burst":50,"event_window":8},
	 "recheck":[{"id":"cmd_old0000000000000000","seq":99,"generation":2,"boot":6,"tracking":"journal"}],"recheck_more":true,
	 "journal_ack":[97,98]}`
	_, got = send(t, rel, dev, welcome)
	same(t, strings2(got), `{"epoch":41,"generation":2,"heartbeat_s":120,"accepted":{"relay1":["configure","set_relay"]},
	 "unavailable":{"relay1":{"configure":"journal_required"}},"recheck_more":true,"journal_ack":[97,98]}`)
	ck := CommandKey("cmd_old0000000000000000")
	if items := got["recheck"].([]any); items[0].(map[string]any)["id"] != hex.EncodeToString(ck[:]) {
		t.Errorf("device sees the recheck item by its command key: %v", items)
	}

	cmd := `{"v":2,"type":"command","id":"cmd_9fK2mQ7xR4tY8wZ1aB3c","seq":1287,"epoch":41,"resource":"relay1","command":"set_relay","args":{"on":true},"ttl_ms":10000}`
	f, got = send(t, rel, dev, cmd)
	if len(f[0]) != 25 {
		t.Errorf("set_relay command is %d bytes, want 25 (24 + 1 fixed byte)", len(f[0]))
	}
	devID := got["id"].(string)
	same(t, got, `{"seq":1287,"epoch":41,"resource":"relay1","command":"set_relay","args":{"on":true},"ttl_ms":10000}`)

	ack := `{"v":2,"type":"ack","id":"` + devID + `","status":"done","result":{"relay":true},"replayed":false}`
	f, got = send(t, dev, rel, ack)
	if len(f[0]) != 12 {
		t.Errorf("ack is %d bytes, want 12 (result: presence bitmap + 1 byte)", len(f[0]))
	}
	same(t, got, `{"id":"cmd_9fK2mQ7xR4tY8wZ1aB3c","seq":1287,"status":"done","result":{"relay":true},"replayed":false}`)

	stage := `{"v":2,"type":"stage","id":"` + devID + `","stage":"executing"}`
	_, got = send(t, dev, rel, stage)
	same(t, got, `{"id":"cmd_9fK2mQ7xR4tY8wZ1aB3c","stage":"executing"}`)

	cfg := `{"v":2,"type":"command","id":"cmd_cfg","seq":1288,"epoch":41,"resource":"relay1","command":"configure",
	 "args":{"label":"porch","mode":"auto","levels":[1,2,3],"blob":"AAEC","gain":0.5},"ttl_ms":5000,"journal":true,"order":"latest"}`
	_, got = send(t, rel, dev, cfg)
	same(t, got, `{"args":{"label":"porch","mode":"auto","levels":[1,2,3],"blob":"AAEC","gain":0.5},"journal":true,"order":"latest"}`)
	failed := `{"v":2,"type":"ack","id":"` + got["id"].(string) + `","status":"failed","error":"jammed","result":{"ok":false,"extra_diag":7},"recorded":false}`
	_, got = send(t, dev, rel, failed)
	same(t, got, `{"id":"cmd_cfg","status":"failed","error":"jammed","result":{"ok":false,"extra_diag":7},"recorded":false}`)

	outcome := `{"v":2,"type":"outcome","id":"` + hex.EncodeToString(ck[:]) + `","seq":99,"status":"executing","interrupted":true}`
	_, got = send(t, dev, rel, outcome)
	same(t, got, `{"id":"cmd_old0000000000000000","seq":99,"status":"executing","interrupted":true}`)

	ev := `{"v":2,"type":"event","id":"2.7.5","resource":"relay1","event":"button_pressed","payload":{"count":3},"age_ms":0,"replay":false}`
	f, got = send(t, dev, rel, ev)
	if len(f[0]) != 13 {
		t.Errorf("live event is %d bytes, want 13", len(f[0]))
	}
	same(t, got, ev)
	old := `{"v":2,"type":"event","id":"1.3.9","resource":"relay1","event":"reading","payload":{"celsius":21.5,"delta":-4},"key":"k1","replay":true}`
	_, got = send(t, dev, rel, old)
	same(t, got, old)
	if _, timed := got["age_ms"]; timed {
		t.Error("a replayed record without age or ts must stay without them (time unknown)")
	}

	eack := `{"v":2,"type":"event_ack","ids":["2.7.5","2.7.6","2.7.7","1.3.9"],"refused":[{"id":"2.7.9","code":"invalid_payload"}]}`
	frames, err := rel.Encode([]byte(eack))
	if err != nil || len(frames) != 2 {
		t.Fatalf("event_ack: %v %d frames", err, len(frames))
	}
	one, _ := rel.Encode([]byte(`{"v":2,"type":"event_ack","ids":["2.7.5"]}`))
	if len(one[0]) != 11 {
		t.Errorf("single event_ack is %d bytes, want 11", len(one[0]))
	}
	var ids []any
	for _, fr := range frames {
		out, err := dev.Decode(fr)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, jsonMap(t, out)["ids"].([]any)...)
	}
	if len(ids) != 4 {
		t.Errorf("event_ack ids: %v", ids)
	}

	st := `{"v":2,"type":"state","resource":"relay1","state":{"relay":true},"sseq":1,"age_ms":0}`
	f, got = send(t, dev, rel, st)
	if len(f[0]) != 11 {
		t.Errorf("plain state is %d bytes, want 11", len(f[0]))
	}
	same(t, got, st)
	hist := `{"v":2,"type":"state","history":true,"id":"2.7.8","resource":"relay1","state":{"relay":false},"age_ms":1500,"replay":true}`
	_, got = send(t, dev, rel, hist)
	same(t, got, hist)

	for _, js := range []string{
		`{"v":2,"type":"desired","resource":"relay1","state":{"relay":true}}`,
		`{"v":2,"type":"close","reason":"server_shutdown","reconnect_after_ms":4000}`,
		`{"v":2,"type":"recheck","items":[{"id":"cmd_x","seq":5,"generation":2,"boot":7,"tracking":"volatile"}],"more":false}`,
		`{"v":2,"type":"journal_ack","seqs":[1,2,3]}`,
		`{"v":2,"type":"rekey","key":"are_ep_x_abc","id":"rk1"}`,
		`{"v":2,"type":"mcp_request","id":"m1","resource":"local","body":{"jsonrpc":"2.0","method":"tools/list","id":1}}`,
	} {
		_, got = send(t, rel, dev, js)
		m := jsonMap(t, []byte(js))
		if m["type"] == "recheck" {
			continue // ids become command keys on the device
		}
		same(t, got, js)
	}
	for _, js := range []string{
		`{"v":2,"type":"sleep","for_s":3600}`,
		`{"v":2,"type":"health","storage":{"persistent":false,"outbox":{"ram":[0,16],"persistent":[0,0]},"oldest_undelivered_s":0,"dropped_total":0,"fallbacks_total":0,"write_failures":0,"degraded":[]}}`,
		`{"v":2,"type":"events_dropped","id":"2.7.10","resource":"relay1","event":"button_pressed","ranges":[[3,4],[8,8]],"count":3,"reason":"overflow","age_ms":0}`,
		`{"v":2,"type":"error","code":"stale_session","message":"","id":"` + devID + `"}`,
		`{"v":2,"type":"error","code":"rate_limited","message":"slow","id":"2.7.11","retry_after_ms":1000}`,
		`{"v":2,"type":"ota_status","id":"ota1","state":"downloading","progress":40}`,
		`{"v":2,"type":"mcp_response","id":"m1","status":200,"body":{"jsonrpc":"2.0","result":{"tools":[]},"id":1}}`,
	} {
		_, got = send(t, dev, rel, js)
		want := js
		if strings.Contains(js, `"code":"stale_session"`) {
			want = `{"code":"stale_session","id":"cmd_9fK2mQ7xR4tY8wZ1aB3c"}`
		}
		same(t, got, want)
	}
	f, _ = send(t, rel, dev, `{"v":2,"type":"ping","id":"p1"}`)
	if len(f[0]) != 3 {
		t.Errorf("ping is %d bytes", len(f[0]))
	}
}

// strings2 sorts the accepted lists so the comparison does not depend on order.
func strings2(m map[string]any) map[string]any {
	if acc, ok := m["accepted"].(map[string]any); ok {
		for k, v := range acc {
			l := v.([]any)
			if len(l) == 2 && l[0].(string) > l[1].(string) {
				l[0], l[1] = l[1], l[0]
			}
			acc[k] = l
		}
	}
	return m
}

func TestRoundTripDynamic(t *testing.T) {
	tab, err := DynamicTable([]byte(dynamicCaps))
	if err != nil {
		t.Fatal(err)
	}
	dev, rel := pair(t, tab)
	hello := `{"v":2,"type":"hello","fw":"x","capabilities":` + dynamicCaps + `,"device":{"lib":"edge-arduino/0.3.0","features":[],"boot":1,"generation":0}}`
	_, got := send(t, dev, rel, hello)
	if got["capabilities"] == nil || got["profile"] != nil {
		t.Fatalf("dynamic hello: %v", got)
	}
	cmd := `{"v":2,"type":"command","id":"cmd_a","seq":3,"epoch":1,"resource":"relay1","command":"set_relay","args":{"on":true},"ttl_ms":1000}`
	f, got := send(t, rel, dev, cmd)
	if len(f[0]) != 29 {
		t.Errorf("dynamic command is %d bytes, want 29 (24 + {\"on\":true} with a text key)", len(f[0]))
	}
	same(t, got, `{"args":{"on":true}}`)
	ack := `{"v":2,"type":"ack","id":"` + got["id"].(string) + `","status":"done","result":{"relay":true,"n":1.25}}`
	_, got = send(t, dev, rel, ack)
	same(t, got, `{"id":"cmd_a","result":{"relay":true,"n":1.25}}`)
	ev := `{"v":2,"type":"event","id":"0.1.1","resource":"relay1","event":"button_pressed","payload":{"count":3,"who":"me"},"age_ms":250}`
	_, got = send(t, dev, rel, ev)
	same(t, got, ev)
	// A late ack whose seq this session does not know: the relay reports it by seq.
	late, _ := frame(OpAck, []byte{0, 0, 0, 77, 255, 255, 0})
	out, err := rel.Decode(late)
	if err != nil {
		t.Fatal(err)
	}
	same(t, jsonMap(t, out), `{"id":"","seq":77,"status":"done"}`)
}

func TestFixedEncoding(t *testing.T) {
	n := func(v int) *int { return &v }
	fields := []Field{
		{N: 1, Name: "a", Type: "int8", Required: true},
		{N: 2, Name: "b", Type: "uint32"},
		{N: 3, Name: "c", Type: "string", MaxLen: n(10)},
		{N: 4, Name: "d", Type: "float64", Required: true},
		{N: 5, Name: "e", Type: "enum", Values: []string{"x", "y"}},
	}
	spec := ValueSpec{Typed: true, Encoding: EncodingFixed, Fields: fields}
	b, err := EncodeValue(spec, []byte(`{"a":-2,"c":"hi","d":1.5,"e":"y"}`))
	if err != nil {
		t.Fatal(err)
	}
	// bitmap: optional b(bit0) absent, c(bit1) present, e(bit2) present -> 0b110 = 0x06; a=0xfe; c=02 'h' 'i'; d; e=01
	want := "06" + "fe" + "026869" + "3ff8000000000000" + "01"
	if hex.EncodeToString(b) != want {
		t.Errorf("fixed bytes %x, want %s", b, want)
	}
	back, err := DecodeValue(spec, b)
	if err != nil {
		t.Fatal(err)
	}
	same(t, jsonMap(t, back), `{"a":-2,"c":"hi","d":1.5,"e":"y"}`)
	for _, bad := range []string{`{"a":200,"d":1}`, `{"d":1}`, `{"a":1,"d":1,"zz":1}`, `{"a":1,"d":1,"c":"far too long here"}`} {
		if _, err := EncodeValue(spec, []byte(bad)); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
	if _, err := DecodeValue(spec, append(b, 0)); err == nil {
		t.Error("extra byte accepted")
	}
	if _, err := DecodeValue(spec, b[:3]); err == nil {
		t.Error("short value accepted")
	}
}

func TestFramingErrors(t *testing.T) {
	s := NewSession()
	for name, f := range map[string][]byte{
		"short":            {0x03},
		"length mismatch":  {0x03, 0, 1},
		"extended on ping": {0x03, 0xff, 0xff, 0, 0, 0, 0},
		"unknown opcode":   {0x7e, 0, 0},
		"bad cbor health":  {0x08, 0, 1, 0xff},
		"indefinite cbor":  {0x08, 0, 2, 0x9f, 0xff},
		"tagged cbor":      {0x08, 0, 2, 0xc1, 0x00},
		"trailing ping":    {0x03, 0, 1, 0},
	} {
		if _, err := s.Decode(f); err == nil || !errors.Is(err, ErrFrame) {
			t.Errorf("%s: %v", name, err)
		}
	}
	big := make([]byte, 70000)
	if _, err := Header(OpEvent, len(big)); err == nil {
		t.Error("extended length allowed on an event")
	}
	h, err := Header(OpMCPResponse, len(big))
	if err != nil || len(h) != 7 {
		t.Fatalf("extended MCP header: %v", err)
	}
	op, body, err := Split(append(h, big...))
	if err != nil || op != OpMCPResponse || len(body) != len(big) {
		t.Errorf("extended split: %v", err)
	}
	r := bytes.NewReader(append(h, big...))
	if fr, err := ReadFrame(r, 1<<20); err != nil || len(fr) != len(h)+len(big) {
		t.Errorf("ReadFrame: %v", err)
	}
	if _, err := ReadFrame(bytes.NewReader(append(h, big...)), 1000); err == nil {
		t.Error("ReadFrame took a frame over its max")
	}
}

func FuzzDecode(f *testing.F) {
	tab := &Table{}
	_ = json.Unmarshal([]byte(relayTableJSON), tab)
	f.Add([]byte{0x20, 0, 10, 0x40, 0, 0, 0, 5, 0, 1, 0, 0, 3})
	f.Add([]byte{0x01, 0, 4, 1, 1, 0, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		s := NewSession()
		s.SetTable(tab)
		out, err := s.Decode(b)
		if err == nil && !json.Valid(out) {
			t.Fatalf("decoded to invalid JSON: %s", out)
		}
	})
}

// --- golden vectors (shared with edge-arduino, edge-micropython and agentruntime-cli) ---

type vector struct {
	Name  string          `json:"name"`
	Table string          `json:"table"` // "profile" (relayTable) or "dynamic" (dynamicCaps)
	Dir   string          `json:"dir"`   // up (device -> cloud) or down
	JSON  json.RawMessage `json:"json"`
	Hex   string          `json:"hex"`
}

func vectorFrames() []vector {
	return []vector{
		{Name: "hello_profile", Table: "profile", Dir: "up", JSON: json.RawMessage(`{"v":2,"type":"hello","fw":"relay-button-1.0","heartbeat_s":120,"max_rx":1024,"profile":{"number":1042,"version":3,"hash":"924d33601fda955e"},"device":{"lib":"edge-arduino/0.3.0","features":[],"boot":1,"generation":0,"outbox":{"ram":64,"persistent":0},"storage":{"persistent":false,"outbox":{"ram":[0,64],"persistent":[0,0]},"oldest_undelivered_s":0,"dropped_total":0,"fallbacks_total":0,"write_failures":0,"degraded":[]}}}`)},
		{Name: "welcome_profile", Table: "profile", Dir: "down", JSON: json.RawMessage(`{"v":2,"type":"welcome","endpoint_id":"ep_x","epoch":41,"generation":1,"heartbeat_s":120,"queued":0,"accepted":{"relay1":["set_relay"]},"pending":{},"limits":{"mcp_frame_bytes":65536,"events_per_s":10,"event_burst":50,"replay_per_s":20,"replay_burst":50,"event_window":8}}`)},
		{Name: "command_set_relay_fixed", Table: "profile", Dir: "down", JSON: json.RawMessage(`{"v":2,"type":"command","id":"cmd_9fK2mQ7xR4tY8wZ1aB3c","seq":1287,"epoch":41,"resource":"relay1","command":"set_relay","args":{"on":true},"ttl_ms":10000}`)},
		{Name: "command_configure_cbor", Table: "profile", Dir: "down", JSON: json.RawMessage(`{"v":2,"type":"command","id":"cmd_cfg","seq":1288,"epoch":41,"resource":"relay1","command":"configure","args":{"blob":"AAEC","gain":0.5,"label":"porch","levels":[1,2,3],"mode":"auto"},"ttl_ms":5000,"journal":true,"order":"latest"}`)},
		{Name: "ack_done_fixed", Table: "profile", Dir: "up", JSON: json.RawMessage(`{"v":2,"type":"ack","id":"cmd_9fK2mQ7xR4tY8wZ1aB3c","status":"done","result":{"relay":true},"replayed":false}`)},
		{Name: "stage_executing", Table: "profile", Dir: "up", JSON: json.RawMessage(`{"v":2,"type":"stage","id":"cmd_9fK2mQ7xR4tY8wZ1aB3c","stage":"executing"}`)},
		{Name: "event_live_fixed", Table: "profile", Dir: "up", JSON: json.RawMessage(`{"v":2,"type":"event","id":"1.1.1","resource":"relay1","event":"button_pressed","payload":{"count":3},"age_ms":0,"replay":false}`)},
		{Name: "event_replay_full_id_time_unknown", Table: "profile", Dir: "up", JSON: json.RawMessage(`{"v":2,"type":"event","id":"1.0.9","resource":"relay1","event":"reading","payload":{"celsius":21.5,"delta":-4},"key":"k1","replay":true}`)},
		{Name: "event_ack_one", Table: "profile", Dir: "down", JSON: json.RawMessage(`{"v":2,"type":"event_ack","ids":["1.1.1"]}`)},
		{Name: "state_plain_fixed", Table: "profile", Dir: "up", JSON: json.RawMessage(`{"v":2,"type":"state","resource":"relay1","state":{"relay":true},"sseq":1,"age_ms":0}`)},
		{Name: "ping", Table: "profile", Dir: "down", JSON: json.RawMessage(`{"v":2,"type":"ping"}`)},
		{Name: "close_shutdown", Table: "profile", Dir: "down", JSON: json.RawMessage(`{"v":2,"type":"close","reason":"server_shutdown","reconnect_after_ms":4000}`)},
		{Name: "command_dynamic", Table: "dynamic", Dir: "down", JSON: json.RawMessage(`{"v":2,"type":"command","id":"cmd_a","seq":3,"epoch":1,"resource":"relay1","command":"set_relay","args":{"on":true},"ttl_ms":1000}`)},
		{Name: "event_dynamic", Table: "dynamic", Dir: "up", JSON: json.RawMessage(`{"v":2,"type":"event","id":"1.1.2","resource":"relay1","event":"button_pressed","payload":{"count":3},"age_ms":250,"replay":false}`)},
	}
}

func TestVectors(t *testing.T) {
	path := filepath.Join("testdata", "compact_frames.json")
	prof := table(t, relayTableJSON)
	dyn, _ := DynamicTable([]byte(dynamicCaps))
	session := func(kind string) (*Session, *Session) {
		tab := prof
		if kind == "dynamic" {
			tab = dyn
		}
		// Both ends have seen the command (the ack and stage name it) and have generation 1, boot 1.
		dev, rel := pair(t, tab)
		for _, s := range []*Session{dev, rel} {
			s.SetGeneration(1)
			s.SetBoot(1)
			s.remember(1287, cmdRef{ID: "cmd_9fK2mQ7xR4tY8wZ1aB3c", Res: 0, Cmd: 1})
		}
		return dev, rel
	}
	var vs []vector
	for _, v := range vectorFrames() {
		dev, rel := session(v.Table)
		from := rel
		if v.Dir == "up" {
			from = dev
		}
		frames, err := from.Encode(v.JSON)
		if err != nil || len(frames) != 1 {
			t.Fatalf("%s: %v", v.Name, err)
		}
		v.Hex = hex.EncodeToString(frames[0])
		vs = append(vs, v)
	}
	if *update {
		doc := map[string]any{
			"about":  "Golden frames of the AgentRuntime Edge compact codec (EDGE_COMPACT_PROTOCOL_SPEC.md section 3). Generated by agentruntime-mcp-go relay/edgecodec (go test -run TestVectors -update); shared with edge-arduino, edge-micropython and agentruntime-cli. Sessions: generation 1, boot 1; seq 1287 names cmd_9fK2mQ7xR4tY8wZ1aB3c (resource 0, command 1).",
			"tables": map[string]any{"profile": json.RawMessage(relayTableJSON), "dynamic_capabilities": json.RawMessage(dynamicCaps)},
			"codes":  CodesJSON(),
			"frames": vs,
		}
		b, _ := json.MarshalIndent(doc, "", "  ")
		if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run with -update)", err)
	}
	var doc struct {
		Frames []vector `json:"frames"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Frames) != len(vs) {
		t.Fatalf("vectors file has %d frames, the test %d (run with -update)", len(doc.Frames), len(vs))
	}
	for i, v := range doc.Frames {
		if v.Hex != vs[i].Hex {
			t.Errorf("%s: encodes to %s, file says %s", v.Name, vs[i].Hex, v.Hex)
		}
		dev, rel := session(v.Table)
		to := dev
		if v.Dir == "up" {
			to = rel
		}
		b, _ := hex.DecodeString(v.Hex)
		out, err := to.Decode(b)
		if err != nil {
			t.Errorf("%s: decode: %v", v.Name, err)
			continue
		}
		got := jsonMap(t, out)
		want := jsonMap(t, v.JSON)
		for k, wv := range want {
			if k == "endpoint_id" || k == "id" && v.Dir == "down" {
				continue // the device does not get these back (endpoint id from its key; command keys)
			}
			if !reflect.DeepEqual(norm(got[k]), norm(wv)) {
				t.Errorf("%s: %s = %v, want %v", v.Name, k, got[k], wv)
			}
		}
	}
}
