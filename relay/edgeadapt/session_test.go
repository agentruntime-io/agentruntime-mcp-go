package edgeadapt

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const testEP = "ep_test"

type sample struct {
	Name     string          `json:"name"`
	Topic    string          `json:"topic"`
	Payload  json.RawMessage `json:"payload"`
	Text     *string         `json:"text"`
	Retained bool            `json:"retained"`
	Outside  bool            `json:"outside"`
}

func (s sample) bytes() []byte {
	if s.Text != nil {
		return []byte(*s.Text)
	}
	return s.Payload
}

func loadSamples(t *testing.T, file string) map[string]sample {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "samples", file))
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Samples []sample `json:"samples"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	out := map[string]sample{}
	for _, s := range f.Samples {
		out[s.Name] = s
	}
	return out
}

// rig drives one session with a clock and remembers the samples.
type rig struct {
	t       *testing.T
	s       *Session
	now     time.Time
	samples map[string]sample
}

func newRig(t *testing.T, template string, vars map[string]any, samples string) *rig {
	t.Helper()
	raw, err := Render(template, vars)
	if err != nil {
		t.Fatal(err)
	}
	m, err := Compile(raw, testEP)
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{t: t, s: NewSession(m), now: time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)}
	if samples != "" {
		r.samples = loadSamples(t, samples)
	}
	return r
}

func (r *rig) welcome(extra string) Output {
	return r.s.FromCore([]byte(`{"v":2,"type":"welcome","endpoint_id":"`+testEP+`","epoch":5,"generation":3,"accepted":{},"pending":{},"limits":{},"queued":0`+extra+`}`), r.now)
}

func (r *rig) send(name string) Output {
	r.t.Helper()
	s, ok := r.samples[name]
	if !ok {
		r.t.Fatalf("no sample %s", name)
	}
	return r.s.FromDevice(Base(testEP)+"/"+s.Topic, s.bytes(), r.now)
}

func (r *rig) command(id string, seq int64, resource, command, args, more string) Output {
	return r.s.FromCore([]byte(fmt.Sprintf(`{"v":2,"type":"command","id":%q,"seq":%d,"epoch":5,"resource":%q,"command":%q,"args":%s,"ttl_ms":10000%s}`,
		id, seq, resource, command, args, more)), r.now)
}

func (r *rig) advance(d time.Duration) Output {
	r.now = r.now.Add(d)
	return r.s.Tick(r.now)
}

type frame map[string]any

func frames(t *testing.T, o Output) []frame {
	t.Helper()
	var out []frame
	for _, b := range o.Frames {
		var f frame
		if err := json.Unmarshal(b, &f); err != nil {
			t.Fatalf("frame %s: %v", b, err)
		}
		if f["v"] != float64(2) {
			t.Fatalf("frame without v 2: %s", b)
		}
		out = append(out, f)
	}
	return out
}

func onlyFrame(t *testing.T, o Output, typ string) frame {
	t.Helper()
	fs := frames(t, o)
	if len(fs) != 1 || fs[0]["type"] != typ {
		t.Fatalf("want one %s frame, got %s", typ, o.Frames)
	}
	return fs[0]
}

func js(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestShellySwitchStateAndCoalescing(t *testing.T) {
	r := newRig(t, "shelly_gen2_switch", nil, "shelly_gen2.json")
	// Retained online and the first status arrive before welcome: state waits for it.
	if o := r.send("online"); len(o.Frames) != 0 || o.End != "" {
		t.Fatalf("online: %+v", o)
	}
	if o := r.send("status_switch0"); len(o.Frames) != 0 {
		t.Fatalf("state before welcome: %s", o.Frames)
	}
	o := r.welcome("")
	if len(o.Publishes) != 1 || o.Publishes[0].Topic != "edge/ext/ep_test/command" || string(o.Publishes[0].Payload) != "status_update" ||
		o.Publishes[0].QoS != 1 {
		t.Fatalf("on_connect: %+v", o.Publishes)
	}
	st := onlyFrame(t, o, "state")
	if st["resource"] != "switch0" || js(st["state"]) != `{"energy_wh":11.679,"on":false,"power_w":0,"temp_c":53.3}` || st["sseq"] != float64(1) {
		t.Fatalf("state %v", st)
	}
	// NotifyStatus within the second: merged, held, then sent on Tick (latest wins).
	r.now = r.now.Add(200 * time.Millisecond)
	if o := r.send("notify_status_switch0_on"); len(o.Frames) != 0 {
		t.Fatalf("state inside the coalescing window: %s", o.Frames)
	}
	r.now = r.now.Add(300 * time.Millisecond)
	r.send("notify_status_switch0_power")
	if next := r.s.NextTick(); !next.Equal(r.now.Add(500 * time.Millisecond)) {
		t.Fatalf("next tick %v", next)
	}
	o = r.advance(500 * time.Millisecond)
	st = onlyFrame(t, o, "state")
	if js(st["state"]) != `{"energy_wh":11.679,"on":true,"power_w":8.9,"temp_c":53.3}` || st["sseq"] != float64(2) {
		t.Fatalf("coalesced state %v", st)
	}
	// The same state again sends nothing.
	r.now = r.now.Add(2 * time.Second)
	if o := r.send("notify_status_switch0_power"); len(o.Frames) != 0 {
		t.Fatalf("unchanged state sent: %s", o.Frames)
	}
	// The will (online false) ends the session.
	if o := r.send("offline_will"); o.End != "disconnect" {
		t.Fatalf("offline: %+v", o)
	}
	// A sys event on the same topic is taken by no rule of switch0 but by its event rule's topic (filtered empty).
	if st := r.s.Stats(); st.Unmatched != 0 || st.FieldsDropped != 0 || st.StatesInvalid != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestShellyInputEvents(t *testing.T) {
	r := newRig(t, "shelly_gen2_input", nil, "shelly_gen2.json")
	r.welcome("")
	o := r.send("notify_event_input0_single_push")
	ev := onlyFrame(t, o, "event")
	if ev["id"] != "3.5.1" || ev["resource"] != "input0" || ev["event"] != "input" || js(ev["payload"]) != `{"event":"single_push"}` ||
		ev["ts"] != float64(1631266595440) {
		t.Fatalf("event %v", ev)
	}
	// The same publish again inside 2 s is a duplicate; after the window it counts again.
	r.now = r.now.Add(time.Second)
	if o := r.send("notify_event_input0_single_push"); len(o.Frames) != 0 {
		t.Fatalf("duplicate sent: %s", o.Frames)
	}
	r.advance(1500 * time.Millisecond)
	if ev := onlyFrame(t, r.send("notify_event_input0_single_push"), "event"); ev["id"] != "3.5.2" {
		t.Fatalf("after the window: %v", ev)
	}
	// each: only input:0's item of a two-event notification.
	ev = onlyFrame(t, r.send("notify_event_two_inputs"), "event")
	if js(ev["payload"]) != `{"event":"double_push"}` || ev["ts"] != float64(1654512070020) {
		t.Fatalf("each %v", ev)
	}
	// A sys event matches the topic and method but no item: nothing sent.
	if o := r.send("notify_event_sys"); len(o.Frames) != 0 {
		t.Fatalf("sys event: %s", o.Frames)
	}
	r.advance(2 * time.Second)
	st := onlyFrame(t, r.send("status_input0"), "state")
	if js(st["state"]) != `{"pressed":true}` {
		t.Fatalf("input state %v", st)
	}
	if s := r.s.Stats(); s.EventsDuplicate != 1 {
		t.Fatalf("stats %+v", s)
	}
}

func TestShellyCommandReply(t *testing.T) {
	r := newRig(t, "shelly_gen2_switch", nil, "shelly_gen2.json")
	r.welcome("")
	o := r.command("cmd_a", 2, "switch0", "set", `{"on":true}`, `,"order":"latest"`)
	if len(o.Frames) != 0 || len(o.Unconfirmed) != 0 || len(o.Publishes) != 1 {
		t.Fatalf("command: %+v", o)
	}
	p := o.Publishes[0]
	if p.Topic != "edge/ext/ep_test/rpc" || string(p.Payload) != `{"id":2,"method":"Switch.Set","params":{"id":0,"on":true},"src":"edge/ext/ep_test/ar"}` {
		t.Fatalf("publish %s %s", p.Topic, p.Payload)
	}
	// The documented reply (id 2) completes it with the RPC result.
	ack := onlyFrame(t, r.send("rpc_reply_switch_set"), "ack")
	if ack["id"] != "cmd_a" || ack["status"] != "done" || js(ack["result"]) != `{"was_on":false}` || ack["replayed"] != false {
		t.Fatalf("ack %v", ack)
	}
	// An error reply fails the command with the device's message.
	r.command("cmd_b", 1, "switch0", "toggle", `{}`, "")
	ack = onlyFrame(t, r.send("rpc_reply_error"), "ack")
	if ack["id"] != "cmd_b" || ack["status"] != "failed" || ack["error"] != "Bad id=12" {
		t.Fatalf("error ack %v", ack)
	}
	// A reply for no waiting command is ignored; a command with no reply ends unknown no_ack after timeout_s.
	r.command("cmd_c", 9, "switch0", "set", `{"on":false}`, `,"order":"latest"`)
	if o := r.send("rpc_reply_switch_set"); len(o.Frames) != 0 {
		t.Fatalf("reply for another id: %s", o.Frames)
	}
	if o := r.advance(9 * time.Second); len(o.Unconfirmed) != 0 {
		t.Fatalf("early timeout: %+v", o)
	}
	o = r.advance(time.Second)
	if len(o.Unconfirmed) != 1 || o.Unconfirmed[0] != (Unconfirmed{ID: "cmd_c", Seq: 9, Reason: ReasonNoAck}) {
		t.Fatalf("timeout: %+v", o)
	}
	// Latest-wins: a lower seq of the same command is refused superseded (not executed), nothing is published.
	o = r.command("cmd_old", 8, "switch0", "set", `{"on":true}`, `,"order":"latest"`)
	if e := onlyFrame(t, o, "error"); e["code"] != "superseded" || e["id"] != "cmd_old" || len(o.Publishes) != 0 {
		t.Fatalf("superseded: %v %+v", e, o.Publishes)
	}
}

func TestCommandRefusals(t *testing.T) {
	r := newRig(t, "shelly_gen2_switch", nil, "")
	// Before welcome every command is for another session.
	if e := onlyFrame(t, r.command("c0", 1, "switch0", "set", `{"on":true}`, ""), "error"); e["code"] != "stale_session" {
		t.Fatalf("before welcome: %v", e)
	}
	r.welcome("")
	o := r.s.FromCore([]byte(`{"v":2,"type":"command","id":"c1","seq":2,"epoch":4,"resource":"switch0","command":"set","args":{"on":true},"ttl_ms":5000}`), r.now)
	if e := onlyFrame(t, o, "error"); e["code"] != "stale_session" || e["id"] != "c1" || len(o.Publishes) != 0 {
		t.Fatalf("old epoch: %v", e)
	}
	if a := onlyFrame(t, r.command("c2", 3, "switch0", "reboot", `{}`, ""), "ack"); a["status"] != "failed" || !strings.HasPrefix(a["error"].(string), "unknown_command") {
		t.Fatalf("unknown command: %v", a)
	}
	if a := onlyFrame(t, r.command("c3", 4, "switch0", "set", `{}`, ""), "ack"); a["status"] != "failed" || !strings.HasPrefix(a["error"].(string), "invalid_args") {
		t.Fatalf("missing arg: %v", a)
	}
	if s := r.s.Stats(); s.CommandsRefused != 4 {
		t.Fatalf("stats %+v", s)
	}
}

func TestTasmotaSwitch(t *testing.T) {
	r := newRig(t, "tasmota_switch", nil, "tasmota.json")
	r.send("lwt_online")
	o := r.welcome("")
	if len(o.Publishes) != 1 || o.Publishes[0].Topic != "edge/ext/ep_test/cmnd/STATE" || len(o.Publishes[0].Payload) != 0 || len(o.Frames) != 0 {
		t.Fatalf("on_connect: %+v %s", o.Publishes, o.Frames)
	}
	st := onlyFrame(t, r.send("tele_state_off"), "state")
	if st["resource"] != "relay1" || js(st["state"]) != `{"on":false}` {
		t.Fatalf("tele/STATE %v", st)
	}
	// set on: cmnd/POWER ON, confirmed by state. stat/RESULT then stat/POWER arrive (inside the state window).
	r.now = r.now.Add(100 * time.Millisecond)
	o = r.command("t1", 11, "relay1", "set", `{"on":true}`, `,"order":"latest"`)
	if len(o.Publishes) != 1 || o.Publishes[0].Topic != "edge/ext/ep_test/cmnd/POWER" || string(o.Publishes[0].Payload) != "ON" {
		t.Fatalf("publish %+v", o.Publishes)
	}
	o = r.send("stat_result_power_on")
	ack := onlyFrame(t, o, "ack")
	if ack["id"] != "t1" || ack["status"] != "done" || js(ack["result"]) != `{"state":{"on":true}}` {
		t.Fatalf("ack %v", ack)
	}
	r.send("stat_power_on")
	if st := onlyFrame(t, r.advance(time.Second), "state"); js(st["state"]) != `{"on":true}` {
		t.Fatalf("state after set %v", st)
	}
	// No state answer within timeout_s: unknown (no_ack).
	o = r.command("t2", 12, "relay1", "set", `{"on":false}`, `,"order":"latest"`)
	if string(o.Publishes[0].Payload) != "OFF" {
		t.Fatalf("off payload %s", o.Publishes[0].Payload)
	}
	r.send("stat_result_other") // another command's RESULT: no POWER, no state change
	o = r.advance(10 * time.Second)
	if len(o.Unconfirmed) != 1 || o.Unconfirmed[0].ID != "t2" || o.Unconfirmed[0].Reason != ReasonNoAck {
		t.Fatalf("no answer: %+v", o)
	}
	// stat/POWER as text (OFF) still sets state; LWT Offline ends the session.
	if st := onlyFrame(t, r.send("stat_power_off"), "state"); js(st["state"]) != `{"on":false}` {
		t.Fatalf("text state %v", st)
	}
	if o := r.send("lwt_offline"); o.End != "disconnect" {
		t.Fatalf("LWT offline: %+v", o)
	}
	if s := r.s.Stats(); s.Unmatched != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestTasmotaSecondRelay(t *testing.T) {
	r := newRig(t, "tasmota_switch", map[string]any{"relay": 2, "relays": 2}, "tasmota.json")
	r.welcome("")
	if o := r.send("stat_result_power_on"); len(o.Frames) != 0 {
		t.Fatalf("POWER (relay 1) moved relay 2: %s", o.Frames)
	}
	if st := onlyFrame(t, r.send("stat_result_power2_on"), "state"); st["resource"] != "relay2" || js(st["state"]) != `{"on":true}` {
		t.Fatalf("POWER2 %v", st)
	}
}

func TestTasmotaSensor(t *testing.T) {
	r := newRig(t, "tasmota_sensor", map[string]any{"reading_event": true}, "tasmota.json")
	r.welcome("")
	byType := map[string]frame{}
	for _, f := range frames(t, r.send("tele_sensor_ds18b20")) {
		byType[f["type"].(string)] = f
	}
	st, ev := byType["state"], byType["event"]
	if len(byType) != 2 || js(st["state"]) != `{"temp_c":21.5}` || js(ev["payload"]) != `{"temp_c":21.5}` || ev["event"] != "reading" || ev["ts"] != nil {
		t.Fatalf("sensor %v", byType)
	}
	// A reading that cannot be coerced is dropped and counted, once by the state rule and once by the event.
	r.advance(2 * time.Second)
	r.send("tele_sensor_bad_value")
	if s := r.s.Stats(); s.FieldsDropped != 2 {
		t.Fatalf("stats %+v", s)
	}
	// Another sensor's report changes nothing.
	r2 := newRig(t, "tasmota_sensor", map[string]any{"sensor": "AM2301", "fields": []any{
		map[string]any{"name": "temp_c", "key": "Temperature"}, map[string]any{"name": "humidity", "key": "Humidity"}}}, "tasmota.json")
	r2.welcome("")
	if o := r2.send("tele_sensor_ds18b20"); len(o.Frames) != 0 {
		t.Fatalf("DS18B20 report on an AM2301 mapping: %s", o.Frames)
	}
	if st := onlyFrame(t, r2.send("tele_sensor_am2301"), "state"); js(st["state"]) != `{"humidity":58.2,"temp_c":24.6}` {
		t.Fatalf("AM2301 %v", st)
	}
}

func TestGenericSwitchAndSensor(t *testing.T) {
	r := newRig(t, "generic_switch", map[string]any{"state_topic": "relay/0", "command_topic": "relay/0/command", "on_payload": "1",
		"off_payload": "0", "state_path": "$.state"}, "")
	r.welcome("")
	o := r.s.FromDevice("edge/ext/ep_test/relay/0", []byte(`{"state":1}`), r.now)
	if st := onlyFrame(t, o, "state"); js(st["state"]) != `{"on":true}` {
		t.Fatalf("state %v", st)
	}
	o = r.command("g1", 1, "switch", "set", `{"on":false}`, "")
	if o.Publishes[0].Topic != "edge/ext/ep_test/relay/0/command" || string(o.Publishes[0].Payload) != "0" {
		t.Fatalf("publish %+v", o.Publishes)
	}
	r.now = r.now.Add(time.Second)
	fs := frames(t, r.s.FromDevice("edge/ext/ep_test/relay/0", []byte(`{"state":0}`), r.now))
	if len(fs) != 2 || fs[0]["type"] != "ack" || fs[0]["status"] != "done" || fs[1]["type"] != "state" {
		t.Fatalf("ack and state %v", fs)
	}

	s := newRig(t, "generic_sensor", map[string]any{"topic": "sensors/+/data", "fields": []any{
		map[string]any{"name": "temp_c", "path": "$.temperature"}, map[string]any{"name": "door", "path": "$.contact", "type": "boolean"}}}, "")
	s.welcome("")
	o = s.s.FromDevice("edge/ext/ep_test/sensors/kitchen/data", []byte(`{"temperature":"19.25","contact":"off"}`), s.now)
	if st := onlyFrame(t, o, "state"); js(st["state"]) != `{"door":false,"temp_c":19.25}` {
		t.Fatalf("sensor state %v", st)
	}
	if o := s.s.FromDevice("edge/ext/ep_test/other", []byte(`{}`), s.now); len(o.Frames) != 0 || s.s.Stats().Unmatched != 1 {
		t.Fatalf("unmatched: %+v", o)
	}
}

func TestConfirmNoneAndDesired(t *testing.T) {
	raw := `{"v":1,"resources":{"lamp":{
	  "state_schema":{"type":"object","properties":{"on":{"type":"boolean"},"level":{"type":"integer"}}},
	  "state":[{"topic":"{base}/state","set":{"on":{"path":"$.on","type":"boolean"},"level":{"path":"$.level","type":"integer"}}}],
	  "desired":{"publish":{"topic":"{base}/set","json":{"on":"{args.on}","brightness":"{args.level|int}"}}},
	  "commands":{"blink":{"class":"read_only","input_schema":{"type":"object","properties":{"times":{"type":"integer"}}},
	    "publish":{"topic":"{base}/blink","text":"{args.times}","qos":0},"confirm_by":"none"}}}}}`
	m, err := Compile([]byte(raw), testEP)
	if err != nil {
		t.Fatal(err)
	}
	s := NewSession(m)
	now := time.Now()
	s.FromCore([]byte(`{"v":2,"type":"welcome","epoch":1,"generation":1}`), now)
	o := s.FromCore([]byte(`{"v":2,"type":"command","id":"b1","seq":1,"epoch":1,"resource":"lamp","command":"blink","args":{"times":3}}`), now)
	if len(o.Publishes) != 1 || string(o.Publishes[0].Payload) != "3" || o.Publishes[0].QoS != 0 ||
		len(o.Unconfirmed) != 1 || o.Unconfirmed[0].Reason != ReasonNotConfirmable {
		t.Fatalf("confirm none: %+v", o)
	}
	o = s.FromCore([]byte(`{"v":2,"type":"desired","resource":"lamp","state":{"on":true,"level":40}}`), now)
	if len(o.Publishes) != 1 || o.Publishes[0].Topic != "edge/ext/ep_test/set" || string(o.Publishes[0].Payload) != `{"brightness":40,"on":true}` {
		t.Fatalf("desired: %+v", o.Publishes)
	}
	// A resource without a desired mapping ignores desired.
	r := newRig(t, "shelly_gen2_switch", nil, "")
	r.welcome("")
	if o := r.s.FromCore([]byte(`{"v":2,"type":"desired","resource":"switch0","state":{"on":true}}`), r.now); len(o.Publishes) != 0 {
		t.Fatalf("unmapped desired published: %+v", o)
	}
}

func TestCoreFramesRecheckCloseAndIgnored(t *testing.T) {
	r := newRig(t, "shelly_gen2_switch", nil, "")
	o := r.welcome(`,"recheck":[{"id":"x1","seq":4,"generation":3,"boot":5,"tracking":"volatile"}],"recheck_more":true`)
	var outcome frame
	for _, f := range frames(t, o) {
		if f["type"] == "outcome" {
			outcome = f
		}
	}
	if outcome == nil || outcome["id"] != "x1" || outcome["seq"] != float64(4) || outcome["status"] != "forgotten" ||
		outcome["interrupted"] != false || outcome["resolved"] != false {
		t.Fatalf("welcome recheck: %s", o.Frames)
	}
	o = r.s.FromCore([]byte(`{"v":2,"type":"recheck","items":[{"id":"x2","seq":5},{"id":"x3","seq":6}],"more":false}`), r.now)
	if fs := frames(t, o); len(fs) != 2 || fs[1]["id"] != "x3" || fs[1]["status"] != "forgotten" {
		t.Fatalf("recheck: %s", o.Frames)
	}
	// A second welcome of the same session does not run on_connect again.
	if o := r.welcome(""); len(o.Publishes) != 0 {
		t.Fatalf("re-welcome: %+v", o.Publishes)
	}
	if o := r.s.FromCore([]byte(`{"v":2,"type":"ping","id":"p"}`), r.now); onlyFrame(t, o, "pong")["id"] != "p" {
		t.Fatal("ping")
	}
	for _, f := range []string{`{"v":2,"type":"event_ack","ids":["3.5.1"]}`, `{"v":2,"type":"journal_ack","seqs":[1]}`,
		`{"v":2,"type":"rekey","key":"x"}`, `not json`} {
		if o := r.s.FromCore([]byte(f), r.now); len(o.Frames)+len(o.Publishes) != 0 || o.Close {
			t.Fatalf("%s: %+v", f, o)
		}
	}
	if s := r.s.Stats(); s.FramesIgnored != 4 {
		t.Fatalf("stats %+v", s)
	}
	if o := r.s.FromCore([]byte(`{"v":2,"type":"close","reason":"reconfigured"}`), r.now); !o.Close {
		t.Fatal("close")
	}
	// A new session epoch restarts record ids and runs on_connect again.
	r.s.FromCore([]byte(`{"v":2,"type":"welcome","epoch":6,"generation":3}`), r.now)
	r.samples = loadSamples(t, "shelly_gen2.json")
	r.samples["ev"] = sample{Topic: "events/rpc", Payload: json.RawMessage(`{"method":"NotifyEvent","params":{"events":[{"component":"input:0","event":"btn_down"}]}}`)}
	if ev := onlyFrame(t, r.send("ev"), "event"); ev["id"] != "3.6.1" || ev["ts"] != nil {
		t.Fatalf("new epoch id %v", ev)
	}
}

func TestEarlyEventsAndInvalid(t *testing.T) {
	r := newRig(t, "shelly_gen2_input", nil, "shelly_gen2.json")
	r.send("notify_event_input0_single_push")
	o := r.welcome("")
	if ev := onlyFrame(t, o, "event"); ev["id"] != "3.5.1" {
		t.Fatalf("early event %v", ev)
	}
	// An event outside payload_schema's enum is dropped and counted.
	r.samples["odd"] = sample{Topic: "events/rpc", Payload: json.RawMessage(`{"method":"NotifyEvent","params":{"events":[{"component":"input:0","event":"wiggle"}]}}`)}
	if o := r.send("odd"); len(o.Frames) != 0 || r.s.Stats().EventsInvalid != 1 {
		t.Fatalf("invalid event: %s", o.Frames)
	}
	// More early events than kept are counted.
	r2 := newRig(t, "shelly_gen2_input", map[string]any{}, "")
	for i := 0; i < maxEarlyEvents+3; i++ {
		r2.s.FromDevice("edge/ext/ep_test/events/rpc", []byte(fmt.Sprintf(`{"method":"NotifyEvent","params":{"events":[{"component":"input:0","event":"btn_up","ts":%d}]}}`, 1700000000+i)), r2.now)
	}
	if s := r2.s.Stats(); s.EventsEarlyDropped != 3 {
		t.Fatalf("stats %+v", s)
	}
}

// TestSessionConcurrent runs the session's entry points at once (run with -race).
func TestSessionConcurrent(t *testing.T) {
	r := newRig(t, "shelly_gen2_switch", nil, "shelly_gen2.json")
	r.welcome("")
	var wg sync.WaitGroup
	start := r.now
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				now := start.Add(time.Duration(i) * 10 * time.Millisecond)
				switch (g + i) % 4 {
				case 0:
					r.s.FromDevice("edge/ext/ep_test/events/rpc", r.samples["notify_status_switch0_on"].bytes(), now)
				case 1:
					r.s.FromCore([]byte(fmt.Sprintf(`{"v":2,"type":"command","id":"c%d_%d","seq":%d,"epoch":5,"resource":"switch0","command":"toggle","args":{}}`, g, i, i)), now)
				case 2:
					r.s.Tick(now)
					r.s.NextTick()
				default:
					r.s.FromDevice("edge/ext/ep_test/ar/rpc", []byte(fmt.Sprintf(`{"id":%d,"result":{"was_on":true}}`, i)), now)
					_ = r.s.Stats()
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestShellyVariants(t *testing.T) {
	// A Plus 1 (no metering) status replaces the state with what it has.
	r := newRig(t, "shelly_gen2_switch", nil, "shelly_gen2.json")
	r.welcome("")
	if st := onlyFrame(t, r.send("status_switch0_plus1"), "state"); js(st["state"]) != `{"on":false,"temp_c":46.5}` {
		t.Fatalf("plus 1 %v", st)
	}
	// Channel 3 takes switch:3 notifications only.
	r3 := newRig(t, "shelly_gen2_switch", map[string]any{"channel": 3}, "shelly_gen2.json")
	r3.welcome("")
	if o := r3.send("notify_status_switch0_on"); len(o.Frames) != 0 {
		t.Fatalf("switch:0 moved switch3: %s", o.Frames)
	}
	if st := onlyFrame(t, r3.send("notify_status_switch3_energy"), "state"); st["resource"] != "switch3" || js(st["state"]) != `{"energy_wh":0.037}` {
		t.Fatalf("switch3 %v", st)
	}
	if o := r3.command("x", 1, "switch3", "set", `{"on":true}`, ""); string(o.Publishes[0].Payload) != `{"id":1,"method":"Switch.Set","params":{"id":3,"on":true},"src":"edge/ext/ep_test/ar"}` {
		t.Fatalf("channel 3 publish %s", o.Publishes[0].Payload)
	}
}

func TestTasmotaSensorVariants(t *testing.T) {
	r := newRig(t, "tasmota_sensor", map[string]any{"sensor": "DS18B20-3"}, "tasmota.json")
	r.welcome("")
	if st := onlyFrame(t, r.send("tele_sensor_ds18b20_multi"), "state"); js(st["state"]) != `{"temp_c":22.5}` {
		t.Fatalf("DS18B20-3 %v", st)
	}
	b := newRig(t, "tasmota_sensor", map[string]any{"sensor": "BME280", "fields": []any{
		map[string]any{"name": "temp_c", "key": "Temperature"}, map[string]any{"name": "pressure_hpa", "key": "Pressure"}}}, "tasmota.json")
	b.welcome("")
	if st := onlyFrame(t, b.send("tele_sensor_bme280"), "state"); js(st["state"]) != `{"pressure_hpa":988.6,"temp_c":21.7}` {
		t.Fatalf("BME280 %v", st)
	}
}
