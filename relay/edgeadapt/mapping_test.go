package edgeadapt

import (
	"encoding/json"
	"strings"
	"testing"
)

// specExample is the mapping of spec 14.3, as written there.
const specExample = `{
  "v": 1,
  "template": "shelly_gen2_switch", "template_version": 1,
  "vars": {"channel": 0},
  "online": {"topic": "{base}/online", "online": "true", "offline": "false"},
  "on_connect": [{"topic": "{base}/command", "text": "status_update"}],
  "resources": {
    "switch0": {
      "name": "Switch {channel}",
      "state_schema": {"type": "object", "properties": {"on": {"type": "boolean"}, "power_w": {"type": "number"}}},
      "state": [
        {"topic": "{base}/status/switch:{channel}", "set": {"on": {"path": "$.output", "type": "boolean"}, "power_w": {"path": "$.apower", "type": "number"}}},
        {"topic": "{base}/events/rpc", "match": {"$.method": "NotifyStatus"}, "root": "$.params['switch:{channel}']",
         "set": {"on": {"path": "$.output", "type": "boolean"}, "power_w": {"path": "$.apower", "type": "number"}}, "merge": true}
      ],
      "events": {
        "input": {"topic": "{base}/events/rpc", "match": {"$.method": "NotifyEvent"},
                  "each": "$.params.events[?(@.component=='input:{channel}')]",
                  "payload": {"event": {"path": "$.event", "type": "string"}}, "ts": {"path": "$.ts", "unit": "s"},
                  "payload_schema": {"type": "object", "properties": {"event": {"enum": ["single_push", "double_push", "triple_push", "long_push", "btn_down", "btn_up"]}}},
                  "dedupe_window_s": 2}
      },
      "commands": {
        "set": {"class": "undoable", "delivery": "desired_state",
                "input_schema": {"type": "object", "properties": {"on": {"type": "boolean"}}, "required": ["on"], "additionalProperties": false},
                "publish": {"topic": "{base}/rpc", "json": {"id": "{seq}", "src": "{base}/ar", "method": "Switch.Set", "params": {"id": "{channel}", "on": "{args.on}"}}},
                "confirm_by": {"reply": {"topic": "{base}/ar/rpc", "match": {"$.id": "{seq}"}, "ok": "$.result", "error": "$.error.message"}},
                "timeout_s": 10}
      }
    }
  }
}`

func TestSpecExampleCompiles(t *testing.T) {
	m, err := Compile([]byte(specExample), "ep_1")
	if err != nil {
		t.Fatal(err)
	}
	if m.Base != "edge/ext/ep_1" || m.Lib() != "adapter/shelly_gen2_switch@1" || len(m.Hash) != 16 {
		t.Fatalf("mapping %+v", m)
	}
	var caps struct {
		Resources []struct {
			Key          string                     `json:"key"`
			ResourceType string                     `json:"resource_type"`
			Name         string                     `json:"name"`
			Commands     map[string]json.RawMessage `json:"commands"`
			Events       map[string]json.RawMessage `json:"events"`
			StateSchema  json.RawMessage            `json:"state_schema"`
		} `json:"resources"`
	}
	if err := json.Unmarshal(m.Capabilities(), &caps); err != nil {
		t.Fatal(err)
	}
	if len(caps.Resources) != 1 || caps.Resources[0].Key != "switch0" || caps.Resources[0].Name != "Switch 0" ||
		caps.Resources[0].ResourceType != "device" || len(caps.Resources[0].StateSchema) == 0 {
		t.Fatalf("capabilities %s", m.Capabilities())
	}
	if got := string(caps.Resources[0].Commands["set"]); !strings.Contains(got, `"delivery":"desired_state"`) || strings.Contains(got, "confirm_by") ||
		strings.Contains(got, "publish") {
		t.Fatalf("command doc %s", got)
	}
	var hello struct {
		V      int    `json:"v"`
		Type   string `json:"type"`
		FW     string `json:"fw"`
		Device struct {
			Lib      string   `json:"lib"`
			Features []string `json:"features"`
			Adapter  struct {
				Template string `json:"template"`
				Version  int    `json:"version"`
				Hash     string `json:"hash"`
			} `json:"adapter"`
			Boot    *int64          `json:"boot"`
			Journal json.RawMessage `json:"journal"`
			Storage json.RawMessage `json:"storage"`
		} `json:"device"`
		Capabilities json.RawMessage `json:"capabilities"`
	}
	if err := json.Unmarshal(m.Hello(), &hello); err != nil {
		t.Fatal(err)
	}
	if hello.V != 2 || hello.Type != "hello" || hello.Device.Lib != "adapter/shelly_gen2_switch@1" || hello.Device.Features == nil ||
		hello.Device.Adapter.Hash != m.Hash || hello.Device.Adapter.Version != 1 || hello.Device.Boot != nil || hello.Device.Journal != nil ||
		hello.Device.Storage != nil || string(hello.Capabilities) != string(m.Capabilities()) {
		t.Fatalf("hello %s", m.Hello())
	}
	// The hash is content-based: the same mapping on another endpoint has the same hash, a change changes it.
	m2, _ := Compile([]byte(specExample), "ep_2")
	m3, _ := Compile([]byte(strings.Replace(specExample, `"timeout_s": 10`, `"timeout_s": 11`, 1)), "ep_1")
	if m2.Hash != m.Hash || m3.Hash == m.Hash {
		t.Fatal("hash is not content-based")
	}
}

// mutate applies f to the decoded spec example and returns the mapping JSON.
func mutate(t *testing.T, f func(m map[string]any)) []byte {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(specExample), &m); err != nil {
		t.Fatal(err)
	}
	f(m)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func res0(m map[string]any) map[string]any {
	return m["resources"].(map[string]any)["switch0"].(map[string]any)
}

func cmdSet(m map[string]any) map[string]any {
	return res0(m)["commands"].(map[string]any)["set"].(map[string]any)
}

type validationCase struct {
	name string
	f    func(m map[string]any)
	path string // a reported error's path contains this
	msg  string // and its message contains this
}

func validationCases() []validationCase {
	return []validationCase{
		{"unknown field", func(m map[string]any) { m["bogus"] = 1 }, "", "unknown field"},
		{"version", func(m map[string]any) { m["v"] = 2 }, "v", "must be 1"},
		{"unknown var placeholder", func(m map[string]any) { res0(m)["name"] = "Switch {nope}" }, "name", "no such placeholder"},
		{"topic outside base", func(m map[string]any) {
			res0(m)["state"].([]any)[0].(map[string]any)["topic"] = "shellies/x/status"
		}, "state[0].topic", "{base}/"},
		{"wildcard in publish topic", func(m map[string]any) { cmdSet(m)["publish"].(map[string]any)["topic"] = "{base}/+/rpc" }, "publish.topic", "no + or #"},
		{"# not last", func(m map[string]any) { res0(m)["state"].([]any)[0].(map[string]any)["topic"] = "{base}/#/x" }, "topic", "# only at the end"},
		{"partial wildcard", func(m map[string]any) { res0(m)["state"].([]any)[0].(map[string]any)["topic"] = "{base}/a+" }, "topic", "whole topic level"},
		{"command placeholder in topic", func(m map[string]any) { cmdSet(m)["publish"].(map[string]any)["topic"] = "{base}/{seq}" }, "publish.topic", "cannot be used in a topic"},
		{"bad jsonpath", func(m map[string]any) { res0(m)["state"].([]any)[1].(map[string]any)["root"] = "$..params" }, "root", "recursive descent"},
		{"set field not in schema", func(m map[string]any) {
			res0(m)["state"].([]any)[0].(map[string]any)["set"].(map[string]any)["volts"] = map[string]any{"path": "$.voltage"}
		}, "set.volts", "not a property of state_schema"},
		{"schema without properties", func(m map[string]any) { res0(m)["state_schema"] = map[string]any{"type": "object"} }, "state_schema", "must declare properties"},
		{"schema remote ref", func(m map[string]any) {
			res0(m)["events"].(map[string]any)["input"].(map[string]any)["payload_schema"] = map[string]any{"$ref": "https://example.com/s.json"}
		}, "payload_schema", "must start with #"},
		{"schema draft", func(m map[string]any) {
			cmdSet(m)["input_schema"] = map[string]any{"$schema": "http://json-schema.org/draft-07/schema#", "type": "object", "properties": map[string]any{"on": map[string]any{}}}
		}, "input_schema", "2020-12"},
		{"schema does not compile", func(m map[string]any) {
			cmdSet(m)["input_schema"] = map[string]any{"type": 7, "properties": map[string]any{"on": map[string]any{}}}
		}, "input_schema", ""},
		{"delivery confirmed", func(m map[string]any) { cmdSet(m)["delivery"] = "confirmed" }, "delivery", "online_only or desired_state"},
		{"delivery queue", func(m map[string]any) { cmdSet(m)["delivery"] = "queue_until_expiry" }, "delivery", "online_only or desired_state"},
		{"journal tracking", func(m map[string]any) { cmdSet(m)["tracking"] = "journal" }, "tracking", "journal"},
		{"queue on online_only", func(m map[string]any) { cmdSet(m)["delivery"] = "online_only"; cmdSet(m)["max_queue_s"] = 60 }, "max_queue_s", "online_only"},
		{"class missing", func(m map[string]any) { delete(cmdSet(m), "class") }, "class", "read_only, undoable or final"},
		{"arg not declared", func(m map[string]any) {
			cmdSet(m)["publish"].(map[string]any)["json"].(map[string]any)["params"].(map[string]any)["x"] = "{args.level}"
		}, "publish.json", "not a declared argument"},
		{"no input_schema means no args", func(m map[string]any) { delete(cmdSet(m), "input_schema") }, "publish.json", "not a declared argument"},
		{"command placeholder outside a command", func(m map[string]any) {
			m["on_connect"] = []any{map[string]any{"topic": "{base}/command", "text": "{seq}"}}
		}, "on_connect[0]", "only allowed in a command"},
		{"json and text", func(m map[string]any) { cmdSet(m)["publish"].(map[string]any)["text"] = "x" }, "publish", "exactly one of json and text"},
		{"qos 2", func(m map[string]any) { cmdSet(m)["publish"].(map[string]any)["qos"] = 2 }, "qos", "0 or 1"},
		{"confirm state field", func(m map[string]any) {
			cmdSet(m)["confirm_by"] = map[string]any{"state": map[string]any{"field": "nope", "equals": "{args.on}"}}
		}, "confirm_by.state.field", "not a property"},
		{"confirm two kinds", func(m map[string]any) {
			cmdSet(m)["confirm_by"] = map[string]any{"none": true, "state": map[string]any{}}
		}, "confirm_by", "exactly one"},
		{"reply without match", func(m map[string]any) {
			cmdSet(m)["confirm_by"].(map[string]any)["reply"].(map[string]any)["match"] = map[string]any{}
		}, "reply.match", "needs a match"},
		{"timeout", func(m map[string]any) { cmdSet(m)["timeout_s"] = 0 }, "timeout_s", "from 1"},
		{"bad type", func(m map[string]any) {
			res0(m)["state"].([]any)[0].(map[string]any)["set"].(map[string]any)["on"].(map[string]any)["type"] = "bool"
		}, "set.on.type", "boolean, number"},
		{"enum without map", func(m map[string]any) {
			res0(m)["state"].([]any)[0].(map[string]any)["set"].(map[string]any)["on"].(map[string]any)["type"] = "enum"
		}, "map", "needs a map"},
		{"ts unit", func(m map[string]any) {
			res0(m)["events"].(map[string]any)["input"].(map[string]any)["ts"] = map[string]any{"path": "$.ts", "unit": "h"}
		}, "ts.unit", "s or ms"},
		{"dedupe window", func(m map[string]any) {
			res0(m)["events"].(map[string]any)["input"].(map[string]any)["dedupe_window_s"] = 61
		}, "dedupe_window_s", "from 0"},
		{"resource key", func(m map[string]any) {
			r := m["resources"].(map[string]any)
			r["Switch-0"] = r["switch0"]
			delete(r, "switch0")
		}, "resources.Switch-0", "must match"},
		{"event name", func(m map[string]any) {
			ev := res0(m)["events"].(map[string]any)
			ev["Input"] = ev["input"]
			delete(ev, "input")
		}, "events.Input", "must match"},
		{"online payloads", func(m map[string]any) { m["online"].(map[string]any)["offline"] = "true" }, "online", "two different"},
		{"reserved var", func(m map[string]any) { m["vars"].(map[string]any)["seq"] = 1 }, "vars.seq", "reserved"},
		{"empty resource", func(m map[string]any) {
			m["resources"].(map[string]any)["empty"] = map[string]any{"name": "x"}
		}, "resources.empty", "at least one"},
		{"no resources", func(m map[string]any) { m["resources"] = map[string]any{} }, "resources", "at least one resource"},
		{"desired without schema args", func(m map[string]any) {
			res0(m)["desired"] = map[string]any{"publish": map[string]any{"topic": "{base}/rpc", "json": map[string]any{"x": "{args.nope}"}}}
		}, "desired.publish", "not a declared argument"},
	}
}

func TestValidationRules(t *testing.T) {
	for _, c := range validationCases() {
		t.Run(c.name, func(t *testing.T) {
			errs := Validate(mutate(t, c.f))
			if len(errs) == 0 {
				t.Fatal("accepted")
			}
			for _, e := range errs {
				if strings.Contains(e.Path, c.path) && strings.Contains(e.Message, c.msg) {
					return
				}
			}
			t.Fatalf("no error at %q with %q in %+v", c.path, c.msg, errs)
		})
	}
}

func TestValidationLimits(t *testing.T) {
	big := []byte(`{"v":1,"resources":{},"pad":"` + strings.Repeat("x", MaxMappingBytes) + `"}`)
	if errs := Validate(big); len(errs) == 0 || !strings.Contains(errs[0].Message, "at most") {
		t.Fatalf("oversized mapping: %+v", errs)
	}
	many := map[string]any{}
	for i := 0; i < MaxResources+1; i++ {
		many["r"+string(rune('a'+i%26))+strings.Repeat("x", i/26)] = map[string]any{
			"state_schema": map[string]any{"type": "object", "properties": map[string]any{"v": map[string]any{}}},
			"state":        []any{map[string]any{"topic": "{base}/t", "set": map[string]any{"v": map[string]any{"path": "$text"}}}},
		}
	}
	b, _ := json.Marshal(map[string]any{"v": 1, "resources": many})
	if errs := Validate(b); len(errs) == 0 || !strings.Contains(errs[0].Message, "at most 32") {
		t.Fatalf("33 resources: %+v", errs)
	}
	if _, err := Compile([]byte(specExample), "ep/1"); err == nil {
		t.Fatal("an endpoint id with / compiled")
	}
	var ve *ValidationError
	_, err := Compile([]byte(`{"v":2,"resources":{}}`), "ep_1")
	if e, ok := err.(*ValidationError); !ok || len(e.Errors) < 2 || !strings.Contains(e.Error(), "more") {
		t.Fatalf("error %v (%T, %v)", err, err, ve)
	}
}
