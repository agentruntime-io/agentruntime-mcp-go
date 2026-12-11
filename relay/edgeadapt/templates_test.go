package edgeadapt

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// -update rewrites testdata/adapter_templates/ from the current templates and validator. Control copies those
// files (like the OTA vectors) and checks that its renderer gives the same mappings and its validator the same
// verdicts.
var update = flag.Bool("update", false, "rewrite testdata/adapter_templates")

var wantTemplates = []string{"generic_sensor", "generic_switch", "shelly_gen2_input", "shelly_gen2_switch", "tasmota_sensor", "tasmota_switch"}

type renderVector struct {
	Template string          `json:"template"`
	Vars     map[string]any  `json:"vars"`
	Mapping  json.RawMessage `json:"mapping,omitempty"`
	Errors   []FieldError    `json:"errors,omitempty"`
}

func renderCases() []renderVector {
	return []renderVector{
		{Template: "shelly_gen2_switch", Vars: map[string]any{}},
		{Template: "shelly_gen2_switch", Vars: map[string]any{"channel": 1}},
		{Template: "shelly_gen2_input", Vars: map[string]any{}},
		{Template: "shelly_gen2_input", Vars: map[string]any{"channel": 3}},
		{Template: "tasmota_switch", Vars: map[string]any{}},
		{Template: "tasmota_switch", Vars: map[string]any{"relay": 2, "relays": 4}},
		{Template: "tasmota_sensor", Vars: map[string]any{}},
		{Template: "tasmota_sensor", Vars: map[string]any{"sensor": "AM2301", "reading_event": true,
			"fields": []any{map[string]any{"name": "temp_c", "key": "Temperature"}, map[string]any{"name": "humidity", "key": "Humidity"}}}},
		{Template: "generic_switch", Vars: map[string]any{}},
		{Template: "generic_switch", Vars: map[string]any{"state_topic": "relay/0", "command_topic": "relay/0/command", "on_payload": "1",
			"off_payload": "0", "state_path": "$.state"}},
		{Template: "generic_sensor", Vars: map[string]any{}},
		{Template: "generic_sensor", Vars: map[string]any{"topic": "sensors/+/data", "fields": []any{
			map[string]any{"name": "temp_c", "path": "$.temperature"}, map[string]any{"name": "door", "path": "$.contact", "type": "boolean"}}}},
		// Refused vars.
		{Template: "shelly_gen2_switch", Vars: map[string]any{"channel": 9}},
		{Template: "shelly_gen2_switch", Vars: map[string]any{"channel": "one"}},
		{Template: "shelly_gen2_switch", Vars: map[string]any{"colour": "red"}},
		{Template: "tasmota_sensor", Vars: map[string]any{"sensor": "DS18B20']"}},
		{Template: "tasmota_sensor", Vars: map[string]any{"fields": []any{map[string]any{"name": "t", "key": "A"}, map[string]any{"name": "t", "key": "B"}}}},
		{Template: "tasmota_sensor", Vars: map[string]any{"fields": []any{}}},
		{Template: "generic_switch", Vars: map[string]any{"command_topic": "cmnd/+"}},
		{Template: "generic_sensor", Vars: map[string]any{"fields": []any{map[string]any{"name": "x", "path": "$..x"}}}},
	}
}

func TestTemplatesListed(t *testing.T) {
	var names []string
	for _, tp := range Templates() {
		names = append(names, tp.Name)
		if tp.Title == "" || tp.For == "" || tp.Settings.Value == "" || !strings.Contains(tp.Settings.Value, "{key}") ||
			!strings.Contains(tp.Settings.Value, "{endpoint_id}") {
			t.Errorf("%s: title, for and settings with {endpoint_id} and {key} are required", tp.Name)
		}
	}
	if strings.Join(names, ",") != strings.Join(wantTemplates, ",") {
		t.Fatalf("templates %v", names)
	}
	if _, err := Render("nope", nil); err == nil {
		t.Fatal("unknown template rendered")
	}
}

func TestTemplatesRender(t *testing.T) {
	var vectors []renderVector
	for _, c := range renderCases() {
		out, err := Render(c.Template, c.Vars)
		v := renderVector{Template: c.Template, Vars: c.Vars}
		if err != nil {
			ve, ok := err.(*ValidationError)
			if !ok {
				t.Fatalf("%s %v: %v", c.Template, c.Vars, err)
			}
			v.Errors = ve.Errors
		} else {
			v.Mapping = out
			// Every rendered mapping compiles for a real endpoint and builds a hello.
			m, err := Compile(out, "ep_0123456789abcdef")
			if err != nil {
				t.Fatalf("%s %v: rendered mapping does not compile: %v", c.Template, c.Vars, err)
			}
			if len(m.Hello()) == 0 || m.Template != c.Template || m.TemplateVersion != 1 {
				t.Fatalf("%s: %+v", c.Template, m)
			}
		}
		vectors = append(vectors, v)
	}
	// Refused var sets are the last eight cases; the others render.
	for i, v := range vectors {
		refused := i >= len(vectors)-8
		if refused != (v.Errors != nil) {
			t.Errorf("case %d (%s %v): errors %v", i, v.Template, v.Vars, v.Errors)
		}
	}
	checkGolden(t, "render_vectors.json", vectors)
}

func TestTemplateRenderDetails(t *testing.T) {
	out, err := Render("tasmota_switch", map[string]any{"relay": 2, "relays": 2})
	if err != nil {
		t.Fatal(err)
	}
	m, _ := Compile(out, "ep_t")
	if m.byKey["relay2"] == nil || m.byKey["relay2"].commands["set"].publish.topic != "edge/ext/ep_t/cmnd/POWER2" {
		t.Fatalf("relay 2 of 2: %s", out)
	}
	out, _ = Render("tasmota_switch", nil)
	m, _ = Compile(out, "ep_t")
	if m.byKey["relay1"].commands["set"].publish.topic != "edge/ext/ep_t/cmnd/POWER" {
		t.Fatalf("one relay: %s", out)
	}
	out, _ = Render("tasmota_sensor", map[string]any{"reading_event": false})
	if bytes.Contains(out, []byte(`"reading"`)) {
		t.Fatalf("reading event without reading_event: %s", out)
	}
	// A later template version never changes a saved device: the rendered mapping carries the vars it was made with.
	var saved struct {
		Template        string         `json:"template"`
		TemplateVersion int            `json:"template_version"`
		Vars            map[string]any `json:"vars"`
	}
	out, _ = Render("shelly_gen2_switch", map[string]any{"channel": 2})
	_ = json.Unmarshal(out, &saved)
	if saved.Template != "shelly_gen2_switch" || saved.TemplateVersion != 1 || saved.Vars["channel"] != float64(2) {
		t.Fatalf("saved %+v", saved)
	}
}

type validateVector struct {
	Name    string          `json:"name"`
	Mapping json.RawMessage `json:"mapping"`
	Path    string          `json:"error_path_contains"`
	Message string          `json:"error_message_contains"`
}

// TestValidateVectors writes the refused mappings of TestValidationRules for control's validator.
func TestValidateVectors(t *testing.T) {
	var vs []validateVector
	for _, c := range validationCases() {
		vs = append(vs, validateVector{Name: c.name, Mapping: mutate(t, c.f), Path: c.path, Message: c.msg})
	}
	vs = append(vs, validateVector{Name: "spec example is valid", Mapping: json.RawMessage(compact(t, specExample))})
	checkGolden(t, "validate_vectors.json", vs)
}

func compact(t *testing.T, s string) []byte {
	var b bytes.Buffer
	if err := json.Compact(&b, []byte(s)); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func checkGolden(t *testing.T, name string, v any) {
	t.Helper()
	got, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	path := filepath.Join("testdata", "adapter_templates", name)
	if *update {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test -run Template -update)", err)
	}
	if !bytes.Equal(bytes.ReplaceAll(want, []byte("\r\n"), []byte("\n")), got) {
		t.Fatalf("%s is out of date: run go test ./relay/edgeadapt -run 'Template|Vectors' -update", path)
	}
}
