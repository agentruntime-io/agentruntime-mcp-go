package edgeadapt

import (
	"encoding/json"
	"strings"
	"testing"
)

func doc(t *testing.T, s string) *message {
	t.Helper()
	return newMessage("t", []byte(s))
}

func TestJSONPathSubset(t *testing.T) {
	m := doc(t, `{"method":"NotifyEvent","params":{"switch:0":{"output":true},"events":[
		{"component":"input:0","id":0,"event":"single_push"},
		{"component":"input:1","id":1,"event":"long_push"},
		{"component":"input:0","id":0,"event":"double_push"}]},"list":[10,20,30],"o":{"b":2,"a":1}}`)
	cases := []struct {
		path string
		want string // JSON of the matches
	}{
		{"$", ``}, // checked below
		{"$.method", `["NotifyEvent"]`},
		{"$['method']", `["NotifyEvent"]`},
		{`$["method"]`, `["NotifyEvent"]`},
		{"$.params['switch:0'].output", `[true]`},
		{"$.list[1]", `[20]`},
		{"$.list[3]", `null`},
		{"$.list[*]", `[10,20,30]`},
		{"$.o[*]", `[1,2]`}, // object members by name
		{"$.params.events[?(@.component=='input:0')].event", `["single_push","double_push"]`},
		{`$.params.events[?(@.component=="input:1")].event`, `["long_push"]`},
		{"$.params.events[?(@.id==1)].event", `["long_push"]`},
		{"$.params.events[?(@.id==0)]", `[{"component":"input:0","event":"single_push","id":0},{"component":"input:0","event":"double_push","id":0}]`},
		{"$.missing", `null`},
		{"$.method.deeper", `null`},
	}
	for _, c := range cases {
		p, err := CompilePath(c.path)
		if err != nil {
			t.Fatalf("%s: %v", c.path, err)
		}
		if c.path == "$" {
			if r := p.Eval(m); len(r) != 1 {
				t.Fatalf("$: %v", r)
			}
			continue
		}
		got, _ := json.Marshal(p.Eval(m))
		if string(got) != c.want {
			t.Errorf("%s = %s, want %s", c.path, got, c.want)
		}
	}
}

func TestJSONPathRefused(t *testing.T) {
	for _, bad := range []string{
		"", "method", "$..x", "$.", "$[", "$['a'", "$[-1]", "$[?(@.a>1)]", "$[?(@.a=='x'", "$[?(@=='x')]",
		"$[?(@.a==x)]", "$.a b", "$[1:2]", "$.1a", "$[?(@.a==1) && (@.b==2)]",
	} {
		if _, err := CompilePath(bad); err == nil {
			t.Errorf("%q compiled", bad)
		}
	}
}

func TestTextPath(t *testing.T) {
	p, _ := CompilePath("$text")
	if v, ok := p.First(newMessage("t", []byte("ON"))); !ok || v != "ON" {
		t.Fatalf("$text on ON = %v %v", v, ok)
	}
	if v, ok := p.First(newMessage("t", []byte(`{"a":1}`))); !ok || v != `{"a":1}` {
		t.Fatalf("$text on JSON = %v %v", v, ok)
	}
	q, _ := CompilePath("$.a")
	if _, ok := q.First(newMessage("t", []byte("ON"))); ok {
		t.Fatal("a JSON path matched a text payload")
	}
}

func TestCoercionTable(t *testing.T) {
	num := func(s string) any { return json.Number(s) }
	cases := []struct {
		in   any
		typ  string
		want any
		ok   bool
	}{
		{true, TypeBoolean, true, true},
		{false, TypeBoolean, false, true},
		{num("1"), TypeBoolean, true, true},
		{num("0"), TypeBoolean, false, true},
		{num("2"), TypeBoolean, nil, false},
		{"on", TypeBoolean, true, true},
		{"off", TypeBoolean, false, true},
		{"ON", TypeBoolean, true, true},
		{"OFF", TypeBoolean, false, true},
		{"true", TypeBoolean, true, true},
		{"false", TypeBoolean, false, true},
		{"maybe", TypeBoolean, nil, false},
		{nil, TypeBoolean, nil, false},
		{num("21.5"), TypeNumber, num("21.5"), true},
		{"21.5", TypeNumber, num("21.5"), true},
		{" 7 ", TypeNumber, num("7"), true},
		{"null", TypeNumber, nil, false},
		{"NaN", TypeNumber, nil, false},
		{"0x10", TypeNumber, nil, false},
		{true, TypeNumber, nil, false},
		{num("3"), TypeInteger, num("3"), true},
		{num("3.0"), TypeInteger, num("3"), true},
		{"42", TypeInteger, num("42"), true},
		{num("3.5"), TypeInteger, nil, false},
		{"abc", TypeString, "abc", true},
		{num("12"), TypeString, "12", true},
		{true, TypeString, "true", true},
		{map[string]any{}, TypeString, nil, false},
		{"single", TypeEnum, "one", true},
		{num("1"), TypeEnum, "first", true},
		{"other", TypeEnum, nil, false},
		{map[string]any{"x": num("1")}, "", map[string]any{"x": num("1")}, true},
	}
	enum := map[string]any{"single": "one", "1": "first"}
	for _, c := range cases {
		got, ok := coerce(c.in, c.typ, enum)
		if ok != c.ok || (ok && !jsonEqual(got, c.want)) {
			t.Errorf("coerce(%#v, %q) = %#v %v, want %#v %v", c.in, c.typ, got, ok, c.want, c.ok)
		}
	}
}

func TestPlaceholders(t *testing.T) {
	sc := &scope{base: "edge/ext/ep1", endpointID: "ep1", vars: map[string]any{"channel": json.Number("2"), "name": "kitchen"},
		command: true, live: true, seq: 42, id: "cmd_1", args: map[string]any{"on": true, "level": json.Number("7"), "n": map[string]any{"x": "y"}}}
	cases := []struct {
		in   string
		want any
	}{
		{"{base}/rpc", "edge/ext/ep1/rpc"},
		{"{endpoint_id}", "ep1"},
		{"{channel}", json.Number("2")},
		{"{vars.channel}", json.Number("2")},
		{"switch:{channel}", "switch:2"},
		{"{seq}", json.Number("42")},
		{"{id}", "cmd_1"},
		{"{args.on}", true},
		{"{args.n.x}", "y"},
		{"{args.on|onoff}", "on"},
		{"{args.on|ONOFF}", "ON"},
		{"Power {args.on|ONOFF}", "Power ON"},
		{"{args.level|int}", json.Number("7")},
		{"{args.n|json}", `{"x":"y"}`},
		{"{args.on} and {seq}", "true and 42"},
		{"{name}-{channel}", "kitchen-2"},
		{`{"literal": 1}`, `{"literal": 1}`}, // JSON-looking text is not a placeholder
	}
	for _, c := range cases {
		got, err := sc.renderString(c.in)
		if err != nil || !jsonEqual(got, c.want) {
			t.Errorf("render %q = %#v (%v), want %#v", c.in, got, err, c.want)
		}
	}
	for _, bad := range []string{"{nope}", "{args.missing}", "{args}", "{vars.nope}", "{args.on|upper}", "{args.n|int}", "{item.x}"} {
		if _, err := sc.renderString(bad); err == nil {
			t.Errorf("%q rendered", bad)
		}
	}
	// Outside a command, command placeholders stay as written.
	cs := &scope{base: "b", vars: map[string]any{}}
	if got, _ := cs.renderString("{seq}"); got != "{seq}" {
		t.Fatalf("{seq} outside a command = %v", got)
	}
	if got, _ := cs.renderString("x {args.on} {base}"); got != "x {args.on} b" {
		t.Fatalf("partial render = %v", got)
	}
}

func TestMapConstruct(t *testing.T) {
	sc := &scope{vars: map[string]any{"on_payload": "1", "off_payload": "0"}, command: true, live: true, args: map[string]any{"on": false}}
	v, err := sc.renderValue(map[string]any{"$map": "{args.on}", "cases": map[string]any{"true": "{on_payload}", "false": "{off_payload}"}})
	if err != nil || v != "0" {
		t.Fatalf("$map = %v %v", v, err)
	}
	if _, err := sc.renderValue(map[string]any{"$map": "{args.on}", "cases": map[string]any{"true": "x"}}); err == nil {
		t.Fatal("$map without a case answered")
	}
	v, _ = sc.renderValue(map[string]any{"$map": "{args.on}", "cases": map[string]any{"true": "x"}, "default": "d"})
	if v != "d" {
		t.Fatalf("$map default = %v", v)
	}
}

func TestTopicMatch(t *testing.T) {
	cases := []struct {
		f, topic string
		want     bool
	}{
		{"a/b", "a/b", true},
		{"a/b", "a/b/c", false},
		{"a/+", "a/b", true},
		{"a/+", "a/b/c", false},
		{"a/+/c", "a/b/c", true},
		{"a/#", "a", true},
		{"a/#", "a/b/c", true},
		{"a/b/#", "a/c", false},
		{"", "a", false},
	}
	for _, c := range cases {
		if got := topicMatch(c.f, c.topic); got != c.want {
			t.Errorf("topicMatch(%q, %q) = %v", c.f, c.topic, got)
		}
	}
}

func TestTimeMillis(t *testing.T) {
	if ms, ok := timeMillis(json.Number("1654512060.36"), "s"); !ok || ms != 1654512060360 {
		t.Fatalf("seconds: %d %v", ms, ok)
	}
	if ms, ok := timeMillis(json.Number("1654512060360"), "ms"); !ok || ms != 1654512060360 {
		t.Fatalf("ms: %d %v", ms, ok)
	}
	if _, ok := timeMillis("x", "s"); ok {
		t.Fatal("text time read")
	}
}

func TestJSONEqualNumbers(t *testing.T) {
	if !jsonEqual(json.Number("7"), json.Number("7.0")) || !jsonEqual(json.Number("7"), float64(7)) || jsonEqual(json.Number("7"), "7") {
		t.Fatal("number equality")
	}
	if !strings.Contains(describe(map[string]any{"k": strings.Repeat("x", 80)}), "...") {
		t.Fatal("describe does not shorten")
	}
}
