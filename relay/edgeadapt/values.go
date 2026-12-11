package edgeadapt

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

// message is one device publish: its topic, its payload as text, and the payload decoded when it is JSON.
type message struct {
	topic  string
	raw    []byte
	text   string
	doc    any
	isJSON bool
}

func newMessage(topic string, payload []byte) *message {
	m := &message{topic: topic, raw: payload, text: string(payload)}
	if !utf8.Valid(payload) {
		m.text = strings.ToValidUTF8(m.text, "�")
	}
	if v, err := decodeJSON(payload); err == nil {
		m.doc, m.isJSON = v, true
	}
	return m
}

// decodeJSON decodes exactly one JSON value with numbers kept as json.Number.
func decodeJSON(b []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, errors.New("trailing data after the JSON value")
	}
	if _, err := dec.Token(); err == nil {
		return nil, errors.New("trailing data after the JSON value")
	}
	return v, nil
}

// ---------------------------------------------------------------------------------------------------------------
// Placeholders (spec 14.3): {base}, {endpoint_id}, {vars.x} (short {x}), {seq}, {id}, {args.<path>}, each with an
// optional filter |onoff, |ONOFF, |int or |json. A placeholder that is the whole string keeps the value's JSON
// type; inside text it is formatted.

var placeholderRE = regexp.MustCompile(`\{([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z0-9_]+)*)(?:\|([A-Za-z]+))?\}`)

var filters = map[string]bool{"onoff": true, "ONOFF": true, "int": true, "json": true}

// scope says which placeholders may be resolved. Compile-time ({base}, {endpoint_id}, vars) are always known; the
// command ones ({seq}, {id}, {args.*}) only while rendering a command, and are left as written otherwise.
type scope struct {
	base, endpointID string
	vars             map[string]any
	// command allows {seq}, {id} and {args.*} (a command's publish or confirm_by, a desired publish); live says
	// their values are known (rendering at run time), else they are checked and left as written (compile time).
	command  bool
	live     bool
	seq      int64
	id       string
	args     any
	argsKeys map[string]bool // validation only: the declared argument names (nil: anything)
	// item is the current element of a template $for expansion ({item.x}).
	item map[string]any
}

// errUnresolved marks a command placeholder met outside a command, for the caller to keep it.
var errUnresolved = errors.New("unresolved")

// resolve gives the value of one placeholder name.
func (sc *scope) resolve(name string) (any, error) {
	root, rest, _ := strings.Cut(name, ".")
	switch root {
	case "base":
		if rest == "" {
			return sc.base, nil
		}
	case "endpoint_id":
		if rest == "" {
			return sc.endpointID, nil
		}
	case "seq", "id":
		if rest != "" {
			break
		}
		if !sc.command || !sc.live {
			return nil, errUnresolved
		}
		if root == "seq" {
			return json.Number(strconv.FormatInt(sc.seq, 10)), nil
		}
		return sc.id, nil
	case "args":
		if rest == "" {
			return nil, fmt.Errorf("{args} needs a field: {args.<name>}")
		}
		if !sc.command {
			return nil, errUnresolved
		}
		if sc.argsKeys != nil {
			first, _, _ := strings.Cut(rest, ".")
			if !sc.argsKeys[first] {
				return nil, fmt.Errorf("{args.%s}: %q is not a declared argument", rest, first)
			}
		}
		if !sc.live { // compile time: the argument exists, its value is not known yet
			return nil, errUnresolved
		}
		v, ok := lookup(sc.args, rest)
		if !ok {
			return nil, fmt.Errorf("argument %q is missing", rest)
		}
		return v, nil
	case "item":
		if sc.item == nil {
			return nil, fmt.Errorf("{%s} is only allowed inside a $for", name)
		}
		v, ok := lookup(sc.item, rest)
		if !ok {
			return nil, fmt.Errorf("{%s}: the item has no %q", name, rest)
		}
		return v, nil
	case "vars":
		v, ok := lookup(sc.vars, rest)
		if !ok || rest == "" {
			return nil, fmt.Errorf("{%s}: no such var", name)
		}
		return v, nil
	default:
		if v, ok := lookup(sc.vars, name); ok {
			return v, nil
		}
		return nil, fmt.Errorf("{%s}: no such placeholder or var", name)
	}
	return nil, fmt.Errorf("{%s}: no such placeholder", name)
}

// lookup follows a dotted path through objects (and arrays by index).
func lookup(v any, path string) (any, bool) {
	if path == "" {
		return v, v != nil
	}
	cur := v
	for _, part := range strings.Split(path, ".") {
		switch x := cur.(type) {
		case map[string]any:
			c, ok := x[part]
			if !ok {
				return nil, false
			}
			cur = c
		case []any:
			i, err := strconv.Atoi(part)
			if err != nil || i < 0 || i >= len(x) {
				return nil, false
			}
			cur = x[i]
		default:
			return nil, false
		}
	}
	return cur, true
}

// applyFilter applies |onoff, |ONOFF, |int or |json.
func applyFilter(v any, f string) (any, error) {
	switch f {
	case "":
		return v, nil
	case "onoff", "ONOFF":
		b, ok := coerceBool(v)
		if !ok {
			return nil, fmt.Errorf("|%s needs a boolean, got %s", f, describe(v))
		}
		s := "off"
		if b {
			s = "on"
		}
		if f == "ONOFF" {
			s = strings.ToUpper(s)
		}
		return s, nil
	case "int":
		n, ok := coerceInteger(v)
		if !ok {
			return nil, fmt.Errorf("|int needs a whole number, got %s", describe(v))
		}
		return n, nil
	case "json":
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	}
	return nil, fmt.Errorf("unknown filter |%s", f)
}

// renderString substitutes placeholders in s. A whole-string placeholder keeps its type. Placeholders the scope
// cannot resolve yet (command ones outside a command) are left as written.
func (sc *scope) renderString(s string) (any, error) {
	locs := placeholderRE.FindAllStringSubmatchIndex(s, -1)
	if len(locs) == 0 {
		return s, nil
	}
	if len(locs) == 1 && locs[0][0] == 0 && locs[0][1] == len(s) {
		name, filter := s[locs[0][2]:locs[0][3]], ""
		if locs[0][4] >= 0 {
			filter = s[locs[0][4]:locs[0][5]]
		}
		v, err := sc.resolveFiltered(name, filter)
		if errors.Is(err, errUnresolved) {
			return s, nil
		}
		return v, err
	}
	var b strings.Builder
	last := 0
	for _, l := range locs {
		b.WriteString(s[last:l[0]])
		last = l[1]
		name, filter := s[l[2]:l[3]], ""
		if l[4] >= 0 {
			filter = s[l[4]:l[5]]
		}
		v, err := sc.resolveFiltered(name, filter)
		if errors.Is(err, errUnresolved) {
			b.WriteString(s[l[0]:l[1]])
			continue
		}
		if err != nil {
			return nil, err
		}
		b.WriteString(formatText(v))
	}
	b.WriteString(s[last:])
	return b.String(), nil
}

func (sc *scope) resolveFiltered(name, filter string) (any, error) {
	if filter != "" && !filters[filter] {
		return nil, fmt.Errorf("{%s|%s}: unknown filter (onoff, ONOFF, int, json)", name, filter)
	}
	v, err := sc.resolve(name)
	if err != nil {
		return nil, err
	}
	return applyFilter(v, filter)
}

// renderText renders s and formats the result as text.
func (sc *scope) renderText(s string) (string, error) {
	v, err := sc.renderString(s)
	if err != nil {
		return "", err
	}
	return formatText(v), nil
}

// renderValue renders every string in a decoded JSON tree. An object {"$map": "<placeholder>", "cases": {...},
// "default"?: ...} picks a case by the placeholder's value formatted as text (true, false, 3, ON ...).
func (sc *scope) renderValue(v any) (any, error) {
	switch x := v.(type) {
	case string:
		return sc.renderString(x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			r, err := sc.renderValue(e)
			if err != nil {
				return nil, err
			}
			out[i] = r
		}
		return out, nil
	case map[string]any:
		if sel, ok := x["$map"]; ok {
			return sc.renderMap(x, sel)
		}
		out := make(map[string]any, len(x))
		for k, e := range x {
			rk, err := sc.renderText(k)
			if err != nil {
				return nil, err
			}
			r, err := sc.renderValue(e)
			if err != nil {
				return nil, err
			}
			out[rk] = r
		}
		return out, nil
	}
	return v, nil
}

func (sc *scope) renderMap(x map[string]any, sel any) (any, error) {
	for k := range x {
		if k != "$map" && k != "cases" && k != "default" {
			return nil, fmt.Errorf("$map takes cases and default only, not %q", k)
		}
	}
	selStr, ok := sel.(string)
	if !ok {
		return nil, fmt.Errorf("$map must be a placeholder string")
	}
	cases, ok := x["cases"].(map[string]any)
	if !ok || len(cases) == 0 {
		return nil, fmt.Errorf("$map needs a cases object")
	}
	key, err := sc.renderString(selStr)
	if err != nil {
		return nil, err
	}
	if s, isStr := key.(string); isStr && s == selStr && placeholderRE.MatchString(s) {
		// Not resolvable yet (a command placeholder outside a command): render the cases to check them, keep the
		// construct for later.
		out := map[string]any{"$map": selStr}
		rc, err := sc.renderValue(cases)
		if err != nil {
			return nil, err
		}
		out["cases"] = rc
		if d, ok := x["default"]; ok {
			rd, err := sc.renderValue(d)
			if err != nil {
				return nil, err
			}
			out["default"] = rd
		}
		return out, nil
	}
	ks := formatText(key)
	// Case keys may themselves hold compile-time placeholders ({on_payload}).
	for ck, cv := range cases {
		rk, err := sc.renderText(ck)
		if err != nil {
			return nil, err
		}
		if rk == ks {
			return sc.renderValue(cv)
		}
	}
	if d, ok := x["default"]; ok {
		return sc.renderValue(d)
	}
	return nil, fmt.Errorf("$map: no case for %q", ks)
}

// formatText formats a value inside text: strings as they are, numbers and booleans as JSON, null empty, objects
// and arrays as compact JSON.
func formatText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return string(x)
	case bool:
		return strconv.FormatBool(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	}
	b, _ := json.Marshal(v)
	return string(b)
}

func describe(v any) string {
	if v == nil {
		return "null"
	}
	b, _ := json.Marshal(v)
	if len(b) > 40 {
		b = append(b[:40], "..."...)
	}
	return string(b)
}

// placeholdersIn lists the placeholder names used anywhere in a decoded tree (strings, object keys, $map).
func placeholdersIn(v any, out map[string]bool) {
	switch x := v.(type) {
	case string:
		for _, m := range placeholderRE.FindAllStringSubmatch(x, -1) {
			out[m[1]] = true
		}
	case []any:
		for _, e := range x {
			placeholdersIn(e, out)
		}
	case map[string]any:
		for k, e := range x {
			placeholdersIn(k, out)
			placeholdersIn(e, out)
		}
	}
}

// ---------------------------------------------------------------------------------------------------------------
// Coercion (spec 14.3): boolean, number, integer, string, enum with map. A value that cannot be coerced is dropped.

// Value types a field may name.
const (
	TypeBoolean = "boolean"
	TypeNumber  = "number"
	TypeInteger = "integer"
	TypeString  = "string"
	TypeEnum    = "enum"
)

var fieldTypes = map[string]bool{"": true, TypeBoolean: true, TypeNumber: true, TypeInteger: true, TypeString: true, TypeEnum: true}

// coerce converts an extracted value to the field's type. typ "" keeps the value as it is.
func coerce(v any, typ string, enum map[string]any) (any, bool) {
	switch typ {
	case "":
		return v, true
	case TypeBoolean:
		return coerceBool(v)
	case TypeNumber:
		f, ok := numberOf(asNumberish(v))
		if !ok {
			return nil, false
		}
		// Keep the number's own text when it was a JSON number; text numbers are normalized.
		if n, isNum := v.(json.Number); isNum {
			return n, true
		}
		return json.Number(f.Text('g', -1)), true
	case TypeInteger:
		n, ok := coerceInteger(v)
		if !ok {
			return nil, false
		}
		return n, true
	case TypeString:
		switch v.(type) {
		case string, json.Number, bool:
			return formatText(v), true
		}
		return nil, false
	case TypeEnum:
		if v == nil {
			return nil, false
		}
		out, ok := enum[formatText(v)]
		return out, ok
	}
	return nil, false
}

func coerceBool(v any) (bool, bool) {
	switch x := v.(type) {
	case bool:
		return x, true
	case json.Number:
		switch string(x) {
		case "1":
			return true, true
		case "0":
			return false, true
		}
	case int64:
		if x == 0 || x == 1 {
			return x == 1, true
		}
	case int:
		if x == 0 || x == 1 {
			return x == 1, true
		}
	case string:
		switch strings.TrimSpace(x) {
		case "true", "on", "ON", "On", "1":
			return true, true
		case "false", "off", "OFF", "Off", "0":
			return false, true
		}
	}
	return false, false
}

// asNumberish turns numeric text into a json.Number so numberOf can read it.
func asNumberish(v any) any {
	if s, ok := v.(string); ok {
		t := strings.TrimSpace(s)
		if _, ok := new(big.Float).SetString(t); ok && t != "" && !strings.ContainsAny(t, "xXpP_") && !isNaNOrInf(t) {
			return json.Number(t)
		}
		return nil
	}
	return v
}

func isNaNOrInf(t string) bool {
	l := strings.ToLower(strings.TrimLeft(t, "+-"))
	return l == "inf" || l == "infinity" || l == "nan"
}

func coerceInteger(v any) (json.Number, bool) {
	f, ok := numberOf(asNumberish(v))
	if !ok || !f.IsInt() {
		return "", false
	}
	i, acc := f.Int64()
	if acc != big.Exact {
		return "", false
	}
	return json.Number(strconv.FormatInt(i, 10)), true
}

// timeMillis reads a timestamp in Unix seconds (unit "s", fractions allowed) or milliseconds ("ms").
func timeMillis(v any, unit string) (int64, bool) {
	f, ok := numberOf(asNumberish(v))
	if !ok || f.Sign() <= 0 {
		return 0, false
	}
	if unit == "s" || unit == "" {
		f.Mul(f, big.NewFloat(1000))
	}
	ms, _ := f.Float64()
	if ms > math.MaxInt64/2 {
		return 0, false
	}
	return int64(math.Round(ms)), true
}

// sortedKeys returns a map's keys in order.
func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
