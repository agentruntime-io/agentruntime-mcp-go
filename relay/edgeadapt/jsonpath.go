package edgeadapt

import (
	"encoding/json"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
)

// TextPath is the path that takes a whole payload as text (Tasmota stat/POWER answers ON).
const TextPath = "$text"

// Path is a compiled path of the JSONPath subset (spec 14.3): $, .name, ['name'], [n], [*], and the filters
// [?(@.k=='v')] and [?(@.k==n)]. No scripts and no recursive descent.
type Path struct {
	src  string
	text bool
	segs []pathSeg
}

type segKind int

const (
	segName segKind = iota
	segIndex
	segAll
	segFilter
)

type pathSeg struct {
	kind  segKind
	name  string
	index int
	// filter: the relative path after @ (names only) and the literal it must equal
	rel []string
	lit any
}

// String is the path as written.
func (p *Path) String() string { return p.src }

// CompilePath parses one path of the subset.
func CompilePath(src string) (*Path, error) {
	if src == TextPath {
		return &Path{src: src, text: true}, nil
	}
	if !strings.HasPrefix(src, "$") {
		return nil, fmt.Errorf("path %q must start with $", src)
	}
	p := &Path{src: src}
	s := src[1:]
	for len(s) > 0 {
		switch s[0] {
		case '.':
			if strings.HasPrefix(s, "..") {
				return nil, fmt.Errorf("path %q: recursive descent (..) is not supported", src)
			}
			n := 1
			for n < len(s) && isNameByte(s[n], n == 1) {
				n++
			}
			if n == 1 {
				return nil, fmt.Errorf("path %q: a name must follow . (use ['name'] for other characters)", src)
			}
			p.segs = append(p.segs, pathSeg{kind: segName, name: s[1:n]})
			s = s[n:]
		case '[':
			end, seg, err := parseBracket(s)
			if err != nil {
				return nil, fmt.Errorf("path %q: %v", src, err)
			}
			p.segs = append(p.segs, seg)
			s = s[end:]
		default:
			return nil, fmt.Errorf("path %q: unexpected %q", src, s[0])
		}
	}
	return p, nil
}

func isNameByte(c byte, first bool) bool {
	switch {
	case c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'):
		return true
	case (c >= '0' && c <= '9') || c == '-':
		return !first
	}
	return false
}

// parseBracket reads one [...] segment from the start of s and returns its length.
func parseBracket(s string) (int, pathSeg, error) {
	if len(s) < 2 {
		return 0, pathSeg{}, fmt.Errorf("unclosed [")
	}
	switch c := s[1]; {
	case c == '\'' || c == '"':
		name, n, err := readQuoted(s[1:])
		if err != nil {
			return 0, pathSeg{}, err
		}
		if 1+n >= len(s) || s[1+n] != ']' {
			return 0, pathSeg{}, fmt.Errorf("expected ] after %q", name)
		}
		return 2 + n, pathSeg{kind: segName, name: name}, nil
	case c == '*':
		if len(s) < 3 || s[2] != ']' {
			return 0, pathSeg{}, fmt.Errorf("expected ] after *")
		}
		return 3, pathSeg{kind: segAll}, nil
	case c >= '0' && c <= '9':
		i := 1
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i >= len(s) || s[i] != ']' {
			return 0, pathSeg{}, fmt.Errorf("expected ] after an index")
		}
		n, err := strconv.Atoi(s[1:i])
		if err != nil || n > 1<<20 {
			return 0, pathSeg{}, fmt.Errorf("index %q out of range", s[1:i])
		}
		return i + 1, pathSeg{kind: segIndex, index: n}, nil
	case c == '?':
		return parseFilter(s)
	}
	return 0, pathSeg{}, fmt.Errorf("unsupported [%c...]", s[1])
}

// parseFilter reads [?(@.k=='v')] or [?(@.k==n)]; the relative path may have several names (@.a.b, @['a-b']).
func parseFilter(s string) (int, pathSeg, error) {
	if !strings.HasPrefix(s, "[?(@") {
		return 0, pathSeg{}, fmt.Errorf("a filter must be [?(@.name==literal)]")
	}
	i := len("[?(@")
	var rel []string
	for i < len(s) && (s[i] == '.' || s[i] == '[') {
		if s[i] == '.' {
			j := i + 1
			for j < len(s) && isNameByte(s[j], j == i+1) {
				j++
			}
			if j == i+1 {
				return 0, pathSeg{}, fmt.Errorf("a name must follow @.")
			}
			rel = append(rel, s[i+1:j])
			i = j
			continue
		}
		if i+1 >= len(s) || (s[i+1] != '\'' && s[i+1] != '"') {
			return 0, pathSeg{}, fmt.Errorf("a filter takes names only (@.name or @['name'])")
		}
		name, n, err := readQuoted(s[i+1:])
		if err != nil {
			return 0, pathSeg{}, err
		}
		if i+1+n >= len(s) || s[i+1+n] != ']' {
			return 0, pathSeg{}, fmt.Errorf("expected ] in the filter")
		}
		rel = append(rel, name)
		i += 2 + n
	}
	if len(rel) == 0 {
		return 0, pathSeg{}, fmt.Errorf("a filter must compare @.name")
	}
	if !strings.HasPrefix(s[i:], "==") {
		return 0, pathSeg{}, fmt.Errorf("a filter compares with == only")
	}
	i += 2
	var lit any
	switch {
	case i < len(s) && (s[i] == '\'' || s[i] == '"'):
		str, n, err := readQuoted(s[i:])
		if err != nil {
			return 0, pathSeg{}, err
		}
		lit, i = str, i+n
	default:
		j := i
		for j < len(s) && s[j] != ')' {
			j++
		}
		tok := s[i:j]
		switch tok {
		case "true":
			lit = true
		case "false":
			lit = false
		case "null":
			lit = nil
		default:
			if _, ok := new(big.Float).SetString(tok); !ok || tok == "" {
				return 0, pathSeg{}, fmt.Errorf("filter literal %q must be a quoted string, a number, true, false or null", tok)
			}
			lit = json.Number(tok)
		}
		i = j
	}
	if !strings.HasPrefix(s[i:], ")]") {
		return 0, pathSeg{}, fmt.Errorf("a filter ends with )]")
	}
	return i + 2, pathSeg{kind: segFilter, rel: rel, lit: lit}, nil
}

// readQuoted reads a '...' or "..." string at the start of s (backslash escapes the quote and itself).
func readQuoted(s string) (string, int, error) {
	q := s[0]
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\\' && i+1 < len(s):
			i++
			b.WriteByte(s[i])
		case c == q:
			return b.String(), i + 1, nil
		default:
			b.WriteByte(c)
		}
	}
	return "", 0, fmt.Errorf("unclosed quote")
}

// Eval applies the path to a decoded JSON document (numbers as json.Number) and returns every match in document
// order (object members sorted by name for [*] and filters). doc may be a message; see message.
func (p *Path) Eval(m *message) []any {
	if p.text {
		return []any{m.text}
	}
	if !m.isJSON {
		return nil
	}
	return p.evalValue(m.doc)
}

// evalValue applies the path to one decoded value.
func (p *Path) evalValue(v any) []any {
	if p.text {
		return nil
	}
	cur := []any{v}
	for _, sg := range p.segs {
		var next []any
		for _, n := range cur {
			next = append(next, sg.apply(n)...)
		}
		cur = next
		if len(cur) == 0 {
			return nil
		}
	}
	return cur
}

// First is the first match, and whether there is one.
func (p *Path) First(m *message) (any, bool) {
	r := p.Eval(m)
	if len(r) == 0 {
		return nil, false
	}
	return r[0], true
}

func (sg pathSeg) apply(v any) []any {
	switch sg.kind {
	case segName:
		if o, ok := v.(map[string]any); ok {
			if c, ok := o[sg.name]; ok {
				return []any{c}
			}
		}
	case segIndex:
		if a, ok := v.([]any); ok && sg.index < len(a) {
			return []any{a[sg.index]}
		}
	case segAll:
		return children(v)
	case segFilter:
		var out []any
		for _, c := range children(v) {
			cur := c
			ok := true
			for _, name := range sg.rel {
				o, isObj := cur.(map[string]any)
				if !isObj {
					ok = false
					break
				}
				if cur, ok = o[name]; !ok {
					break
				}
			}
			if ok && jsonEqual(cur, sg.lit) {
				out = append(out, c)
			}
		}
		return out
	}
	return nil
}

func children(v any) []any {
	switch x := v.(type) {
	case []any:
		return x
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([]any, 0, len(keys))
		for _, k := range keys {
			out = append(out, x[k])
		}
		return out
	}
	return nil
}

// jsonEqual compares two decoded JSON values; numbers compare by value whatever their Go type.
func jsonEqual(a, b any) bool {
	if na, ok := numberOf(a); ok {
		nb, ok := numberOf(b)
		return ok && na.Cmp(nb) == 0
	}
	switch x := a.(type) {
	case nil:
		return b == nil
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	case string:
		y, ok := b.(string)
		return ok && x == y
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !jsonEqual(x[i], y[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, xv := range x {
			yv, ok := y[k]
			if !ok || !jsonEqual(xv, yv) {
				return false
			}
		}
		return true
	}
	return false
}

// numberOf reads any JSON number form as an exact big.Float.
func numberOf(v any) (*big.Float, bool) {
	f := new(big.Float).SetPrec(128)
	switch x := v.(type) {
	case json.Number:
		if _, ok := f.SetString(string(x)); ok {
			return f, true
		}
	case float64:
		return f.SetFloat64(x), true
	case int:
		return f.SetInt64(int64(x)), true
	case int64:
		return f.SetInt64(x), true
	}
	return nil, false
}
