package edgeadapt

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"regexp"
	"strings"
	"sync"
)

// Templates ship as versioned JSON (spec 14.4). Control keeps its own copy (internal/edge/adapters/*.json); the
// files here are the reference the tests and the shared testdata/adapter_templates/ vectors come from.
//
//go:embed templates/*.json
var templateFS embed.FS

// Template is one device template: its vars, the device-side settings to show, and its mapping.
type Template struct {
	Name    string             `json:"name"`
	Version int                `json:"version"`
	Title   string             `json:"title"`
	For     string             `json:"for"`
	Vars    map[string]VarSpec `json:"vars"`
	// Computed vars are derived from the others: {"if": {var: value, ...}, "then": text, "else": text}.
	Computed map[string]Computed `json:"computed,omitempty"`
	// Settings is what the user pastes into the device. Its text holds {endpoint_id}, {key}, {mqtt_host} and
	// {mqtt_port}, filled by whoever shows it (control, the Console); vars are filled too.
	Settings Settings `json:"settings"`
	// Mapping is the mapping before vars: $for and $if constructs are expanded by Render, {var} placeholders
	// stay and are resolved from the rendered mapping's vars when it is compiled.
	Mapping json.RawMessage `json:"mapping"`
}

// VarSpec declares one template var. A var without a default is required.
type VarSpec struct {
	Type        string             `json:"type"` // integer, number, string, boolean, array (of objects)
	Description string             `json:"description,omitempty"`
	Default     any                `json:"default,omitempty"`
	Minimum     *float64           `json:"minimum,omitempty"`
	Maximum     *float64           `json:"maximum,omitempty"`
	Pattern     string             `json:"pattern,omitempty"`
	Enum        []string           `json:"enum,omitempty"`
	MaxItems    int                `json:"max_items,omitempty"`
	Items       map[string]VarSpec `json:"items,omitempty"` // array items: an object with these fields
}

// Computed is a var derived by comparing others.
type Computed struct {
	If   map[string]any `json:"if"`
	Then string         `json:"then"`
	Else string         `json:"else"`
}

// Settings are the device-side settings a template shows.
type Settings struct {
	Format string   `json:"format"` // "json" (one RPC body to copy), "text" (one command line) or "lines"
	Title  string   `json:"title"`
	Value  string   `json:"value"`
	Notes  []string `json:"notes,omitempty"`
}

var (
	templatesOnce sync.Once
	templates     map[string]*Template
	templatesErr  error
)

func loadTemplates() (map[string]*Template, error) {
	templatesOnce.Do(func() {
		templates = map[string]*Template{}
		templatesErr = fs.WalkDir(templateFS, "templates", func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			b, err := templateFS.ReadFile(p)
			if err != nil {
				return err
			}
			var t Template
			dec := json.NewDecoder(bytes.NewReader(b))
			dec.DisallowUnknownFields()
			dec.UseNumber()
			if err := dec.Decode(&t); err != nil {
				return fmt.Errorf("%s: %w", p, err)
			}
			if t.Name == "" || t.Version < 1 || !strings.HasSuffix(p, "/"+t.Name+".json") {
				return fmt.Errorf("%s: name must match the file and version be 1 or more", p)
			}
			templates[t.Name] = &t
			return nil
		})
	})
	return templates, templatesErr
}

// Templates lists the shipped templates by name.
func Templates() []*Template {
	ts, err := loadTemplates()
	if err != nil {
		panic(err) // embedded files: a broken template is a build error the tests catch
	}
	out := make([]*Template, 0, len(ts))
	for _, n := range sortedKeys(ts) {
		out = append(out, ts[n])
	}
	return out
}

// LookupTemplate returns a template by name.
func LookupTemplate(name string) (*Template, bool) {
	ts, err := loadTemplates()
	if err != nil {
		return nil, false
	}
	t, ok := ts[name]
	return t, ok
}

// Render makes a stored mapping from a template and vars (spec 14.4): defaults fill missing vars, computed vars are
// derived, $for and $if are expanded, and the result carries template, template_version and the final vars. The
// result is validated; a problem is a *ValidationError.
func Render(name string, vars map[string]any) (json.RawMessage, error) {
	t, ok := LookupTemplate(name)
	if !ok {
		return nil, &ValidationError{Errors: []FieldError{{Path: "template", Message: fmt.Sprintf("unknown template %q", name)}}}
	}
	return t.Render(vars)
}

// Render renders this template; see the package Render.
func (t *Template) Render(given map[string]any) (json.RawMessage, error) {
	var errs []FieldError
	vars := map[string]any{}
	for k := range given {
		if _, ok := t.Vars[k]; !ok {
			errs = append(errs, FieldError{Path: "vars." + k, Message: "unknown var"})
		}
	}
	for _, k := range sortedKeys(t.Vars) {
		spec := t.Vars[k]
		v, ok := given[k]
		if !ok || v == nil {
			if spec.Default == nil {
				errs = append(errs, FieldError{Path: "vars." + k, Message: "required"})
				continue
			}
			v = spec.Default
		}
		cv, msg := checkVar(spec, normalize(v))
		if msg != "" {
			errs = append(errs, FieldError{Path: "vars." + k, Message: msg})
			continue
		}
		vars[k] = cv
	}
	if len(errs) > 0 {
		return nil, &ValidationError{Errors: errs}
	}
	sc := &scope{vars: vars}
	for _, k := range sortedKeys(t.Computed) {
		c := t.Computed[k]
		match := true
		for vk, want := range c.If {
			if !jsonEqual(vars[vk], normalize(want)) {
				match = false
			}
		}
		text := c.Else
		if match {
			text = c.Then
		}
		v, err := sc.renderText(text)
		if err != nil {
			return nil, &ValidationError{Errors: []FieldError{{Path: "computed." + k, Message: err.Error()}}}
		}
		vars[k] = v
	}
	tree, err := decodeJSON(t.Mapping)
	if err != nil {
		return nil, fmt.Errorf("template %s: mapping: %w", t.Name, err)
	}
	expanded, err := expand(tree, vars, nil)
	if err != nil {
		return nil, &ValidationError{Errors: []FieldError{{Path: "mapping", Message: err.Error()}}}
	}
	m, ok := expanded.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("template %s: mapping is not an object", t.Name)
	}
	m["template"] = t.Name
	m["template_version"] = json.Number(fmt.Sprint(t.Version))
	m["vars"] = vars
	out, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	if fe := Validate(out); fe != nil {
		return nil, &ValidationError{Errors: fe}
	}
	return out, nil
}

// checkVar checks one var value against its spec and returns it in normal form.
func checkVar(spec VarSpec, v any) (any, string) {
	switch spec.Type {
	case "integer":
		n, ok := coerceInteger(v)
		if !ok {
			return nil, "must be a whole number"
		}
		if msg := checkRange(spec, n); msg != "" {
			return nil, msg
		}
		return n, ""
	case "number":
		if _, ok := numberOf(v); !ok {
			return nil, "must be a number"
		}
		if msg := checkRange(spec, v); msg != "" {
			return nil, msg
		}
		return v, ""
	case "boolean":
		b, ok := v.(bool)
		if !ok {
			return nil, "must be true or false"
		}
		return b, ""
	case "string":
		s, ok := v.(string)
		if !ok {
			return nil, "must be a string"
		}
		if len(s) > 256 {
			return nil, "at most 256 characters"
		}
		if spec.Pattern != "" && !regexp.MustCompile(spec.Pattern).MatchString(s) {
			return nil, "must match " + spec.Pattern
		}
		if len(spec.Enum) > 0 && !containsString(spec.Enum, s) {
			return nil, "must be one of " + strings.Join(spec.Enum, ", ")
		}
		return s, ""
	case "array":
		a, ok := v.([]any)
		if !ok {
			return nil, "must be an array"
		}
		if len(a) == 0 || (spec.MaxItems > 0 && len(a) > spec.MaxItems) {
			return nil, fmt.Sprintf("must have 1 to %d items", spec.MaxItems)
		}
		out := make([]any, len(a))
		seen := map[string]bool{}
		for i, e := range a {
			o, ok := e.(map[string]any)
			if !ok {
				return nil, fmt.Sprintf("[%d] must be an object", i)
			}
			item := map[string]any{}
			for k := range o {
				if _, ok := spec.Items[k]; !ok {
					return nil, fmt.Sprintf("[%d].%s: unknown field", i, k)
				}
			}
			for _, k := range sortedKeys(spec.Items) {
				is := spec.Items[k]
				iv, ok := o[k]
				if !ok {
					if is.Default == nil {
						return nil, fmt.Sprintf("[%d].%s: required", i, k)
					}
					iv = is.Default
				}
				cv, msg := checkVar(is, normalize(iv))
				if msg != "" {
					return nil, fmt.Sprintf("[%d].%s: %s", i, k, msg)
				}
				item[k] = cv
			}
			if n, ok := item["name"].(string); ok {
				if seen[n] {
					return nil, fmt.Sprintf("[%d].name %q is used twice", i, n)
				}
				seen[n] = true
			}
			out[i] = item
		}
		return out, ""
	}
	return nil, "unknown var type " + spec.Type
}

func checkRange(spec VarSpec, v any) string {
	f, _ := numberOf(v)
	x, _ := f.Float64()
	if spec.Minimum != nil && x < *spec.Minimum {
		return fmt.Sprintf("at least %v", *spec.Minimum)
	}
	if spec.Maximum != nil && x > *spec.Maximum {
		return fmt.Sprintf("at most %v", *spec.Maximum)
	}
	return ""
}

func containsString(list []string, s string) bool {
	for _, e := range list {
		if e == s {
			return true
		}
	}
	return false
}

// omit marks a member a $if without else removes.
type omitT struct{}

var omit = omitT{}

var itemRE = regexp.MustCompile(`\{item\.([A-Za-z0-9_]+)\}`)

// expand applies $for and $if and fills {item.x} inside a $for; other placeholders stay.
//
//	{"$for": "<array var>", "key": "<text with {item.x}>", "value": <tree>}  -> an object, one member per item
//	{"$if": "<var>", "then": <tree>, "else": <tree>}                          -> then when the var is true
func expand(v any, vars map[string]any, item map[string]any) (any, error) {
	switch x := v.(type) {
	case string:
		if item == nil {
			return x, nil
		}
		if m := itemRE.FindStringSubmatchIndex(x); m != nil && m[0] == 0 && m[1] == len(x) {
			val, ok := item[x[m[2]:m[3]]]
			if !ok {
				return nil, fmt.Errorf("%s: the item has no such field", x)
			}
			return val, nil
		}
		var err error
		out := itemRE.ReplaceAllStringFunc(x, func(s string) string {
			name := itemRE.FindStringSubmatch(s)[1]
			val, ok := item[name]
			if !ok {
				err = fmt.Errorf("%s: the item has no such field", s)
				return s
			}
			return formatText(val)
		})
		return out, err
	case []any:
		out := make([]any, 0, len(x))
		for _, e := range x {
			r, err := expand(e, vars, item)
			if err != nil {
				return nil, err
			}
			if r != omit {
				out = append(out, r)
			}
		}
		return out, nil
	case map[string]any:
		if name, ok := x["$for"]; ok {
			return expandFor(x, name, vars)
		}
		if name, ok := x["$if"]; ok {
			cond, _ := vars[fmt.Sprint(name)].(bool)
			branch, has := x["then"], true
			if !cond {
				branch, has = x["else"]
			}
			if !has {
				return omit, nil
			}
			return expand(branch, vars, item)
		}
		out := make(map[string]any, len(x))
		for k, e := range x {
			rk, err := expand(k, vars, item)
			if err != nil {
				return nil, err
			}
			r, err := expand(e, vars, item)
			if err != nil {
				return nil, err
			}
			if r != omit {
				out[formatText(rk)] = r
			}
		}
		return out, nil
	}
	return v, nil
}

func expandFor(x map[string]any, name any, vars map[string]any) (any, error) {
	list, ok := vars[fmt.Sprint(name)].([]any)
	if !ok {
		return nil, fmt.Errorf("$for %v: not an array var", name)
	}
	keyT, _ := x["key"].(string)
	if keyT == "" || x["value"] == nil {
		return nil, fmt.Errorf("$for %v needs key and value", name)
	}
	out := map[string]any{}
	for _, e := range list {
		it, _ := e.(map[string]any)
		k, err := expand(keyT, vars, it)
		if err != nil {
			return nil, err
		}
		ks := formatText(k)
		if _, dup := out[ks]; dup {
			return nil, fmt.Errorf("$for %v: key %q twice", name, ks)
		}
		val, err := expand(x["value"], vars, it)
		if err != nil {
			return nil, err
		}
		out[ks] = val
	}
	return out, nil
}
