// Package edgecodec is the compact binary codec of the AgentRuntime Edge device protocol (monorepo
// docs/architecture/EDGE_COMPACT_PROTOCOL_SPEC.md section 3). It converts between protocol v2 JSON frames and compact
// frames: a 3-byte header (opcode, length), fixed-width metadata and typed values (CBOR, or the fixed positional
// encoding of profile fields). Both directions work for every frame type, so the relay, the conformance server and
// `agentruntime connect` use the same code. It has no dependencies beyond the standard library.
//
// A Session holds what the compact form leaves out: the numbering of resources, commands and events (the wire
// table control answers on announce, or one built from a capability document), the session's generation and boot,
// and which attempt seq names which command.
package edgecodec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
)

// Wire table modes (control's edge.WireTable).
const (
	ModeProfile = "profile"
	ModeDynamic = "dynamic"
)

// Value encodings of a field list.
const (
	EncodingFixed = "fixed"
	EncodingCBOR  = "cbor"
)

// Table is a session's numbering, as control answers it on announce (edge.WireTable).
type Table struct {
	Mode      string      `json:"mode"`
	Profile   *ProfileRef `json:"profile,omitempty"`
	Resources []Resource  `json:"resources"`
}

// ProfileRef names a profile version: number, version and the 8-byte wire hash as 16 hex characters.
type ProfileRef struct {
	Number  int64  `json:"number"`
	Version int    `json:"version"`
	Hash    string `json:"hash"`
}

// Resource is one resource of a table.
type Resource struct {
	Index         int       `json:"index"`
	Key           string    `json:"key"`
	Commands      []Command `json:"commands"`
	Events        []Event   `json:"events"`
	State         []Field   `json:"state,omitempty"`
	StateEncoding string    `json:"state_encoding,omitempty"`
}

// Command is one command: id, name, signature and (profile mode) typed args and result.
type Command struct {
	ID             int     `json:"id"`
	Name           string  `json:"name"`
	Sig            string  `json:"sig,omitempty"`
	Args           []Field `json:"args,omitempty"`
	Result         []Field `json:"result,omitempty"`
	ArgsEncoding   string  `json:"args_encoding,omitempty"`
	ResultEncoding string  `json:"result_encoding,omitempty"`
}

// Event is one event: id, name and (profile mode) typed fields.
type Event struct {
	ID       int     `json:"id"`
	Name     string  `json:"name"`
	Fields   []Field `json:"fields,omitempty"`
	Encoding string  `json:"encoding,omitempty"`
}

// Field is a typed field of a profile (control's edge.Field without cloud metadata).
type Field struct {
	N        int          `json:"n,omitempty"`
	Name     string       `json:"name,omitempty"`
	Type     string       `json:"type"`
	Required bool         `json:"required,omitempty"`
	Min      *json.Number `json:"min,omitempty"`
	Max      *json.Number `json:"max,omitempty"`
	MaxLen   *int         `json:"max_len,omitempty"`
	Values   []string     `json:"values,omitempty"`
	Items    *Field       `json:"items,omitempty"`
	MaxItems *int         `json:"max_items,omitempty"`
	Fields   []Field      `json:"fields,omitempty"`
}

// typed reports whether a table carries typed fields (profile mode).
func (t *Table) typed() bool { return t != nil && t.Mode == ModeProfile }

func (t *Table) resourceByKey(key string) *Resource {
	if t == nil {
		return nil
	}
	for i := range t.Resources {
		if t.Resources[i].Key == key {
			return &t.Resources[i]
		}
	}
	return nil
}

func (t *Table) resourceByIndex(idx int) *Resource {
	if t == nil {
		return nil
	}
	for i := range t.Resources {
		if t.Resources[i].Index == idx {
			return &t.Resources[i]
		}
	}
	return nil
}

func (r *Resource) commandByName(name string) *Command {
	for i := range r.Commands {
		if r.Commands[i].Name == name {
			return &r.Commands[i]
		}
	}
	return nil
}

func (r *Resource) commandByID(id int) *Command {
	for i := range r.Commands {
		if r.Commands[i].ID == id {
			return &r.Commands[i]
		}
	}
	return nil
}

func (r *Resource) eventByName(name string) *Event {
	for i := range r.Events {
		if r.Events[i].Name == name {
			return &r.Events[i]
		}
	}
	return nil
}

func (r *Resource) eventByID(id int) *Event {
	for i := range r.Events {
		if r.Events[i].ID == id {
			return &r.Events[i]
		}
	}
	return nil
}

// DynamicTable numbers a capability document as a device announced it (spec 2.5): resources in array order,
// commands and events numbered from 1 in the order their keys appear. Control answers the same table; the
// conformance server and `agentruntime connect` build it themselves.
func DynamicTable(capabilities []byte) (*Table, error) {
	var top struct {
		Resources []json.RawMessage `json:"resources"`
	}
	if err := json.Unmarshal(capabilities, &top); err != nil {
		return nil, fmt.Errorf("capability document: %w", err)
	}
	t := &Table{Mode: ModeDynamic}
	for i, rr := range top.Resources {
		var r map[string]json.RawMessage
		if err := json.Unmarshal(rr, &r); err != nil {
			return nil, err
		}
		var key string
		_ = json.Unmarshal(r["key"], &key)
		res := Resource{Index: i, Key: key, Commands: []Command{}, Events: []Event{}}
		cmds, err := objectKeys(r["commands"])
		if err != nil {
			return nil, err
		}
		for n, name := range cmds {
			res.Commands = append(res.Commands, Command{ID: n + 1, Name: name})
		}
		evs, err := objectKeys(r["events"])
		if err != nil {
			return nil, err
		}
		for n, name := range evs {
			res.Events = append(res.Events, Event{ID: n + 1, Name: name})
		}
		t.Resources = append(t.Resources, res)
	}
	return t, nil
}

func objectKeys(raw json.RawMessage) ([]string, error) {
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, fmt.Errorf("expected an object")
	}
	var keys []string
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		k, _ := tok.(string)
		keys = append(keys, k)
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return nil, err
		}
	}
	return keys, nil
}

// sortedFields returns fields ordered by number.
func sortedFields(fs []Field) []Field {
	out := append([]Field(nil), fs...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].N < out[j].N })
	return out
}
