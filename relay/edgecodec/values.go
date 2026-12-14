package edgecodec

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
)

// Values: args, results, event payloads and states. In dynamic mode they are CBOR maps with text keys converted
// generically. With a profile they are typed: a CBOR map keyed by field number, or the fixed positional encoding
// (spec 6.5 S2): fields in ascending number, big-endian, no keys, a presence bitmap (one bit per optional field, the
// first optional field in the lowest bit of the first byte) before them; strings and bytes as u8 length + bytes.

// parseJSONObject decodes a JSON object with numbers kept exact. Absent or null is an empty object.
func parseJSONObject(raw []byte) (map[string]any, error) {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || string(t) == "null" {
		return map[string]any{}, nil
	}
	dec := json.NewDecoder(bytes.NewReader(t))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("not a JSON object")
	}
	return m, nil
}

// --- generic (dynamic mode, any fields, map frames) ---

func writeGeneric(w *cborWriter, v any, depth int) error {
	if depth > maxDepth {
		return fmt.Errorf("value nested deeper than %d", maxDepth)
	}
	switch x := v.(type) {
	case nil:
		w.null()
	case bool:
		w.bool(x)
	case string:
		w.text(x)
	case json.Number:
		writeNumber(w, x)
	case float64:
		writeNumber(w, json.Number(strconv.FormatFloat(x, 'g', -1, 64)))
	case []any:
		w.array(len(x))
		for _, e := range x {
			if err := writeGeneric(w, e, depth+1); err != nil {
				return err
			}
		}
	case map[string]any:
		w.mapHead(len(x))
		for _, k := range sortedKeys(x) {
			w.text(k)
			if err := writeGeneric(w, x[k], depth+1); err != nil {
				return err
			}
		}
	case cborBytes:
		w.bytes(x)
	default:
		return fmt.Errorf("unsupported value %T", v)
	}
	return nil
}

func writeNumber(w *cborWriter, n json.Number) {
	if i, err := strconv.ParseInt(string(n), 10, 64); err == nil {
		w.int(i)
		return
	}
	if u, err := strconv.ParseUint(string(n), 10, 64); err == nil {
		w.uint(u)
		return
	}
	f, _ := strconv.ParseFloat(string(n), 64)
	w.float(f)
}

// jsonValue turns a decoded CBOR value into a JSON-ready value. Maps need text keys.
func jsonValue(v any, depth int) (any, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("value nested deeper than %d", maxDepth)
	}
	switch x := v.(type) {
	case nil, bool, string:
		return x, nil
	case uint64:
		return json.Number(strconv.FormatUint(x, 10)), nil
	case int64:
		return json.Number(strconv.FormatInt(x, 10)), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, fmt.Errorf("NaN and infinity have no JSON form")
		}
		return json.Number(strconv.FormatFloat(x, 'g', -1, 64)), nil
	case cborBytes:
		return base64.StdEncoding.EncodeToString(x), nil
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			j, err := jsonValue(e, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = j
		}
		return out, nil
	case cborMap:
		out := make(map[string]any, len(x))
		for _, kv := range x {
			k, ok := kv.Key.(string)
			if !ok {
				return nil, fmt.Errorf("a map with number keys needs a profile")
			}
			j, err := jsonValue(kv.Value, depth+1)
			if err != nil {
				return nil, err
			}
			out[k] = j
		}
		return out, nil
	}
	return nil, fmt.Errorf("unsupported value %T", v)
}

// --- typed (profile mode) ---

// ValueSpec says how one value (args, result, payload or state) is encoded in a session.
type ValueSpec struct {
	Typed    bool    // profile mode: the fields below apply
	Encoding string  // fixed or cbor (typed only)
	Fields   []Field // typed only
	Mixed    bool    // results: undeclared text keys are allowed beside field numbers (cbor only)
}

// EncodeValue turns a JSON object into the value bytes of a frame. An empty object in cbor mode gives no bytes.
func EncodeValue(spec ValueSpec, raw []byte) ([]byte, error) {
	obj, err := parseJSONObject(raw)
	if err != nil {
		return nil, err
	}
	if !spec.Typed {
		if len(obj) == 0 {
			return nil, nil
		}
		w := &cborWriter{}
		if err := writeGeneric(w, obj, 0); err != nil {
			return nil, err
		}
		return w.b, nil
	}
	if spec.Encoding == EncodingFixed {
		return encodeFixed(sortedFields(spec.Fields), obj)
	}
	if len(obj) == 0 {
		return nil, nil
	}
	w := &cborWriter{}
	if err := writeTypedMap(w, sortedFields(spec.Fields), obj, spec.Mixed, 0); err != nil {
		return nil, err
	}
	return w.b, nil
}

// DecodeValue turns value bytes back into a JSON object. No bytes is an empty object.
func DecodeValue(spec ValueSpec, b []byte) (json.RawMessage, error) {
	var obj map[string]any
	switch {
	case spec.Typed && spec.Encoding == EncodingFixed:
		var err error
		if obj, err = decodeFixed(sortedFields(spec.Fields), b); err != nil {
			return nil, err
		}
	case len(b) == 0:
		obj = map[string]any{}
	default:
		v, err := decodeCBOR(b)
		if err != nil {
			return nil, err
		}
		m, ok := v.(cborMap)
		if !ok {
			return nil, fmt.Errorf("a value must be a CBOR map")
		}
		if spec.Typed {
			if obj, err = readTypedMap(sortedFields(spec.Fields), m, spec.Mixed, 0); err != nil {
				return nil, err
			}
		} else {
			j, err := jsonValue(m, 0)
			if err != nil {
				return nil, err
			}
			obj = j.(map[string]any)
		}
	}
	return json.Marshal(obj)
}

func writeTypedMap(w *cborWriter, fields []Field, obj map[string]any, mixed bool, depth int) error {
	if depth > maxDepth {
		return fmt.Errorf("value nested deeper than %d", maxDepth)
	}
	byName := map[string]*Field{}
	for i := range fields {
		byName[fields[i].Name] = &fields[i]
	}
	extra := []string{}
	for _, k := range sortedKeys(obj) {
		if byName[k] == nil {
			if !mixed {
				return fmt.Errorf("%q is not a field", k)
			}
			extra = append(extra, k)
		}
	}
	n := len(extra)
	for _, f := range fields {
		if _, ok := obj[f.Name]; ok {
			n++
		} else if f.Required {
			return fmt.Errorf("required field %q is missing", f.Name)
		}
	}
	w.mapHead(n)
	for _, f := range fields {
		v, ok := obj[f.Name]
		if !ok {
			continue
		}
		w.uint(uint64(f.N))
		if err := writeTypedValue(w, f, v, depth+1); err != nil {
			return fmt.Errorf("%s: %w", f.Name, err)
		}
	}
	for _, k := range extra {
		w.text(k)
		if err := writeGeneric(w, obj[k], depth+1); err != nil {
			return err
		}
	}
	return nil
}

func writeTypedValue(w *cborWriter, f Field, v any, depth int) error {
	switch {
	case f.Type == "bool":
		b, ok := v.(bool)
		if !ok {
			return fmt.Errorf("must be a boolean")
		}
		w.bool(b)
	case isInt(f.Type) || isUint(f.Type):
		n, ok := v.(json.Number)
		if !ok {
			return fmt.Errorf("must be an integer")
		}
		if isUint(f.Type) {
			u, err := strconv.ParseUint(string(n), 10, 64)
			if err != nil || !fitsUint(f.Type, u) {
				return fmt.Errorf("must be an integer in the range of %s", f.Type)
			}
			w.uint(u)
		} else {
			i, err := strconv.ParseInt(string(n), 10, 64)
			if err != nil || !fitsInt(f.Type, i) {
				return fmt.Errorf("must be an integer in the range of %s", f.Type)
			}
			w.int(i)
		}
	case isFloat(f.Type):
		n, ok := v.(json.Number)
		if !ok {
			return fmt.Errorf("must be a number")
		}
		x, err := strconv.ParseFloat(string(n), 64)
		if err != nil {
			return fmt.Errorf("must be a number")
		}
		if f.Type == "float32" {
			w.b = append(w.b, 0xfa)
			w.b = binary.BigEndian.AppendUint32(w.b, math.Float32bits(float32(x)))
		} else {
			w.float(x)
		}
	case f.Type == "string":
		s, ok := v.(string)
		if !ok || (f.MaxLen != nil && len(s) > *f.MaxLen) {
			return fmt.Errorf("must be a string of at most %d bytes", maxLen(f))
		}
		w.text(s)
	case f.Type == "bytes":
		s, ok := v.(string)
		b, err := base64.StdEncoding.DecodeString(s)
		if !ok || err != nil || (f.MaxLen != nil && len(b) > *f.MaxLen) {
			return fmt.Errorf("must be base64 of at most %d bytes", maxLen(f))
		}
		w.bytes(b)
	case f.Type == "enum":
		idx, err := enumIndex(f, v)
		if err != nil {
			return err
		}
		w.uint(uint64(idx))
	case f.Type == "array":
		a, ok := v.([]any)
		if !ok || f.Items == nil || (f.MaxItems != nil && len(a) > *f.MaxItems) {
			return fmt.Errorf("must be an array of at most %d items", maxItems(f))
		}
		w.array(len(a))
		for _, e := range a {
			if err := writeTypedValue(w, *f.Items, e, depth+1); err != nil {
				return err
			}
		}
	case f.Type == "object":
		m, ok := v.(map[string]any)
		if !ok {
			return fmt.Errorf("must be an object")
		}
		return writeTypedMap(w, sortedFields(f.Fields), m, false, depth+1)
	default: // any
		return writeGeneric(w, v, depth+1)
	}
	return nil
}

func readTypedMap(fields []Field, m cborMap, mixed bool, depth int) (map[string]any, error) {
	byN := map[uint64]*Field{}
	for i := range fields {
		byN[uint64(fields[i].N)] = &fields[i]
	}
	out := map[string]any{}
	for _, kv := range m {
		switch k := kv.Key.(type) {
		case uint64:
			f := byN[k]
			if f == nil {
				return nil, fmt.Errorf("field %d is not in the profile", k)
			}
			v, err := readTypedValue(*f, kv.Value, depth+1)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", f.Name, err)
			}
			out[f.Name] = v
		case string:
			if !mixed {
				return nil, fmt.Errorf("text key %q in a typed value", k)
			}
			v, err := jsonValue(kv.Value, depth+1)
			if err != nil {
				return nil, err
			}
			out[k] = v
		}
	}
	for _, f := range fields {
		if _, ok := out[f.Name]; !ok && f.Required {
			return nil, fmt.Errorf("required field %q is missing", f.Name)
		}
	}
	return out, nil
}

func readTypedValue(f Field, v any, depth int) (any, error) {
	switch {
	case f.Type == "bool":
		b, ok := v.(bool)
		if !ok {
			return nil, fmt.Errorf("must be a boolean")
		}
		return b, nil
	case isInt(f.Type) || isUint(f.Type):
		switch x := v.(type) {
		case uint64:
			if (isUint(f.Type) && fitsUint(f.Type, x)) || (!isUint(f.Type) && x <= math.MaxInt64 && fitsInt(f.Type, int64(x))) {
				return json.Number(strconv.FormatUint(x, 10)), nil
			}
		case int64:
			if !isUint(f.Type) && fitsInt(f.Type, x) {
				return json.Number(strconv.FormatInt(x, 10)), nil
			}
		}
		return nil, fmt.Errorf("must be an integer in the range of %s", f.Type)
	case isFloat(f.Type):
		switch x := v.(type) {
		case float64:
			return jsonValue(x, depth)
		case uint64, int64:
			return jsonValue(x, depth)
		}
		return nil, fmt.Errorf("must be a number")
	case f.Type == "string":
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("must be text")
		}
		return s, nil
	case f.Type == "bytes":
		b, ok := v.(cborBytes)
		if !ok {
			return nil, fmt.Errorf("must be a byte string")
		}
		return base64.StdEncoding.EncodeToString(b), nil
	case f.Type == "enum":
		x, ok := v.(uint64)
		if !ok || x >= uint64(len(f.Values)) {
			return nil, fmt.Errorf("must be one of %d enum values", len(f.Values))
		}
		return f.Values[x], nil
	case f.Type == "array":
		a, ok := v.([]any)
		if !ok || f.Items == nil {
			return nil, fmt.Errorf("must be an array")
		}
		out := make([]any, len(a))
		for i, e := range a {
			j, err := readTypedValue(*f.Items, e, depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = j
		}
		return out, nil
	case f.Type == "object":
		m, ok := v.(cborMap)
		if !ok {
			return nil, fmt.Errorf("must be a map")
		}
		return readTypedMap(sortedFields(f.Fields), m, false, depth+1)
	default:
		return jsonValue(v, depth+1)
	}
}

// --- fixed positional ---

func encodeFixed(fields []Field, obj map[string]any) ([]byte, error) {
	known := map[string]bool{}
	var optional []Field
	for _, f := range fields {
		known[f.Name] = true
		if !f.Required {
			optional = append(optional, f)
		}
	}
	for k := range obj {
		if !known[k] {
			return nil, fmt.Errorf("%q is not a field", k)
		}
	}
	out := make([]byte, (len(optional)+7)/8)
	for i, f := range optional {
		if _, ok := obj[f.Name]; ok {
			out[i/8] |= 1 << (i % 8)
		}
	}
	for _, f := range fields {
		v, ok := obj[f.Name]
		if !ok {
			if f.Required {
				return nil, fmt.Errorf("required field %q is missing", f.Name)
			}
			continue
		}
		var err error
		if out, err = appendFixed(out, f, v); err != nil {
			return nil, fmt.Errorf("%s: %w", f.Name, err)
		}
	}
	return out, nil
}

func fixedWidth(t string) int {
	switch t {
	case "bool", "int8", "uint8", "enum":
		return 1
	case "int16", "uint16":
		return 2
	case "int32", "uint32", "float32":
		return 4
	case "int64", "uint64", "float64":
		return 8
	}
	return 0
}

func appendFixed(out []byte, f Field, v any) ([]byte, error) {
	switch {
	case f.Type == "bool":
		b, ok := v.(bool)
		if !ok {
			return nil, fmt.Errorf("must be a boolean")
		}
		if b {
			return append(out, 1), nil
		}
		return append(out, 0), nil
	case isInt(f.Type) || isUint(f.Type):
		n, ok := v.(json.Number)
		if !ok {
			return nil, fmt.Errorf("must be an integer")
		}
		var u uint64
		if isUint(f.Type) {
			x, err := strconv.ParseUint(string(n), 10, 64)
			if err != nil || !fitsUint(f.Type, x) {
				return nil, fmt.Errorf("must be an integer in the range of %s", f.Type)
			}
			u = x
		} else {
			x, err := strconv.ParseInt(string(n), 10, 64)
			if err != nil || !fitsInt(f.Type, x) {
				return nil, fmt.Errorf("must be an integer in the range of %s", f.Type)
			}
			u = uint64(x)
		}
		return appendUint(out, u, fixedWidth(f.Type)), nil
	case f.Type == "float32" || f.Type == "float64":
		n, ok := v.(json.Number)
		if !ok {
			return nil, fmt.Errorf("must be a number")
		}
		x, err := strconv.ParseFloat(string(n), 64)
		if err != nil {
			return nil, fmt.Errorf("must be a number")
		}
		if f.Type == "float32" {
			return binary.BigEndian.AppendUint32(out, math.Float32bits(float32(x))), nil
		}
		return binary.BigEndian.AppendUint64(out, math.Float64bits(x)), nil
	case f.Type == "enum":
		idx, err := enumIndex(f, v)
		if err != nil {
			return nil, err
		}
		return append(out, byte(idx)), nil
	case f.Type == "string" || f.Type == "bytes":
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("must be a string")
		}
		b := []byte(s)
		if f.Type == "bytes" {
			var err error
			if b, err = base64.StdEncoding.DecodeString(s); err != nil {
				return nil, fmt.Errorf("must be base64")
			}
		}
		if len(b) > 255 || (f.MaxLen != nil && len(b) > *f.MaxLen) {
			return nil, fmt.Errorf("at most %d bytes", maxLen(f))
		}
		return append(append(out, byte(len(b))), b...), nil
	}
	return nil, fmt.Errorf("type %s has no fixed encoding", f.Type)
}

func appendUint(out []byte, u uint64, width int) []byte {
	for i := width - 1; i >= 0; i-- {
		out = append(out, byte(u>>(8*i)))
	}
	return out
}

func decodeFixed(fields []Field, b []byte) (map[string]any, error) {
	var optional []Field
	for _, f := range fields {
		if !f.Required {
			optional = append(optional, f)
		}
	}
	nb := (len(optional) + 7) / 8
	if len(b) < nb {
		return nil, fmt.Errorf("fixed value shorter than its presence bitmap")
	}
	present := map[string]bool{}
	for i, f := range optional {
		present[f.Name] = b[i/8]&(1<<(i%8)) != 0
	}
	pos := nb
	out := map[string]any{}
	for _, f := range fields {
		if !f.Required && !present[f.Name] {
			continue
		}
		var v any
		switch {
		case f.Type == "string" || f.Type == "bytes":
			if pos >= len(b) || pos+1+int(b[pos]) > len(b) {
				return nil, fmt.Errorf("%s: fixed value too short", f.Name)
			}
			s := b[pos+1 : pos+1+int(b[pos])]
			pos += 1 + int(b[pos])
			if f.Type == "bytes" {
				v = base64.StdEncoding.EncodeToString(s)
			} else {
				v = string(s)
			}
		default:
			w := fixedWidth(f.Type)
			if w == 0 || pos+w > len(b) {
				return nil, fmt.Errorf("%s: fixed value too short", f.Name)
			}
			var u uint64
			for i := 0; i < w; i++ {
				u = u<<8 | uint64(b[pos+i])
			}
			pos += w
			switch {
			case f.Type == "bool":
				if u > 1 {
					return nil, fmt.Errorf("%s: a boolean is 0 or 1", f.Name)
				}
				v = u == 1
			case f.Type == "enum":
				if u >= uint64(len(f.Values)) {
					return nil, fmt.Errorf("%s: enum index out of range", f.Name)
				}
				v = f.Values[u]
			case f.Type == "float32":
				v = json.Number(strconv.FormatFloat(float64(math.Float32frombits(uint32(u))), 'g', -1, 32))
			case f.Type == "float64":
				v = json.Number(strconv.FormatFloat(math.Float64frombits(u), 'g', -1, 64))
			case isUint(f.Type):
				v = json.Number(strconv.FormatUint(u, 10))
			default: // signed: sign-extend from the width
				shift := 64 - 8*w
				v = json.Number(strconv.FormatInt(int64(u<<shift)>>shift, 10))
			}
		}
		out[f.Name] = v
	}
	if pos != len(b) {
		return nil, fmt.Errorf("fixed value has %d extra bytes", len(b)-pos)
	}
	return out, nil
}

// --- helpers ---

func isInt(t string) bool {
	return t == "int" || t == "int8" || t == "int16" || t == "int32" || t == "int64"
}
func isUint(t string) bool {
	return t == "uint" || t == "uint8" || t == "uint16" || t == "uint32" || t == "uint64"
}
func isFloat(t string) bool { return t == "float" || t == "float32" || t == "float64" }

func fitsInt(t string, v int64) bool {
	switch t {
	case "int8":
		return v >= math.MinInt8 && v <= math.MaxInt8
	case "int16":
		return v >= math.MinInt16 && v <= math.MaxInt16
	case "int32":
		return v >= math.MinInt32 && v <= math.MaxInt32
	}
	return true
}

func fitsUint(t string, v uint64) bool {
	switch t {
	case "uint8":
		return v <= math.MaxUint8
	case "uint16":
		return v <= math.MaxUint16
	case "uint32":
		return v <= math.MaxUint32
	}
	return true
}

func enumIndex(f Field, v any) (int, error) {
	s, ok := v.(string)
	if ok {
		for i, val := range f.Values {
			if val == s {
				return i, nil
			}
		}
	}
	return 0, fmt.Errorf("must be one of %v", f.Values)
}

func maxLen(f Field) int {
	if f.MaxLen != nil {
		return *f.MaxLen
	}
	return 64
}

func maxItems(f Field) int {
	if f.MaxItems != nil {
		return *f.MaxItems
	}
	return 1024
}
