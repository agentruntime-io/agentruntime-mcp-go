package edgecodec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
)

// The CBOR subset of the compact codec (spec 2.3, RFC 8949): definite lengths only, no tags, simple values false,
// true and null, half/single/double floats, nesting at most maxDepth, map keys all unsigned integers or all text
// (results may mix them), no duplicate keys.

const maxDepth = 16

var errCBOR = errors.New("invalid CBOR")

// cborKV is one map entry; Key is uint64 or string.
type cborKV struct {
	Key   any
	Value any
}

// cborMap keeps a decoded map's entries in order.
type cborMap []cborKV

// cborBytes marks a byte string (distinct from text).
type cborBytes []byte

// --- writer ---

type cborWriter struct{ b []byte }

func (w *cborWriter) head(major byte, n uint64) {
	switch {
	case n < 24:
		w.b = append(w.b, major<<5|byte(n))
	case n <= math.MaxUint8:
		w.b = append(w.b, major<<5|24, byte(n))
	case n <= math.MaxUint16:
		w.b = append(w.b, major<<5|25)
		w.b = binary.BigEndian.AppendUint16(w.b, uint16(n))
	case n <= math.MaxUint32:
		w.b = append(w.b, major<<5|26)
		w.b = binary.BigEndian.AppendUint32(w.b, uint32(n))
	default:
		w.b = append(w.b, major<<5|27)
		w.b = binary.BigEndian.AppendUint64(w.b, n)
	}
}

func (w *cborWriter) uint(n uint64) { w.head(0, n) }

func (w *cborWriter) int(n int64) {
	if n >= 0 {
		w.head(0, uint64(n))
	} else {
		w.head(1, uint64(-1-n))
	}
}

func (w *cborWriter) bytes(b []byte) { w.head(2, uint64(len(b))); w.b = append(w.b, b...) }
func (w *cborWriter) text(s string)  { w.head(3, uint64(len(s))); w.b = append(w.b, s...) }
func (w *cborWriter) array(n int)    { w.head(4, uint64(n)) }
func (w *cborWriter) mapHead(n int)  { w.head(5, uint64(n)) }

func (w *cborWriter) bool(v bool) {
	if v {
		w.b = append(w.b, 0xf5)
	} else {
		w.b = append(w.b, 0xf4)
	}
}

func (w *cborWriter) null() { w.b = append(w.b, 0xf6) }

// float writes the shortest of single or double precision that holds f exactly (half precision is decoded, not
// written).
func (w *cborWriter) float(f float64) {
	if f32 := float32(f); float64(f32) == f || math.IsNaN(f) {
		w.b = append(w.b, 0xfa)
		w.b = binary.BigEndian.AppendUint32(w.b, math.Float32bits(f32))
		return
	}
	w.b = append(w.b, 0xfb)
	w.b = binary.BigEndian.AppendUint64(w.b, math.Float64bits(f))
}

// --- reader ---

type cborReader struct {
	b   []byte
	pos int
}

func (r *cborReader) done() bool { return r.pos >= len(r.b) }

func (r *cborReader) byte() (byte, error) {
	if r.pos >= len(r.b) {
		return 0, errCBOR
	}
	c := r.b[r.pos]
	r.pos++
	return c, nil
}

func (r *cborReader) take(n uint64) ([]byte, error) {
	if n > uint64(len(r.b)-r.pos) {
		return nil, errCBOR
	}
	out := r.b[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return out, nil
}

// head reads an item head: major type, additional info and argument.
func (r *cborReader) head() (major, info byte, arg uint64, err error) {
	c, err := r.byte()
	if err != nil {
		return 0, 0, 0, err
	}
	major, info = c>>5, c&0x1f
	switch {
	case info < 24:
		arg = uint64(info)
	case info == 24:
		b, e := r.take(1)
		if e != nil {
			return 0, 0, 0, e
		}
		arg = uint64(b[0])
	case info == 25:
		b, e := r.take(2)
		if e != nil {
			return 0, 0, 0, e
		}
		arg = uint64(binary.BigEndian.Uint16(b))
	case info == 26:
		b, e := r.take(4)
		if e != nil {
			return 0, 0, 0, e
		}
		arg = uint64(binary.BigEndian.Uint32(b))
	case info == 27:
		b, e := r.take(8)
		if e != nil {
			return 0, 0, 0, e
		}
		arg = binary.BigEndian.Uint64(b)
	default:
		return 0, 0, 0, fmt.Errorf("%w: indefinite lengths are not allowed", errCBOR)
	}
	return major, info, arg, nil
}

// value reads one item: uint64, int64 (negative), cborBytes, string, []any, cborMap, bool, nil or float64.
func (r *cborReader) value(depth int) (any, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("%w: nested deeper than %d", errCBOR, maxDepth)
	}
	major, info, arg, err := r.head()
	if err != nil {
		return nil, err
	}
	switch major {
	case 0:
		return arg, nil
	case 1:
		if arg > math.MaxInt64 {
			return nil, fmt.Errorf("%w: negative integer out of range", errCBOR)
		}
		return -1 - int64(arg), nil
	case 2:
		b, err := r.take(arg)
		return cborBytes(append([]byte(nil), b...)), err
	case 3:
		b, err := r.take(arg)
		return string(b), err
	case 4:
		if arg > uint64(len(r.b)) {
			return nil, errCBOR
		}
		out := make([]any, 0, arg)
		for i := uint64(0); i < arg; i++ {
			v, err := r.value(depth + 1)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case 5:
		if arg > uint64(len(r.b)) {
			return nil, errCBOR
		}
		out := make(cborMap, 0, arg)
		seen := map[any]bool{}
		for i := uint64(0); i < arg; i++ {
			k, err := r.value(depth + 1)
			if err != nil {
				return nil, err
			}
			switch k.(type) {
			case uint64, string:
			default:
				return nil, fmt.Errorf("%w: map keys must be unsigned integers or text", errCBOR)
			}
			if seen[k] {
				return nil, fmt.Errorf("%w: duplicate map key", errCBOR)
			}
			seen[k] = true
			v, err := r.value(depth + 1)
			if err != nil {
				return nil, err
			}
			out = append(out, cborKV{Key: k, Value: v})
		}
		return out, nil
	case 6:
		return nil, fmt.Errorf("%w: tags are not allowed", errCBOR)
	default: // 7
		switch info {
		case 20:
			return false, nil
		case 21:
			return true, nil
		case 22:
			return nil, nil
		case 25:
			return halfToFloat(uint16(arg)), nil
		case 26:
			return float64(math.Float32frombits(uint32(arg))), nil
		case 27:
			return math.Float64frombits(arg), nil
		}
		return nil, fmt.Errorf("%w: simple value %d is not allowed", errCBOR, info)
	}
}

func halfToFloat(h uint16) float64 {
	sign := 1.0
	if h&0x8000 != 0 {
		sign = -1
	}
	exp := int(h>>10) & 0x1f
	frac := float64(h & 0x3ff)
	switch exp {
	case 0:
		return sign * frac * math.Pow(2, -24)
	case 31:
		if frac == 0 {
			return sign * math.Inf(1)
		}
		return math.NaN()
	}
	return sign * (1 + frac/1024) * math.Pow(2, float64(exp-15))
}

// decodeCBOR reads exactly one item from b.
func decodeCBOR(b []byte) (any, error) {
	r := &cborReader{b: b}
	v, err := r.value(0)
	if err != nil {
		return nil, err
	}
	if !r.done() {
		return nil, fmt.Errorf("%w: trailing bytes", errCBOR)
	}
	return v, nil
}

// sortedKeys returns a JSON object's keys sorted (CBOR maps with text keys are written in this order, so the bytes
// are deterministic).
func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
