package edgecodec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// MaxBody is the largest body of a device frame (spec 3.1); MCP frames may use the extended length.
const MaxBody = 0xFFFE

// ErrFrame is a frame the codec cannot read or write; the relay answers invalid_frame.
var ErrFrame = errors.New("edgecodec: invalid frame")

// ErrFraming marks a frame whose header is wrong (a length that does not match, or an extended length on a frame
// that may not use it). It is also an ErrFrame; the relay closes the connection on it (compact protocol spec 3.1).
var ErrFraming = errors.New("edgecodec: bad frame header")

func frameErr(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrFrame, fmt.Sprintf(format, args...))
}

func framingErr(format string, args ...any) error {
	return fmt.Errorf("%w: %w: %s", ErrFrame, ErrFraming, fmt.Sprintf(format, args...))
}

// Header writes a frame header for body: op, u16 length, or 0xFFFF + u32 for an MCP frame over MaxBody.
func Header(op byte, n int) ([]byte, error) {
	if n <= MaxBody {
		return []byte{op, byte(n >> 8), byte(n)}, nil
	}
	if op != OpMCPRequest && op != OpMCPResponse {
		return nil, frameErr("%s body of %d bytes is over %d", opNames[op], n, MaxBody)
	}
	h := []byte{op, 0xFF, 0xFF}
	return binary.BigEndian.AppendUint32(h, uint32(n)), nil
}

// Split reads one frame from b (a WebSocket message or an MQTT payload: exactly one frame).
func Split(b []byte) (op byte, body []byte, err error) {
	if len(b) < 3 {
		return 0, nil, framingErr("shorter than the 3-byte header")
	}
	op, n, hl := b[0], int(binary.BigEndian.Uint16(b[1:3])), 3
	if n == 0xFFFF {
		if op != OpMCPRequest && op != OpMCPResponse {
			return 0, nil, framingErr("extended length on a %s frame", opNames[op])
		}
		if len(b) < 7 {
			return 0, nil, framingErr("short extended header")
		}
		n, hl = int(binary.BigEndian.Uint32(b[3:7])), 7
	}
	if len(b)-hl != n {
		return 0, nil, framingErr("length %d does not match the %d bytes that follow", n, len(b)-hl)
	}
	return op, b[hl:], nil
}

// ReadFrame reads one frame from a stream (raw TLS, spec 11), refusing bodies over max.
func ReadFrame(r io.Reader, max int) ([]byte, error) {
	h := make([]byte, 3)
	if _, err := io.ReadFull(r, h); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint16(h[1:3]))
	if n == 0xFFFF {
		ext := make([]byte, 4)
		if _, err := io.ReadFull(r, ext); err != nil {
			return nil, err
		}
		h = append(h, ext...)
		n = int(binary.BigEndian.Uint32(ext))
	}
	if n > max {
		return nil, frameErr("frame of %d bytes is over %d", n, max)
	}
	out := make([]byte, len(h)+n)
	copy(out, h)
	if _, err := io.ReadFull(r, out[len(h):]); err != nil {
		return nil, err
	}
	return out, nil
}

// Opcode is the opcode of a compact frame, 0 when b is too short.
func Opcode(b []byte) byte {
	if len(b) == 0 {
		return 0
	}
	return b[0]
}

// CommandKey is the 8-byte key that names a command on the device (spec 3.2): the first 8 bytes of SHA-256 of its
// id.
func CommandKey(id string) [8]byte {
	sum := sha256.Sum256([]byte(id))
	var k [8]byte
	copy(k[:], sum[:8])
	return k
}

// --- session ---

const seqMemory = 512

type cmdRef struct {
	ID       string
	Res, Cmd int
}

// Session is one connection's codec state. It is safe for concurrent use.
type Session struct {
	mu       sync.Mutex
	table    *Table
	gen      uint32
	boot     uint32
	bySeq    map[uint32]cmdRef
	seqOrder []uint32
	byID     map[string]uint32
}

// NewSession starts a session; SetTable gives it the numbering once known.
func NewSession() *Session {
	return &Session{bySeq: map[uint32]cmdRef{}, byID: map[string]uint32{}}
}

// SetTable sets the session's numbering (the announce answer's wire table, or DynamicTable of the hello).
func (s *Session) SetTable(t *Table) {
	s.mu.Lock()
	s.table = t
	s.mu.Unlock()
}

// Table is the session's numbering (nil before SetTable).
func (s *Session) Table() *Table {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.table
}

// SetGeneration and SetBoot set the session's own record identity (also learned from welcome and hello).
func (s *Session) SetGeneration(g uint32) { s.mu.Lock(); s.gen = g; s.mu.Unlock() }
func (s *Session) SetBoot(b uint32)       { s.mu.Lock(); s.boot = b; s.mu.Unlock() }

func (s *Session) remember(seq uint32, ref cmdRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.bySeq[seq]; ok {
		if ref.Res < 0 {
			ref.Res, ref.Cmd = old.Res, old.Cmd
		}
	} else {
		s.seqOrder = append(s.seqOrder, seq)
		if len(s.seqOrder) > seqMemory {
			gone := s.seqOrder[0]
			if r, ok := s.bySeq[gone]; ok && s.byID[r.ID] == gone {
				delete(s.byID, r.ID)
			}
			delete(s.bySeq, gone)
			s.seqOrder = s.seqOrder[1:]
		}
	}
	s.bySeq[seq] = ref
	if ref.ID != "" {
		s.byID[ref.ID] = seq
	}
}

func (s *Session) refBySeq(seq uint32) (cmdRef, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.bySeq[seq]
	return r, ok
}

func (s *Session) seqByID(id string) (uint32, cmdRef, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seq, ok := s.byID[id]
	if !ok {
		return 0, cmdRef{}, false
	}
	return seq, s.bySeq[seq], true
}

func (s *Session) ident() (*Table, uint32, uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.table, s.gen, s.boot
}

// --- JSON helpers ---

type jframe map[string]json.RawMessage

func (m jframe) str(k string) string {
	var s string
	_ = json.Unmarshal(m[k], &s)
	return s
}

func (m jframe) has(k string) bool {
	t := bytes.TrimSpace(m[k])
	return len(t) > 0 && string(t) != "null"
}

func (m jframe) int(k string) (int64, bool) {
	if !m.has(k) {
		return 0, false
	}
	var n json.Number
	if json.Unmarshal(m[k], &n) != nil {
		return 0, false
	}
	i, err := n.Int64()
	if err != nil {
		u, uerr := strconv.ParseUint(string(n), 10, 64)
		if uerr != nil || u > math.MaxInt64 {
			return 0, false
		}
		i = int64(u)
	}
	return i, true
}

func (m jframe) bool(k string) bool {
	var b bool
	_ = json.Unmarshal(m[k], &b)
	return b
}

func u32(v int64) uint32 {
	if v < 0 {
		return 0
	}
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}

func u16(v int64) uint16 {
	if v < 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}

func u8(v int64) byte {
	if v < 0 {
		return 0
	}
	if v > 255 {
		return 255
	}
	return byte(v)
}

type body struct{ b []byte }

func (w *body) u8(v byte)    { w.b = append(w.b, v) }
func (w *body) u16(v uint16) { w.b = binary.BigEndian.AppendUint16(w.b, v) }
func (w *body) u32(v uint32) { w.b = binary.BigEndian.AppendUint32(w.b, v) }
func (w *body) u64(v uint64) { w.b = binary.BigEndian.AppendUint64(w.b, v) }
func (w *body) raw(b []byte) { w.b = append(w.b, b...) }
func (w *body) str8(s string) {
	if len(s) > 255 {
		s = s[:255]
	}
	w.b = append(append(w.b, byte(len(s))), s...)
}

type reader struct {
	b   []byte
	pos int
	err error
}

func (r *reader) need(n int) bool {
	if r.err != nil {
		return false
	}
	if r.pos+n > len(r.b) {
		r.err = frameErr("body too short")
		return false
	}
	return true
}

func (r *reader) u8() byte {
	if !r.need(1) {
		return 0
	}
	v := r.b[r.pos]
	r.pos++
	return v
}

func (r *reader) u16() uint16 {
	if !r.need(2) {
		return 0
	}
	v := binary.BigEndian.Uint16(r.b[r.pos:])
	r.pos += 2
	return v
}

func (r *reader) u32() uint32 {
	if !r.need(4) {
		return 0
	}
	v := binary.BigEndian.Uint32(r.b[r.pos:])
	r.pos += 4
	return v
}

func (r *reader) u64() uint64 {
	if !r.need(8) {
		return 0
	}
	v := binary.BigEndian.Uint64(r.b[r.pos:])
	r.pos += 8
	return v
}

func (r *reader) bytes(n int) []byte {
	if !r.need(n) {
		return nil
	}
	v := r.b[r.pos : r.pos+n]
	r.pos += n
	return v
}

func (r *reader) str8() string { return string(r.bytes(int(r.u8()))) }
func (r *reader) rest() []byte {
	if r.err != nil {
		return nil
	}
	v := r.b[r.pos:]
	r.pos = len(r.b)
	return v
}

func (r *reader) end() error {
	if r.err != nil {
		return r.err
	}
	if r.pos != len(r.b) {
		return frameErr("%d extra bytes", len(r.b)-r.pos)
	}
	return nil
}

func frame(op byte, b []byte) ([]byte, error) {
	h, err := Header(op, len(b))
	if err != nil {
		return nil, err
	}
	return append(h, b...), nil
}

func out(typ string, fields map[string]any) ([]byte, error) {
	fields["v"] = 2
	fields["type"] = typ
	return json.Marshal(fields)
}

// --- record ids ---

func parseRecordID(id string) (gen, boot, hseq uint32, ok bool) {
	parts := strings.Split(id, ".")
	if len(parts) != 3 {
		return 0, 0, 0, false
	}
	var v [3]uint64
	for i, p := range parts {
		n, err := strconv.ParseUint(p, 10, 32)
		if err != nil {
			return 0, 0, 0, false
		}
		v[i] = n
	}
	return uint32(v[0]), uint32(v[1]), uint32(v[2]), true
}

func recordID(gen, boot, hseq uint32) string {
	return strconv.FormatUint(uint64(gen), 10) + "." + strconv.FormatUint(uint64(boot), 10) + "." + strconv.FormatUint(uint64(hseq), 10)
}

// writeRID writes a record id: hseq, preceded by generation and boot when they are not the session's (sets flag
// bit0 in *flags).
func writeRID(w *body, flags *byte, id string, sgen, sboot uint32) error {
	g, b, h, ok := parseRecordID(id)
	if !ok {
		return frameErr("record id %q is not <generation>.<boot>.<hseq>", id)
	}
	if g != sgen || b != sboot {
		*flags |= 1
		w.u32(g)
		w.u32(b)
	}
	w.u32(h)
	return nil
}

func readRID(r *reader, flags byte, sgen, sboot uint32) string {
	g, b := sgen, sboot
	if flags&1 != 0 {
		g, b = r.u32(), r.u32()
	}
	return recordID(g, b, r.u32())
}

// time fields of records (spec 3.5.6): bit2 age_ms, bit3 ts, bit4 time unknown; neither = age 0.
func writeTime(w *body, flags *byte, m jframe) {
	if ts, ok := m.int("ts"); ok {
		*flags |= 1 << 3
		w.u64(uint64(ts))
		return
	}
	if age, ok := m.int("age_ms"); ok {
		if age > 0 {
			*flags |= 1 << 2
			w.u32(u32(age))
		}
		return
	}
	*flags |= 1 << 4
}

func readTime(r *reader, flags byte, o map[string]any) {
	switch {
	case flags&(1<<3) != 0:
		o["ts"] = r.u64()
	case flags&(1<<2) != 0:
		o["age_ms"] = r.u32()
	case flags&(1<<4) != 0:
	default:
		o["age_ms"] = 0
	}
}

// --- value specs from the table ---

func argsSpec(t *Table, c *Command) ValueSpec {
	if t.typed() && c != nil {
		return ValueSpec{Typed: true, Encoding: orCBOR(c.ArgsEncoding), Fields: c.Args}
	}
	return ValueSpec{}
}

func resultSpec(t *Table, c *Command) ValueSpec {
	if t.typed() && c != nil {
		enc := orCBOR(c.ResultEncoding)
		return ValueSpec{Typed: true, Encoding: enc, Fields: c.Result, Mixed: enc == EncodingCBOR}
	}
	return ValueSpec{}
}

func eventSpec(t *Table, e *Event) ValueSpec {
	if t.typed() && e != nil {
		return ValueSpec{Typed: true, Encoding: orCBOR(e.Encoding), Fields: e.Fields}
	}
	return ValueSpec{}
}

func stateSpec(t *Table, r *Resource) ValueSpec {
	if t.typed() && r != nil && len(r.State) > 0 {
		return ValueSpec{Typed: true, Encoding: orCBOR(r.StateEncoding), Fields: r.State}
	}
	return ValueSpec{}
}

func orCBOR(enc string) string {
	if enc == EncodingFixed {
		return EncodingFixed
	}
	return EncodingCBOR
}

// --- Encode: JSON v2 frame -> compact frames ---

// Encode turns one protocol v2 JSON frame into compact frames: usually one, several for an event_ack whose ids span
// more than one (generation, boot).
func (s *Session) Encode(js []byte) ([][]byte, error) {
	var m jframe
	if err := json.Unmarshal(js, &m); err != nil || m == nil {
		return nil, frameErr("not a JSON object")
	}
	typ := m.str("type")
	op, ok := opByName[typ]
	if !ok {
		return nil, frameErr("frame type %q has no opcode", typ)
	}
	if typ == "event_ack" {
		return s.encodeEventAck(m)
	}
	var b []byte
	var err error
	switch {
	case mapFrames[op]:
		b, err = encodeMapFrame(op, js)
	default:
		b, err = s.encodeBody(op, m)
	}
	if err != nil {
		return nil, err
	}
	f, err := frame(op, b)
	if err != nil {
		return nil, err
	}
	return [][]byte{f}, nil
}

func (s *Session) encodeBody(op byte, m jframe) ([]byte, error) {
	t, sgen, sboot := s.ident()
	w := &body{}
	switch op {
	case OpPing, OpPong:
	case OpHello:
		return s.encodeHello(m)
	case OpWelcome:
		return s.encodeWelcome(m, t)
	case OpClose:
		w.u8(closeCode(m.str("reason")))
		if after, ok := m.int("reconnect_after_ms"); ok && after > 0 {
			w.u8(1)
			w.u32(u32(after))
		} else {
			w.u8(0)
		}
	case OpError:
		return s.encodeError(m, sgen, sboot)
	case OpSleep:
		forS, _ := m.int("for_s")
		w.u32(u32(forS))
	case OpHealth:
		st, err := storageArray(m["storage"])
		if err != nil {
			return nil, err
		}
		w.raw(st)
	case OpCommand:
		return s.encodeCommand(m, t)
	case OpAck:
		return s.encodeAck(m, t)
	case OpStage:
		seq, _, ok := s.seqByID(m.str("id"))
		if !ok {
			return nil, frameErr("stage for command %q, which this session did not receive", m.str("id"))
		}
		code, ok := codeOf(stageNames, m.str("stage"))
		if !ok {
			return nil, frameErr("stage %q", m.str("stage"))
		}
		w.u32(seq)
		w.u8(code)
	case OpOutcome:
		return s.encodeOutcome(m, t)
	case OpRecheck:
		var items []recheckItem
		if err := json.Unmarshal(m["items"], &items); err != nil {
			return nil, frameErr("recheck items")
		}
		var flags byte
		if m.bool("more") {
			flags = 1
		}
		w.u8(flags)
		if err := s.writeRecheck(w, items); err != nil {
			return nil, err
		}
	case OpJournalAck:
		var seqs []int64
		if err := json.Unmarshal(m["seqs"], &seqs); err != nil || len(seqs) > 255 {
			return nil, frameErr("journal_ack seqs (at most 255)")
		}
		w.u8(byte(len(seqs)))
		for _, q := range seqs {
			w.u32(u32(q))
		}
	case OpEvent:
		return s.encodeEvent(m, t, sgen, sboot)
	case OpEventsDropped:
		return s.encodeDropped(m, t, sgen, sboot)
	case OpState:
		return s.encodeState(m, t, sgen, sboot)
	case OpDesired:
		r := t.resourceByKey(m.str("resource"))
		if r == nil {
			return nil, frameErr("desired for resource %q, which is not in the session's numbering", m.str("resource"))
		}
		v, err := EncodeValue(stateSpec(t, r), m["state"])
		if err != nil {
			return nil, frameErr("desired state: %v", err)
		}
		w.u8(byte(r.Index))
		w.raw(v)
	case OpAuth:
		w.str8(m.str("key"))
	default:
		return nil, frameErr("no layout for %s", opNames[op])
	}
	return w.b, nil
}

type recheckItem struct {
	ID         string `json:"id"`
	Seq        int64  `json:"seq"`
	Generation int64  `json:"generation"`
	Boot       int64  `json:"boot"`
	Tracking   string `json:"tracking"`
}

func (s *Session) writeRecheck(w *body, items []recheckItem) error {
	if len(items) > 255 {
		return frameErr("at most 255 recheck items per frame")
	}
	w.u8(byte(len(items)))
	for _, it := range items {
		k := CommandKey(it.ID)
		tr, _ := codeOf(trackingNames, it.Tracking)
		w.u32(u32(it.Seq))
		w.u32(u32(it.Generation))
		w.u32(u32(it.Boot))
		w.raw(k[:])
		w.u8(tr)
		s.remember(u32(it.Seq), cmdRef{ID: it.ID, Res: -1, Cmd: -1})
	}
	return nil
}

func (s *Session) encodeHello(m jframe) ([]byte, error) {
	var dev map[string]json.RawMessage
	if m.has("device") {
		if err := json.Unmarshal(m["device"], &dev); err != nil {
			return nil, frameErr("hello device")
		}
	}
	d := jframe(dev)
	var features []string
	_ = json.Unmarshal(d["features"], &features)
	has := func(f string) bool {
		for _, x := range features {
			if x == f {
				return true
			}
		}
		return false
	}
	var flags byte
	if m.has("profile") {
		flags |= 1
	}
	if m.has("capabilities") {
		flags |= 2
	}
	if has("journal") {
		flags |= 4
	}
	if has("outbox") {
		flags |= 8
	}
	if has("rekey") {
		flags |= 16
	}
	if has("ota") {
		flags |= 32
	}
	var limits jframe
	_ = json.Unmarshal(m["limits"], &limits)
	mcp, hasMCP := limits.int("mcp_frame_bytes")
	if hasMCP {
		flags |= 128
	}
	if flags&3 == 3 || flags&3 == 0 {
		return nil, frameErr("a hello carries a profile or capabilities")
	}
	hb, _ := m.int("heartbeat_s")
	maxRx, _ := m.int("max_rx")
	boot, _ := d.int("boot")
	gen, _ := d.int("generation")
	s.SetBoot(u32(boot))
	w := &body{}
	w.u8(CodecVersion)
	w.u8(flags)
	w.u16(u16(hb))
	w.u16(u16(maxRx))
	w.u32(u32(boot))
	w.u32(u32(gen))
	if flags&1 != 0 {
		var p jframe
		_ = json.Unmarshal(m["profile"], &p)
		num, _ := p.int("number")
		ver, _ := p.int("version")
		h, err := hex.DecodeString(p.str("hash"))
		if err != nil || len(h) != 8 {
			return nil, frameErr("profile hash must be 16 hex characters")
		}
		w.u32(u32(num))
		w.u16(u16(ver))
		w.raw(h)
	}
	tail := map[uint64]any{}
	if fw := m.str("fw"); fw != "" {
		tail[1] = fw
	}
	if lib := d.str("lib"); lib != "" {
		tail[2] = lib
	}
	if d.has("journal") {
		var j jframe
		_ = json.Unmarshal(d["journal"], &j)
		id, err := strconv.ParseUint(j.str("id"), 16, 32)
		slots, _ := j.int("slots")
		if err != nil {
			return nil, frameErr("device.journal.id must be 8 hex characters")
		}
		tail[3] = []any{id, uint64(slots)}
	}
	if d.has("outbox") {
		var o jframe
		_ = json.Unmarshal(d["outbox"], &o)
		ram, _ := o.int("ram")
		pers, _ := o.int("persistent")
		tail[4] = []any{uint64(ram), uint64(pers)}
	}
	if d.has("storage") {
		st, err := storageValues(d["storage"])
		if err != nil {
			return nil, err
		}
		tail[5] = st
	}
	if hw := d.str("hardware_id"); hw != "" {
		tail[6] = hw
	}
	if m.has("ota") {
		v, err := genericValue(m["ota"])
		if err != nil {
			return nil, err
		}
		tail[7] = v
	}
	if m.has("capabilities") {
		var c bytes.Buffer
		if err := json.Compact(&c, m["capabilities"]); err != nil {
			return nil, frameErr("capabilities: %v", err)
		}
		tail[8] = c.String()
	}
	if hasMCP {
		tail[9] = uint64(mcp)
	}
	extra := []any{}
	for _, f := range features {
		if f != "journal" && f != "outbox" && f != "rekey" && f != "ota" {
			extra = append(extra, f)
		}
	}
	if len(extra) > 0 {
		tail[10] = extra
	}
	if d.has("ota") {
		v, err := genericValue(d["ota"])
		if err != nil {
			return nil, err
		}
		tail[11] = v
	}
	other := map[string]any{}
	for k, raw := range dev {
		switch k {
		case "lib", "features", "boot", "generation", "journal", "outbox", "storage", "hardware_id", "ota":
			continue
		}
		v, err := genericValue(raw)
		if err != nil {
			return nil, err
		}
		other[k] = v
	}
	if len(other) > 0 {
		tail[12] = other
	}
	cw := &cborWriter{}
	if err := writeIntMap(cw, tail); err != nil {
		return nil, err
	}
	w.raw(cw.b)
	return w.b, nil
}

func genericValue(raw json.RawMessage) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, frameErr("%v", err)
	}
	return v, nil
}

// writeIntMap writes a map with unsigned integer keys in ascending order; values are uint64, string, []any (of
// those) or JSON values.
func writeIntMap(w *cborWriter, m map[uint64]any) error {
	keys := make([]uint64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	w.mapHead(len(keys))
	for _, k := range keys {
		w.uint(k)
		if err := writeTailValue(w, m[k]); err != nil {
			return err
		}
	}
	return nil
}

func writeTailValue(w *cborWriter, v any) error {
	switch x := v.(type) {
	case uint64:
		w.uint(x)
	case []any:
		w.array(len(x))
		for _, e := range x {
			if err := writeTailValue(w, e); err != nil {
				return err
			}
		}
	default:
		return writeGeneric(w, v, 0)
	}
	return nil
}

// storage block <-> positional array (spec 3.5.1).
type storageBlock struct {
	Persistent bool `json:"persistent"`
	Journal    *struct {
		Slots, Free, Blocked int64
		Evicted              int64 `json:"evicted_unretired"`
	} `json:"journal,omitempty"`
	Outbox struct {
		RAM        [2]int64 `json:"ram"`
		Persistent [2]int64 `json:"persistent"`
	} `json:"outbox"`
	Budget *struct {
		Left    int64 `json:"left"`
		PerHour int64 `json:"per_hour"`
	} `json:"budget,omitempty"`
	Oldest    int64    `json:"oldest_undelivered_s"`
	Dropped   int64    `json:"dropped_total"`
	Fallbacks int64    `json:"fallbacks_total"`
	Failures  int64    `json:"write_failures"`
	Degraded  []string `json:"degraded"`
}

func storageValues(raw json.RawMessage) ([]any, error) {
	var st storageBlock
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, frameErr("storage block: %v", err)
	}
	var bits uint64
	for _, d := range st.Degraded {
		for i, n := range degradedBits {
			if n == d {
				bits |= 1 << i
			}
		}
	}
	var js, jf, jb, je, bl, bp int64
	if st.Journal != nil {
		js, jf, jb, je = st.Journal.Slots, st.Journal.Free, st.Journal.Blocked, st.Journal.Evicted
	}
	if st.Budget != nil {
		bl, bp = st.Budget.Left, st.Budget.PerHour
	}
	vals := []int64{js, jf, jb, je, st.Outbox.RAM[0], st.Outbox.RAM[1], st.Outbox.Persistent[0], st.Outbox.Persistent[1],
		bl, bp, st.Oldest, st.Dropped, st.Fallbacks, st.Failures}
	out := []any{st.Persistent}
	for _, v := range vals {
		if v < 0 {
			v = 0
		}
		out = append(out, uint64(v))
	}
	return append(out, bits), nil
}

func storageArray(raw json.RawMessage) ([]byte, error) {
	vals, err := storageValues(raw)
	if err != nil {
		return nil, err
	}
	w := &cborWriter{}
	w.array(len(vals))
	for _, v := range vals {
		if b, ok := v.(bool); ok {
			w.bool(b)
		} else {
			w.uint(v.(uint64))
		}
	}
	return w.b, nil
}

func storageObject(v any) (map[string]any, error) {
	a, ok := v.([]any)
	if !ok || len(a) != 16 {
		return nil, frameErr("the storage array has 16 entries")
	}
	pers, _ := a[0].(bool)
	n := make([]uint64, 15)
	for i := 1; i < 16; i++ {
		x, ok := a[i].(uint64)
		if !ok {
			return nil, frameErr("storage entry %d is not a number", i)
		}
		n[i-1] = x
	}
	o := map[string]any{
		"persistent":           pers,
		"outbox":               map[string]any{"ram": []uint64{n[4], n[5]}, "persistent": []uint64{n[6], n[7]}},
		"oldest_undelivered_s": n[10], "dropped_total": n[11], "fallbacks_total": n[12], "write_failures": n[13],
	}
	if n[0] > 0 {
		o["journal"] = map[string]any{"slots": n[0], "free": n[1], "blocked": n[2], "evicted_unretired": n[3]}
	}
	if n[9] > 0 {
		o["budget"] = map[string]any{"left": n[8], "per_hour": n[9]}
	}
	deg := []string{}
	for i, name := range degradedBits {
		if n[14]&(1<<i) != 0 {
			deg = append(deg, name)
		}
	}
	o["degraded"] = deg
	return o, nil
}

func (s *Session) encodeWelcome(m jframe, t *Table) ([]byte, error) {
	if t == nil {
		return nil, frameErr("welcome before the session's numbering is known")
	}
	epoch, _ := m.int("epoch")
	gen, _ := m.int("generation")
	hb, _ := m.int("heartbeat_s")
	queued, _ := m.int("queued")
	s.SetGeneration(u32(gen))
	var limits jframe
	_ = json.Unmarshal(m["limits"], &limits)
	var accepted, pending map[string][]string
	var unavailable map[string]map[string]string
	_ = json.Unmarshal(m["accepted"], &accepted)
	_ = json.Unmarshal(m["pending"], &pending)
	_ = json.Unmarshal(m["unavailable"], &unavailable)
	var recheck []recheckItem
	_ = json.Unmarshal(m["recheck"], &recheck)
	var jack []int64
	_ = json.Unmarshal(m["journal_ack"], &jack)
	w := &body{}
	w.u32(u32(epoch))
	w.u32(u32(gen))
	w.u16(u16(hb))
	w.u16(u16(queued))
	var flags byte
	if m.bool("recheck_more") {
		flags = 1
	}
	w.u8(flags)
	for _, k := range []string{"events_per_s", "event_burst", "replay_per_s", "replay_burst", "event_window"} {
		v, _ := limits.int(k)
		w.u8(u8(v))
	}
	res := append([]Resource(nil), t.Resources...)
	sort.Slice(res, func(i, j int) bool { return res[i].Index < res[j].Index })
	w.u8(byte(len(res)))
	ids := func(r *Resource, names []string) []byte {
		out := []byte{}
		for _, n := range names {
			if c := r.commandByName(n); c != nil {
				out = append(out, byte(c.ID))
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	type un struct{ res, cmd, reason byte }
	var unav []un
	for i := range res {
		r := &res[i]
		acc, isAcc := accepted[r.Key]
		var rf byte
		if isAcc {
			rf = 1
		}
		a, p := ids(r, acc), ids(r, pending[r.Key])
		w.u8(rf)
		w.u8(byte(len(a)))
		w.raw(a)
		w.u8(byte(len(p)))
		w.raw(p)
		for name, reason := range unavailable[r.Key] {
			if c := r.commandByName(name); c != nil {
				code, ok := codeOf(unavailNames, reason)
				if !ok {
					code = 1
				}
				unav = append(unav, un{byte(r.Index), byte(c.ID), code})
			}
		}
	}
	sort.Slice(unav, func(i, j int) bool {
		return unav[i].res < unav[j].res || unav[i].res == unav[j].res && unav[i].cmd < unav[j].cmd
	})
	w.u8(byte(len(unav)))
	for _, u := range unav {
		w.u8(u.res)
		w.u8(u.cmd)
		w.u8(u.reason)
	}
	if err := s.writeRecheck(w, recheck); err != nil {
		return nil, err
	}
	if len(jack) > 255 {
		return nil, frameErr("at most 255 journal_ack seqs in a welcome")
	}
	w.u8(byte(len(jack)))
	for _, q := range jack {
		w.u32(u32(q))
	}
	if mcp, ok := limits.int("mcp_frame_bytes"); ok && mcp != 65536 {
		cw := &cborWriter{}
		_ = writeIntMap(cw, map[uint64]any{1: uint64(mcp)})
		w.raw(cw.b)
	}
	return w.b, nil
}

func (s *Session) encodeCommand(m jframe, t *Table) ([]byte, error) {
	r := t.resourceByKey(m.str("resource"))
	if r == nil {
		return nil, frameErr("command for resource %q, which is not in the session's numbering", m.str("resource"))
	}
	c := r.commandByName(m.str("command"))
	if c == nil {
		return nil, frameErr("command %q is not in the session's numbering", m.str("command"))
	}
	id := m.str("id")
	seq, _ := m.int("seq")
	epoch, _ := m.int("epoch")
	ttl, _ := m.int("ttl_ms")
	args, err := EncodeValue(argsSpec(t, c), m["args"])
	if err != nil {
		return nil, frameErr("args: %v", err)
	}
	var flags byte
	if m.bool("journal") {
		flags |= 1
	}
	if m.str("order") == "latest" {
		flags |= 2
	}
	k := CommandKey(id)
	w := &body{}
	w.u32(u32(seq))
	w.u32(u32(epoch))
	w.raw(k[:])
	w.u16(u16(ttl))
	w.u8(byte(r.Index))
	w.u8(byte(c.ID))
	w.u8(flags)
	w.raw(args)
	s.remember(u32(seq), cmdRef{ID: id, Res: r.Index, Cmd: c.ID})
	return w.b, nil
}

func (s *Session) encodeAck(m jframe, t *Table) ([]byte, error) {
	seq, ref, ok := s.seqByID(m.str("id"))
	if !ok {
		return nil, frameErr("ack for command %q, which this session did not receive", m.str("id"))
	}
	var flags byte
	if m.str("status") == "failed" {
		flags |= 1
	}
	if m.bool("replayed") {
		flags |= 4
	}
	if m.has("recorded") && !m.bool("recorded") {
		flags |= 8
	}
	if m.bool("result_truncated") {
		flags |= 16
	}
	errText := errorText(m)
	if errText != "" {
		flags |= 32
	}
	var c *Command
	if r := t.resourceByIndex(ref.Res); r != nil {
		c = r.commandByID(ref.Cmd)
	}
	var result []byte
	if m.has("result") {
		var err error
		if result, err = EncodeValue(resultSpec(t, c), m["result"]); err != nil {
			return nil, frameErr("result: %v", err)
		}
		flags |= 64
	}
	w := &body{}
	w.u32(seq)
	w.u8(u8(int64(ref.Res)))
	w.u8(u8(int64(ref.Cmd)))
	w.u8(flags)
	if errText != "" {
		w.str8(errText)
	}
	w.raw(result)
	return w.b, nil
}

func errorText(m jframe) string {
	if !m.has("error") {
		return ""
	}
	if s := m.str("error"); s != "" {
		return s
	}
	return string(bytes.TrimSpace(m["error"]))
}

func (s *Session) encodeOutcome(m jframe, t *Table) ([]byte, error) {
	seq64, hasSeq := m.int("seq")
	seq := u32(seq64)
	ref := cmdRef{Res: 255, Cmd: 255}
	if q, r, ok := s.seqByID(m.str("id")); ok {
		if !hasSeq {
			seq = q
		}
		if r.Res >= 0 {
			ref = r
		}
	} else if !hasSeq {
		return nil, frameErr("outcome without a seq for a command this session does not know")
	}
	status, ok := codeOf(outcomeNames, m.str("status"))
	if !ok {
		return nil, frameErr("outcome status %q", m.str("status"))
	}
	var flags byte
	if m.bool("resolved") {
		flags |= 4
	}
	if m.has("recorded") && !m.bool("recorded") {
		flags |= 8
	}
	if m.bool("result_truncated") {
		flags |= 16
	}
	errText := errorText(m)
	if errText != "" {
		flags |= 32
	}
	if m.bool("interrupted") {
		flags |= 128
	}
	var c *Command
	if r := t.resourceByIndex(ref.Res); r != nil {
		c = r.commandByID(ref.Cmd)
	}
	var result []byte
	if m.has("result") {
		var err error
		if result, err = EncodeValue(resultSpec(t, c), m["result"]); err != nil {
			return nil, frameErr("result: %v", err)
		}
		flags |= 64
	}
	w := &body{}
	w.u32(seq)
	w.u8(u8(int64(ref.Res)))
	w.u8(u8(int64(ref.Cmd)))
	w.u8(status)
	w.u8(flags)
	if errText != "" {
		w.str8(errText)
	}
	w.raw(result)
	return w.b, nil
}

func (s *Session) encodeError(m jframe, sgen, sboot uint32) ([]byte, error) {
	w := &body{}
	w.u8(ErrorCode(m.str("code")))
	var flags byte
	id := m.str("id")
	tail := &body{}
	if id != "" {
		if _, _, _, ok := parseRecordID(id); ok {
			flags |= 2
			var rf byte
			rid := &body{}
			_ = writeRID(rid, &rf, id, sgen, sboot)
			tail.u8(rf)
			tail.raw(rid.b)
		} else if seq, _, ok := s.seqByID(id); ok {
			flags |= 1
			tail.u32(seq)
		}
	}
	if ra, ok := m.int("retry_after_ms"); ok && ra > 0 {
		flags |= 4
	}
	msg := m.str("message")
	if msg != "" {
		flags |= 8
	}
	w.u8(flags)
	if flags&1 != 0 {
		w.raw(tail.b)
	}
	if flags&2 != 0 {
		w.raw(tail.b)
	}
	if flags&4 != 0 {
		ra, _ := m.int("retry_after_ms")
		w.u32(u32(ra))
	}
	if flags&8 != 0 {
		w.str8(msg)
	}
	return w.b, nil
}

func (s *Session) encodeEvent(m jframe, t *Table, sgen, sboot uint32) ([]byte, error) {
	r := t.resourceByKey(m.str("resource"))
	if r == nil {
		return nil, frameErr("event of resource %q, which is not in the session's numbering", m.str("resource"))
	}
	e := r.eventByName(m.str("event"))
	if e == nil {
		return nil, frameErr("event %q is not in the session's numbering", m.str("event"))
	}
	var flags byte
	rid := &body{}
	if err := writeRID(rid, &flags, m.str("id"), sgen, sboot); err != nil {
		return nil, err
	}
	if m.bool("replay") {
		flags |= 2
	}
	tm := &body{}
	writeTime(tm, &flags, m)
	key := m.str("key")
	if key != "" {
		flags |= 32
	}
	payload, err := EncodeValue(eventSpec(t, e), m["payload"])
	if err != nil {
		return nil, frameErr("payload: %v", err)
	}
	if len(payload) > 0 {
		flags |= 64
	}
	w := &body{}
	w.u8(flags)
	w.raw(rid.b)
	w.u8(byte(r.Index))
	w.u8(byte(e.ID))
	w.raw(tm.b)
	if key != "" {
		w.str8(key)
	}
	w.raw(payload)
	return w.b, nil
}

func (s *Session) encodeDropped(m jframe, t *Table, sgen, sboot uint32) ([]byte, error) {
	r := t.resourceByKey(m.str("resource"))
	if r == nil {
		return nil, frameErr("drop report of resource %q, which is not in the session's numbering", m.str("resource"))
	}
	e := r.eventByName(m.str("event"))
	if e == nil {
		return nil, frameErr("event %q is not in the session's numbering", m.str("event"))
	}
	var flags byte
	rid := &body{}
	if err := writeRID(rid, &flags, m.str("id"), sgen, sboot); err != nil {
		return nil, err
	}
	if m.bool("replay") {
		flags |= 2
	}
	tm := &body{}
	writeTime(tm, &flags, m)
	reason, ok := codeOf(dropReasons, m.str("reason"))
	if !ok {
		return nil, frameErr("drop reason %q", m.str("reason"))
	}
	count, _ := m.int("count")
	var ranges [][2]int64
	if err := json.Unmarshal(m["ranges"], &ranges); err != nil || len(ranges) > 255 {
		return nil, frameErr("drop report ranges")
	}
	w := &body{}
	w.u8(flags)
	w.raw(rid.b)
	w.u8(byte(r.Index))
	w.u8(byte(e.ID))
	w.raw(tm.b)
	w.u8(reason)
	w.u32(u32(count))
	w.u8(byte(len(ranges)))
	for _, rg := range ranges {
		w.u32(u32(rg[0]))
		w.u32(u32(rg[1]))
	}
	return w.b, nil
}

func (s *Session) encodeState(m jframe, t *Table, sgen, sboot uint32) ([]byte, error) {
	r := t.resourceByKey(m.str("resource"))
	if r == nil {
		return nil, frameErr("state of resource %q, which is not in the session's numbering", m.str("resource"))
	}
	var flags byte
	mid := &body{}
	if m.bool("history") {
		flags |= 64
		if err := writeRID(mid, &flags, m.str("id"), sgen, sboot); err != nil {
			return nil, err
		}
		if m.bool("replay") {
			flags |= 2
		}
	} else {
		sseq, _ := m.int("sseq")
		mid.u32(u32(sseq))
	}
	tm := &body{}
	writeTime(tm, &flags, m)
	v, err := EncodeValue(stateSpec(t, r), m["state"])
	if err != nil {
		return nil, frameErr("state: %v", err)
	}
	w := &body{}
	w.u8(flags)
	w.u8(byte(r.Index))
	w.raw(mid.b)
	w.raw(tm.b)
	w.raw(v)
	return w.b, nil
}

func (s *Session) encodeEventAck(m jframe) ([][]byte, error) {
	_, sgen, sboot := s.ident()
	var ids []string
	_ = json.Unmarshal(m["ids"], &ids)
	var refused []struct {
		ID   string `json:"id"`
		Code string `json:"code"`
	}
	_ = json.Unmarshal(m["refused"], &refused)
	type group struct {
		hseqs   []uint32
		refused [][2]uint32 // hseq, code
	}
	groups := map[[2]uint32]*group{}
	order := [][2]uint32{}
	get := func(g, b uint32) *group {
		k := [2]uint32{g, b}
		if groups[k] == nil {
			groups[k] = &group{}
			order = append(order, k)
		}
		return groups[k]
	}
	for _, id := range ids {
		g, b, h, ok := parseRecordID(id)
		if !ok {
			return nil, frameErr("event_ack id %q", id)
		}
		gr := get(g, b)
		gr.hseqs = append(gr.hseqs, h)
	}
	for _, rf := range refused {
		g, b, h, ok := parseRecordID(rf.ID)
		if !ok {
			return nil, frameErr("event_ack refused id %q", rf.ID)
		}
		gr := get(g, b)
		gr.refused = append(gr.refused, [2]uint32{h, uint32(ErrorCode(rf.Code))})
	}
	var frames [][]byte
	for _, k := range order {
		gr := groups[k]
		sort.Slice(gr.hseqs, func(i, j int) bool { return gr.hseqs[i] < gr.hseqs[j] })
		type rng struct {
			first uint32
			count int
		}
		var ranges []rng
		for _, h := range gr.hseqs {
			if n := len(ranges); n > 0 && ranges[n-1].first+uint32(ranges[n-1].count) == h && ranges[n-1].count < 255 {
				ranges[n-1].count++
			} else if n == 0 || ranges[n-1].first+uint32(ranges[n-1].count)-1 != h {
				ranges = append(ranges, rng{h, 1})
			}
		}
		w := &body{}
		var flags byte
		if k[0] != sgen || k[1] != sboot {
			flags = 1
		}
		w.u8(flags)
		if flags == 1 {
			w.u32(k[0])
			w.u32(k[1])
		}
		if len(ranges) > 255 || len(gr.refused) > 255 {
			return nil, frameErr("too many event_ack entries")
		}
		w.u8(byte(len(ranges)))
		for _, r := range ranges {
			w.u32(r.first)
			w.u8(byte(r.count))
		}
		w.u8(byte(len(gr.refused)))
		for _, rf := range gr.refused {
			w.u32(rf[0])
			w.u8(byte(rf[1]))
		}
		f, err := frame(OpEventAck, w.b)
		if err != nil {
			return nil, err
		}
		frames = append(frames, f)
	}
	if len(frames) == 0 {
		f, _ := frame(OpEventAck, []byte{0, 0, 0})
		frames = append(frames, f)
	}
	return frames, nil
}

func encodeMapFrame(op byte, js []byte) ([]byte, error) {
	obj, err := parseJSONObject(js)
	if err != nil {
		return nil, frameErr("%v", err)
	}
	delete(obj, "v")
	delete(obj, "type")
	if op == OpMCPRequest || op == OpMCPResponse {
		var raw struct {
			Body json.RawMessage `json:"body"`
		}
		_ = json.Unmarshal(js, &raw)
		if len(raw.Body) > 0 {
			var c bytes.Buffer
			if err := json.Compact(&c, raw.Body); err != nil {
				return nil, frameErr("mcp body: %v", err)
			}
			obj["body"] = cborBytes(c.Bytes())
		}
	}
	w := &cborWriter{}
	if err := writeGeneric(w, obj, 0); err != nil {
		return nil, frameErr("%v", err)
	}
	return w.b, nil
}

// --- Decode: compact frame -> JSON v2 frame ---

// Decode turns one compact frame into its protocol v2 JSON frame.
func (s *Session) Decode(f []byte) ([]byte, error) {
	op, b, err := Split(f)
	if err != nil {
		return nil, err
	}
	typ, ok := opNames[op]
	if !ok {
		return nil, frameErr("unknown opcode 0x%02x", op)
	}
	if mapFrames[op] {
		return decodeMapFrame(op, typ, b)
	}
	t, sgen, sboot := s.ident()
	r := &reader{b: b}
	o := map[string]any{}
	switch op {
	case OpPing, OpPong:
	case OpHello:
		return s.decodeHello(r)
	case OpWelcome:
		return s.decodeWelcome(r, t)
	case OpClose:
		code := r.u8()
		flags := r.u8()
		o["reason"] = CloseReasons[code]
		if flags&1 != 0 {
			o["reconnect_after_ms"] = r.u32()
		}
	case OpError:
		code := r.u8()
		flags := r.u8()
		o["code"] = ErrorName(code)
		if flags&1 != 0 {
			seq := r.u32()
			if ref, ok := s.refBySeq(seq); ok && ref.ID != "" {
				o["id"] = ref.ID
			} else {
				o["seq"] = seq
			}
		}
		if flags&2 != 0 {
			rf := r.u8()
			o["id"] = readRID(r, rf, sgen, sboot)
		}
		if flags&4 != 0 {
			o["retry_after_ms"] = r.u32()
		}
		o["message"] = ""
		if flags&8 != 0 {
			o["message"] = r.str8()
		}
	case OpSleep:
		o["for_s"] = r.u32()
	case OpHealth:
		v, err := decodeCBOR(r.rest())
		if err != nil {
			return nil, frameErr("health: %v", err)
		}
		st, err := storageObject(v)
		if err != nil {
			return nil, err
		}
		o["storage"] = st
	case OpCommand:
		return s.decodeCommand(r, t)
	case OpAck, OpOutcome:
		return s.decodeAnswer(op, r, t)
	case OpStage:
		seq := r.u32()
		o["stage"] = stageNames[r.u8()]
		s.answerID(o, seq)
	case OpRecheck:
		flags := r.u8()
		o["more"] = flags&1 != 0
		o["items"] = s.readRecheck(r)
	case OpJournalAck:
		n := int(r.u8())
		seqs := make([]uint32, 0, n)
		for i := 0; i < n; i++ {
			seqs = append(seqs, r.u32())
		}
		o["seqs"] = seqs
	case OpEvent:
		flags := r.u8()
		o["id"] = readRID(r, flags, sgen, sboot)
		res, ev := s.lookupEvent(t, r.u8(), r.u8())
		if res == nil || ev == nil {
			return nil, frameErr("event of an unknown resource or event id")
		}
		o["resource"], o["event"], o["replay"] = res.Key, ev.Name, flags&2 != 0
		readTime(r, flags, o)
		if flags&32 != 0 {
			o["key"] = r.str8()
		}
		payload := []byte{}
		if flags&64 != 0 {
			payload = r.rest()
		}
		if r.err != nil {
			return nil, r.err
		}
		v, err := DecodeValue(eventSpec(t, ev), payload)
		if err != nil {
			return nil, frameErr("payload: %v", err)
		}
		o["payload"] = json.RawMessage(v)
	case OpEventAck:
		flags := r.u8()
		g, b := sgen, sboot
		if flags&1 != 0 {
			g, b = r.u32(), r.u32()
		}
		ids := []string{}
		for i, n := 0, int(r.u8()); i < n; i++ {
			first, count := r.u32(), int(r.u8())
			for j := 0; j < count; j++ {
				ids = append(ids, recordID(g, b, first+uint32(j)))
			}
		}
		ref := []map[string]any{}
		for i, n := 0, int(r.u8()); i < n; i++ {
			h, code := r.u32(), r.u8()
			ref = append(ref, map[string]any{"id": recordID(g, b, h), "code": ErrorName(code)})
		}
		o["ids"], o["refused"] = ids, ref
	case OpEventsDropped:
		flags := r.u8()
		o["id"] = readRID(r, flags, sgen, sboot)
		res, ev := s.lookupEvent(t, r.u8(), r.u8())
		if res == nil || ev == nil {
			return nil, frameErr("drop report of an unknown resource or event id")
		}
		o["resource"], o["event"], o["replay"] = res.Key, ev.Name, flags&2 != 0
		readTime(r, flags, o)
		o["reason"] = dropReasons[r.u8()]
		o["count"] = r.u32()
		ranges := [][2]uint32{}
		for i, n := 0, int(r.u8()); i < n; i++ {
			ranges = append(ranges, [2]uint32{r.u32(), r.u32()})
		}
		o["ranges"] = ranges
	case OpState:
		flags := r.u8()
		res := t.resourceByIndex(int(r.u8()))
		if res == nil {
			return nil, frameErr("state of an unknown resource index")
		}
		o["resource"] = res.Key
		if flags&64 != 0 {
			o["history"] = true
			o["id"] = readRID(r, flags, sgen, sboot)
			o["replay"] = flags&2 != 0
		} else {
			o["sseq"] = r.u32()
		}
		readTime(r, flags, o)
		rest := r.rest()
		if r.err != nil {
			return nil, r.err
		}
		v, err := DecodeValue(stateSpec(t, res), rest)
		if err != nil {
			return nil, frameErr("state: %v", err)
		}
		o["state"] = json.RawMessage(v)
	case OpDesired:
		res := t.resourceByIndex(int(r.u8()))
		if res == nil {
			return nil, frameErr("desired for an unknown resource index")
		}
		rest := r.rest()
		if r.err != nil {
			return nil, r.err
		}
		v, err := DecodeValue(stateSpec(t, res), rest)
		if err != nil {
			return nil, frameErr("desired state: %v", err)
		}
		o["resource"], o["state"] = res.Key, json.RawMessage(v)
	case OpAuth:
		o["key"] = r.str8()
	}
	if err := r.end(); err != nil {
		return nil, err
	}
	return out(typ, o)
}

// answerID names the command of a device frame: its id when the session knows the seq, else the seq alone (a
// compact device's late answer; the relay reports it by seq).
func (s *Session) answerID(o map[string]any, seq uint32) cmdRef {
	ref, ok := s.refBySeq(seq)
	if ok && ref.ID != "" {
		o["id"] = ref.ID
	} else {
		o["id"] = ""
	}
	o["seq"] = seq
	return ref
}

func (s *Session) lookupEvent(t *Table, res, ev byte) (*Resource, *Event) {
	r := t.resourceByIndex(int(res))
	if r == nil {
		return nil, nil
	}
	return r, r.eventByID(int(ev))
}

func (s *Session) readRecheck(r *reader) []map[string]any {
	n := int(r.u8())
	items := make([]map[string]any, 0, n)
	for i := 0; i < n; i++ {
		seq, gen, boot := r.u32(), r.u32(), r.u32()
		k := r.bytes(8)
		tr := r.u8()
		if r.err != nil {
			break
		}
		id := hex.EncodeToString(k)
		if ref, ok := s.refBySeq(seq); ok && ref.ID != "" && CommandKey(ref.ID) == [8]byte(k) {
			id = ref.ID
		} else {
			s.remember(seq, cmdRef{ID: id, Res: -1, Cmd: -1})
		}
		items = append(items, map[string]any{"id": id, "seq": seq, "generation": gen, "boot": boot, "tracking": trackingNames[tr]})
	}
	return items
}

func (s *Session) decodeHello(r *reader) ([]byte, error) {
	ver := r.u8()
	if r.err == nil && ver != CodecVersion {
		return nil, frameErr("codec_version %d (this codec is %d)", ver, CodecVersion)
	}
	flags := r.u8()
	hb, maxRx, boot, gen := r.u16(), r.u16(), r.u32(), r.u32()
	s.SetBoot(boot)
	o := map[string]any{"heartbeat_s": hb, "max_rx": maxRx}
	dev := map[string]any{"boot": boot, "generation": gen}
	if flags&1 != 0 {
		num, v := r.u32(), r.u16()
		h := r.bytes(8)
		o["profile"] = map[string]any{"number": num, "version": v, "hash": hex.EncodeToString(h)}
	}
	if flags&3 == 3 || flags&3 == 0 {
		return nil, frameErr("a hello carries a profile or capabilities")
	}
	features := []string{}
	for bit, name := range map[byte]string{4: "journal", 8: "outbox", 16: "rekey", 32: "ota"} {
		if flags&bit != 0 {
			features = append(features, name)
		}
	}
	rest := r.rest()
	if r.err != nil {
		return nil, r.err
	}
	tail := cborMap{}
	if len(rest) > 0 {
		v, err := decodeCBOR(rest)
		if err != nil {
			return nil, frameErr("hello tail: %v", err)
		}
		m, ok := v.(cborMap)
		if !ok {
			return nil, frameErr("hello tail is not a map")
		}
		tail = m
	}
	for _, kv := range tail {
		k, _ := kv.Key.(uint64)
		switch k {
		case 1:
			o["fw"], _ = kv.Value.(string)
		case 2:
			dev["lib"], _ = kv.Value.(string)
		case 3:
			a, _ := kv.Value.([]any)
			if len(a) == 2 {
				id, _ := a[0].(uint64)
				dev["journal"] = map[string]any{"id": fmt.Sprintf("%08x", id), "slots": a[1]}
			}
		case 4:
			a, _ := kv.Value.([]any)
			if len(a) == 2 {
				dev["outbox"] = map[string]any{"ram": a[0], "persistent": a[1]}
			}
		case 5:
			st, err := storageObject(kv.Value)
			if err != nil {
				return nil, err
			}
			dev["storage"] = st
		case 6:
			dev["hardware_id"], _ = kv.Value.(string)
		case 7:
			v, err := jsonValue(kv.Value, 0)
			if err != nil {
				return nil, frameErr("hello ota: %v", err)
			}
			o["ota"] = v
		case 8:
			c, _ := kv.Value.(string)
			if !json.Valid([]byte(c)) {
				return nil, frameErr("capabilities are not JSON")
			}
			o["capabilities"] = json.RawMessage(c)
		case 9:
			o["limits"] = map[string]any{"mcp_frame_bytes": kv.Value}
		case 10:
			a, _ := kv.Value.([]any)
			for _, f := range a {
				if fs, ok := f.(string); ok {
					features = append(features, fs)
				}
			}
		case 11:
			v, err := jsonValue(kv.Value, 0)
			if err != nil {
				return nil, frameErr("device ota: %v", err)
			}
			dev["ota"] = v
		case 12:
			v, err := jsonValue(kv.Value, 0)
			if err != nil {
				return nil, frameErr("device fields: %v", err)
			}
			if mm, ok := v.(map[string]any); ok {
				for kk, vv := range mm {
					if _, taken := dev[kk]; !taken {
						dev[kk] = vv
					}
				}
			}
		}
	}
	if flags&2 != 0 && o["capabilities"] == nil {
		return nil, frameErr("the hello says capabilities but carries none")
	}
	sort.Strings(features)
	dev["features"] = features
	if _, ok := o["fw"]; !ok {
		o["fw"] = ""
	}
	o["device"] = dev
	return out("hello", o)
}

func (s *Session) decodeWelcome(r *reader, t *Table) ([]byte, error) {
	if t == nil {
		return nil, frameErr("welcome before the session's numbering is known")
	}
	epoch, gen, hb, queued := r.u32(), r.u32(), r.u16(), r.u16()
	s.SetGeneration(gen)
	flags := r.u8()
	limits := map[string]any{"mcp_frame_bytes": 65536}
	for _, k := range []string{"events_per_s", "event_burst", "replay_per_s", "replay_burst", "event_window"} {
		limits[k] = r.u8()
	}
	accepted, pending := map[string][]string{}, map[string][]string{}
	n := int(r.u8())
	for i := 0; i < n; i++ {
		rf := r.u8()
		acc := r.bytes(int(r.u8()))
		pend := r.bytes(int(r.u8()))
		res := t.resourceByIndex(i)
		if res == nil {
			continue
		}
		names := func(ids []byte) []string {
			out := []string{}
			for _, id := range ids {
				if c := res.commandByID(int(id)); c != nil {
					out = append(out, c.Name)
				}
			}
			return out
		}
		if rf&1 != 0 {
			accepted[res.Key] = names(acc)
		}
		if len(pend) > 0 {
			pending[res.Key] = names(pend)
		}
	}
	unavailable := map[string]map[string]string{}
	for i, n := 0, int(r.u8()); i < n; i++ {
		ri, ci, reason := r.u8(), r.u8(), r.u8()
		if res := t.resourceByIndex(int(ri)); res != nil {
			if c := res.commandByID(int(ci)); c != nil {
				if unavailable[res.Key] == nil {
					unavailable[res.Key] = map[string]string{}
				}
				unavailable[res.Key][c.Name] = unavailNames[reason]
			}
		}
	}
	recheck := s.readRecheck(r)
	jack := []uint32{}
	for i, n := 0, int(r.u8()); i < n; i++ {
		jack = append(jack, r.u32())
	}
	if rest := r.rest(); len(rest) > 0 {
		v, err := decodeCBOR(rest)
		if err != nil {
			return nil, frameErr("welcome tail: %v", err)
		}
		if m, ok := v.(cborMap); ok {
			for _, kv := range m {
				if k, _ := kv.Key.(uint64); k == 1 {
					limits["mcp_frame_bytes"] = kv.Value
				}
			}
		}
	}
	if r.err != nil {
		return nil, r.err
	}
	o := map[string]any{"endpoint_id": "", "epoch": epoch, "generation": gen, "heartbeat_s": hb, "queued": queued,
		"accepted": accepted, "pending": pending, "limits": limits}
	if len(unavailable) > 0 {
		o["unavailable"] = unavailable
	}
	if len(recheck) > 0 {
		o["recheck"] = recheck
		o["recheck_more"] = flags&1 != 0
	}
	if len(jack) > 0 {
		o["journal_ack"] = jack
	}
	return out("welcome", o)
}

func (s *Session) decodeCommand(r *reader, t *Table) ([]byte, error) {
	seq, epoch := r.u32(), r.u32()
	k := r.bytes(8)
	ttl := r.u16()
	ri, ci, flags := r.u8(), r.u8(), r.u8()
	args := r.rest()
	if r.err != nil {
		return nil, r.err
	}
	res := t.resourceByIndex(int(ri))
	if res == nil {
		return nil, frameErr("command for an unknown resource index")
	}
	c := res.commandByID(int(ci))
	if c == nil {
		return nil, frameErr("command id %d is not in the session's numbering", ci)
	}
	v, err := DecodeValue(argsSpec(t, c), args)
	if err != nil {
		return nil, frameErr("args: %v", err)
	}
	id := hex.EncodeToString(k)
	if ref, ok := s.refBySeq(seq); ok && ref.ID != "" && CommandKey(ref.ID) == [8]byte(k) {
		id = ref.ID
	}
	s.remember(seq, cmdRef{ID: id, Res: int(ri), Cmd: int(ci)})
	o := map[string]any{"id": id, "seq": seq, "epoch": epoch, "resource": res.Key, "command": c.Name,
		"args": json.RawMessage(v), "ttl_ms": ttl}
	if flags&1 != 0 {
		o["journal"] = true
	}
	if flags&2 != 0 {
		o["order"] = "latest"
	}
	return out("command", o)
}

func (s *Session) decodeAnswer(op byte, r *reader, t *Table) ([]byte, error) {
	seq := r.u32()
	ri, ci := r.u8(), r.u8()
	o := map[string]any{}
	var flags byte
	if op == OpOutcome {
		o["status"] = outcomeNames[r.u8()]
		flags = r.u8()
		if flags&4 != 0 {
			o["resolved"] = true
		}
		if flags&128 != 0 {
			o["interrupted"] = true
		}
	} else {
		flags = r.u8()
		o["status"] = "done"
		if flags&3 == 1 {
			o["status"] = "failed"
		}
		o["replayed"] = flags&4 != 0
	}
	if flags&8 != 0 {
		o["recorded"] = false
	}
	if flags&16 != 0 {
		o["result_truncated"] = true
	}
	if flags&32 != 0 {
		o["error"] = r.str8()
	}
	var result []byte
	if flags&64 != 0 {
		result = r.rest()
	}
	if r.err != nil {
		return nil, r.err
	}
	ref := s.answerID(o, seq)
	if ref.Res >= 0 && ri == 255 {
		ri, ci = byte(ref.Res), byte(ref.Cmd)
	}
	if flags&64 != 0 {
		var c *Command
		if res := t.resourceByIndex(int(ri)); res != nil {
			c = res.commandByID(int(ci))
		}
		v, err := DecodeValue(resultSpec(t, c), result)
		if err != nil {
			// An undecodable result (a late answer whose command this session cannot type) is dropped, not the
			// answer: the status is what reconciliation needs.
			o["result_truncated"] = true
		} else {
			o["result"] = json.RawMessage(v)
		}
	}
	typ := "ack"
	if op == OpOutcome {
		typ = "outcome"
	}
	return out(typ, o)
}

func decodeMapFrame(op byte, typ string, b []byte) ([]byte, error) {
	v, err := decodeCBOR(b)
	if err != nil {
		return nil, frameErr("%s: %v", typ, err)
	}
	m, ok := v.(cborMap)
	if !ok {
		return nil, frameErr("%s is not a map", typ)
	}
	var mcpBody json.RawMessage
	if op == OpMCPRequest || op == OpMCPResponse {
		for i, kv := range m {
			if kv.Key == "body" {
				if bb, ok := kv.Value.(cborBytes); ok {
					if !json.Valid(bb) {
						return nil, frameErr("mcp body is not JSON")
					}
					mcpBody = json.RawMessage(bb)
					m = append(m[:i:i], m[i+1:]...)
				}
				break
			}
		}
	}
	j, err := jsonValue(m, 0)
	if err != nil {
		return nil, frameErr("%s: %v", typ, err)
	}
	o := j.(map[string]any)
	if mcpBody != nil {
		o["body"] = mcpBody
	}
	return out(typ, o)
}
