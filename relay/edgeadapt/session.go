package edgeadapt

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ProtocolVersion is the frame version the adapter speaks with the relay core (reliability spec section 2).
const ProtocolVersion = 2

// StateInterval is the coalescing window of state frames: at most one per resource per interval, latest wins
// (spec 14.3), which is also the relay core's state limit.
const StateInterval = time.Second

// maxEarlyEvents bounds the events kept from publishes that arrive before welcome (retained or on-connect ones).
const maxEarlyEvents = 32

// Reasons an adapted command ends unknown (edge_commands.unknown_reason).
const (
	// ReasonNotConfirmable: confirm_by none; the outcome is final and unknown (spec 14.3).
	ReasonNotConfirmable = "not_confirmable"
	// ReasonNoAck: the mapped reply or state did not come within timeout_s.
	ReasonNoAck = "no_ack"
)

// Publish is one MQTT publish the adapter asks for, to the device's client only, never retained.
type Publish struct {
	Topic   string
	Payload []byte
	QoS     byte
}

// Unconfirmed is a command the adapter published but cannot confirm: the relay must end it unknown with Reason.
// Done and failed outcomes come as ack frames instead.
type Unconfirmed struct {
	ID     string
	Seq    int64
	Reason string
}

// Output is what one input produced.
type Output struct {
	// Frames are protocol frames for the relay core, as if the device had sent them (hello aside): event, state,
	// ack, error (device refusals), outcome (recheck answers) and pong.
	Frames [][]byte
	// Publishes go to the device's MQTT client, in order.
	Publishes []Publish
	// Unconfirmed lists commands that end unknown (confirm_by none at once, or no reply/state within timeout_s).
	Unconfirmed []Unconfirmed
	// End is set when the device said it is going offline (the mapped online topic or its will): end the session
	// with this reason.
	End string
	// Close is set when the core sent close: drop the MQTT client.
	Close bool
}

func (o *Output) frame(v any) { o.Frames = append(o.Frames, mustJSON(v)) }

// Stats counts what the adapter dropped or ignored, for logs and metrics.
type Stats struct {
	Unmatched          uint64 // publishes no rule took
	FieldsDropped      uint64 // values that could not be coerced
	StatesInvalid      uint64 // states that failed state_schema (not sent)
	EventsInvalid      uint64 // events that failed payload_schema (not sent)
	EventsDuplicate    uint64 // events dropped by the dedupe window
	EventsEarlyDropped uint64 // events before welcome beyond maxEarlyEvents
	CommandsRefused    uint64 // stale_session, superseded, unknown command, bad args
	FramesIgnored      uint64 // core frames the adapter has no use for
}

// Session translates one adapted device connection. It is safe for concurrent use. Time comes from the caller,
// so tests and the wire share one clock.
type Session struct {
	m *Mapping

	mu         sync.Mutex
	ready      bool
	epoch      int64
	generation int64
	n          int64 // record counter of this session: event ids are "<generation>.<epoch>.<n>"
	sseq       int64
	res        map[string]*resState
	dedupe     map[string]time.Time
	pending    map[string]*pendingCmd
	latest     map[string]int64
	early      []earlyEvent
	stats      Stats
}

type resState struct {
	state    map[string]any
	dirty    bool
	lastSent time.Time
}

type pendingCmd struct {
	id       string
	seq      int64
	cmd      *commandSpec
	deadline time.Time
	match    []matchSpec
	equals   any
}

type earlyEvent struct {
	res, event string
	payload    map[string]any
	ts         int64
}

// NewSession starts the translation of one connection of the mapping's endpoint.
func NewSession(m *Mapping) *Session {
	s := &Session{m: m, res: map[string]*resState{}, dedupe: map[string]time.Time{}, pending: map[string]*pendingCmd{},
		latest: map[string]int64{}}
	for _, r := range m.resources {
		s.res[r.key] = &resState{}
	}
	return s
}

// Mapping is the session's mapping.
func (s *Session) Mapping() *Mapping { return s.m }

// Hello is the synthesized hello frame the core reads first.
func (s *Session) Hello() []byte { return s.m.Hello() }

// Stats is a copy of the counters.
func (s *Session) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// Ready reports whether welcome arrived.
func (s *Session) Ready() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ready
}

// ---------------------------------------------------------------------------------------------------------------
// Core -> device.

type coreFrame struct {
	Type       string          `json:"type"`
	ID         string          `json:"id"`
	Epoch      int64           `json:"epoch"`
	Generation int64           `json:"generation"`
	Seq        int64           `json:"seq"`
	Resource   string          `json:"resource"`
	Command    string          `json:"command"`
	Args       json.RawMessage `json:"args"`
	Order      string          `json:"order"`
	State      json.RawMessage `json:"state"`
	Recheck    []recheckItem   `json:"recheck"`
	Items      []recheckItem   `json:"items"`
}

type recheckItem struct {
	ID  string `json:"id"`
	Seq int64  `json:"seq"`
}

// FromCore takes one frame the relay core wrote to the device (spec 14.1): welcome (epoch and generation kept,
// on_connect published), command (published per the mapping), desired (published when mapped), recheck (every
// item answered forgotten), close (drop the client). ping is answered pong; event_ack, journal_ack and everything
// else are dropped.
func (s *Session) FromCore(frame []byte, now time.Time) Output {
	var out Output
	var f coreFrame
	if err := json.Unmarshal(frame, &f); err != nil {
		s.mu.Lock()
		s.stats.FramesIgnored++
		s.mu.Unlock()
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch f.Type {
	case "welcome":
		s.onWelcome(&f, now, &out)
	case "command":
		s.onCommand(&f, now, &out)
	case "desired":
		s.onDesired(&f, &out)
	case "recheck":
		s.forget(f.Items, &out)
	case "ping":
		out.frame(struct {
			V    int    `json:"v"`
			Type string `json:"type"`
			ID   string `json:"id,omitempty"`
		}{ProtocolVersion, "pong", f.ID})
	case "close":
		out.Close = true
	default: // event_ack (no outbox), journal_ack (no journal), error, rekey, ota, sleep ...
		s.stats.FramesIgnored++
	}
	return out
}

func (s *Session) onWelcome(f *coreFrame, now time.Time, out *Output) {
	if f.Epoch <= 0 || f.Generation <= 0 {
		s.stats.FramesIgnored++
		return
	}
	fresh := !s.ready || f.Epoch != s.epoch
	if fresh && s.ready {
		s.n, s.sseq = 0, 0 // a new session epoch starts new record ids
	}
	s.ready, s.epoch, s.generation = true, f.Epoch, f.Generation
	s.forget(f.Recheck, out)
	if fresh {
		for _, p := range s.m.onConnect {
			if pub, err := renderPublish(p, &scope{base: s.m.Base, endpointID: s.m.EndpointID}); err == nil {
				out.Publishes = append(out.Publishes, pub)
			}
		}
	}
	for _, e := range s.early {
		s.eventFrame(e, out)
	}
	s.early = nil
	s.flushStates(now, out)
}

// forget answers recheck items: an adapted device keeps no journal, so every outcome is forgotten.
func (s *Session) forget(items []recheckItem, out *Output) {
	for _, it := range items {
		if it.ID == "" {
			continue
		}
		out.frame(struct {
			V           int    `json:"v"`
			Type        string `json:"type"`
			ID          string `json:"id"`
			Seq         int64  `json:"seq"`
			Status      string `json:"status"`
			Interrupted bool   `json:"interrupted"`
			Resolved    bool   `json:"resolved"`
		}{ProtocolVersion, "outcome", it.ID, it.Seq, "forgotten", false, false})
	}
}

func (s *Session) refuse(out *Output, id, code, msg string) {
	s.stats.CommandsRefused++
	out.frame(struct {
		V       int    `json:"v"`
		Type    string `json:"type"`
		Code    string `json:"code"`
		Message string `json:"message"`
		ID      string `json:"id"`
	}{ProtocolVersion, "error", code, msg, id})
}

func ackFrame(out *Output, id, status string, result any, errText string) {
	type ack struct {
		V        int    `json:"v"`
		Type     string `json:"type"`
		ID       string `json:"id"`
		Status   string `json:"status"`
		Result   any    `json:"result,omitempty"`
		Error    string `json:"error,omitempty"`
		Replayed bool   `json:"replayed"`
	}
	out.frame(ack{ProtocolVersion, "ack", id, status, result, errText, false})
}

func (s *Session) onCommand(f *coreFrame, now time.Time, out *Output) {
	if f.ID == "" {
		s.stats.FramesIgnored++
		return
	}
	// The epoch check a native device makes (reliability 8.5): this adapter only ever serves its own session.
	if !s.ready || f.Epoch != s.epoch {
		s.refuse(out, f.ID, "stale_session", "the command is for another session")
		return
	}
	res := s.m.byKey[f.Resource]
	var cmd *commandSpec
	if res != nil {
		cmd = res.commands[f.Command]
	}
	if cmd == nil {
		s.stats.CommandsRefused++
		ackFrame(out, f.ID, "failed", nil, "unknown_command: the adapter maps no "+f.Resource+"."+f.Command)
		return
	}
	key := res.key + "\x00" + cmd.name
	if f.Order == "latest" && f.Seq <= s.latest[key] {
		s.refuse(out, f.ID, "superseded", "a newer "+cmd.name+" already ran")
		return
	}
	var args any = map[string]any{}
	if len(f.Args) > 0 && string(f.Args) != "null" {
		v, err := decodeJSON(f.Args)
		if err != nil {
			s.stats.CommandsRefused++
			ackFrame(out, f.ID, "failed", nil, "invalid_args: args are not JSON")
			return
		}
		args = v
	}
	sc := &scope{base: s.m.Base, endpointID: s.m.EndpointID, command: true, live: true, seq: f.Seq, id: f.ID, args: args}
	pub, err := renderPublish(cmd.publish, sc)
	if err != nil {
		s.stats.CommandsRefused++
		ackFrame(out, f.ID, "failed", nil, "invalid_args: "+err.Error())
		return
	}
	var pc *pendingCmd
	switch cmd.confirm.kind {
	case ConfirmReply:
		pc = &pendingCmd{id: f.ID, seq: f.Seq, cmd: cmd, deadline: now.Add(cmd.timeout)}
		for _, ms := range cmd.confirm.match {
			lit, err := sc.renderValue(ms.lit)
			if err != nil {
				s.stats.CommandsRefused++
				ackFrame(out, f.ID, "failed", nil, "invalid_args: "+err.Error())
				return
			}
			pc.match = append(pc.match, matchSpec{path: ms.path, lit: lit})
		}
	case ConfirmState:
		eq, err := sc.renderValue(cmd.confirm.equals)
		if err != nil {
			s.stats.CommandsRefused++
			ackFrame(out, f.ID, "failed", nil, "invalid_args: "+err.Error())
			return
		}
		pc = &pendingCmd{id: f.ID, seq: f.Seq, cmd: cmd, deadline: now.Add(cmd.timeout), equals: eq}
	}
	if f.Seq > s.latest[key] {
		s.latest[key] = f.Seq
	}
	out.Publishes = append(out.Publishes, pub)
	if pc == nil {
		out.Unconfirmed = append(out.Unconfirmed, Unconfirmed{ID: f.ID, Seq: f.Seq, Reason: ReasonNotConfirmable})
		return
	}
	s.pending[f.ID] = pc
}

func (s *Session) onDesired(f *coreFrame, out *Output) {
	res := s.m.byKey[f.Resource]
	if res == nil || res.desired == nil || len(f.State) == 0 {
		s.stats.FramesIgnored++
		return
	}
	state, err := decodeJSON(f.State)
	if err != nil {
		s.stats.FramesIgnored++
		return
	}
	pub, err := renderPublish(res.desired, &scope{base: s.m.Base, endpointID: s.m.EndpointID, command: true, live: true, args: state})
	if err != nil {
		s.stats.FramesIgnored++
		return
	}
	out.Publishes = append(out.Publishes, pub)
}

// renderPublish renders a compiled publish for this moment.
func renderPublish(p *publishSpec, sc *scope) (Publish, error) {
	pub := Publish{Topic: p.topic, QoS: p.qos}
	if p.hasJSON {
		v, err := sc.renderValue(p.json)
		if err != nil {
			return pub, err
		}
		b, err := json.Marshal(v)
		if err != nil {
			return pub, err
		}
		pub.Payload = b
		return pub, nil
	}
	v, err := sc.renderValue(p.text)
	if err != nil {
		return pub, err
	}
	pub.Payload = []byte(formatText(v))
	return pub, nil
}

// ---------------------------------------------------------------------------------------------------------------
// Device -> core.

// FromDevice takes one publish of the device. Retained publishes are read as current state like any other; a
// topic outside {base}/ is counted and ignored. The device's will, when the client drops without
// DISCONNECT, should be passed here as well (it is never published): an offline will ends the session.
func (s *Session) FromDevice(topic string, payload []byte, now time.Time) Output {
	var out Output
	s.mu.Lock()
	defer s.mu.Unlock()
	if !strings.HasPrefix(topic, s.m.Base+"/") {
		s.stats.Unmatched++ // the broker drops out-of-space publishes before they get here (spec 14.2)
		return out
	}
	msg := newMessage(topic, payload)
	took := false
	if o := s.m.online; o != nil && topicMatch(o.topic, topic) {
		took = true
		if msg.text == o.offline {
			out.End = "disconnect"
		}
	}
	// Replies to commands first, so a reply that also carries state confirms before the state is applied.
	for id, pc := range s.pending {
		if pc.cmd.confirm.kind != ConfirmReply || !topicMatch(pc.cmd.confirm.topic, topic) || !matchAll(pc.match, msg) {
			continue
		}
		took = true
		delete(s.pending, id)
		if pc.cmd.confirm.err != nil {
			if e, ok := pc.cmd.confirm.err.First(msg); ok && e != nil {
				ackFrame(&out, id, "failed", nil, formatText(e))
				continue
			}
		}
		var result any
		if pc.cmd.confirm.ok != nil {
			result, _ = pc.cmd.confirm.ok.First(msg)
		}
		ackFrame(&out, id, "done", result, "")
	}
	for _, res := range s.m.resources {
		changed := false
		for _, r := range res.states {
			if !topicMatch(r.topic, topic) || !matchAll(r.match, msg) {
				continue
			}
			took = true
			if s.applyState(r, msg) {
				changed = true
			}
		}
		if changed {
			s.confirmByState(res, &out)
		}
		for _, name := range res.eventNames {
			ev := res.events[name]
			if !topicMatch(ev.topic, topic) || !matchAll(ev.match, msg) {
				continue
			}
			took = true
			s.takeEvent(ev, msg, now, &out)
		}
	}
	if !took {
		s.stats.Unmatched++
	}
	if s.ready {
		s.flushStates(now, &out)
	}
	return out
}

func matchAll(ms []matchSpec, msg *message) bool {
	for _, m := range ms {
		v, ok := m.path.First(msg)
		if !ok || !jsonEqual(v, m.lit) {
			return false
		}
	}
	return true
}

// node is the value fields are read from: the message (so $text works), or what root selects.
type node struct {
	msg  *message
	val  any
	root bool
}

func (n node) first(p *Path) (any, bool) {
	if !n.root {
		return p.First(n.msg)
	}
	r := p.evalValue(n.val)
	if len(r) == 0 {
		return nil, false
	}
	return r[0], true
}

func rootNode(root *Path, msg *message) (node, bool) {
	if root == nil {
		return node{msg: msg}, true
	}
	v, ok := root.First(msg)
	return node{msg: msg, val: v, root: true}, ok
}

// applyState applies one rule: the fields it sets merge into the last known state (merge) or replace it.
func (s *Session) applyState(r *stateRule, msg *message) bool {
	n, ok := rootNode(r.root, msg)
	if !ok {
		return false
	}
	set := map[string]any{}
	for _, name := range r.fields {
		f := r.set[name]
		v, found := n.first(f.path)
		if !found {
			continue
		}
		cv, ok := coerce(v, f.typ, f.enum)
		if !ok {
			s.stats.FieldsDropped++
			continue
		}
		set[name] = cv
	}
	if len(set) == 0 {
		return false
	}
	rs := s.res[r.res.key]
	if r.merge && rs.state != nil {
		next := make(map[string]any, len(rs.state)+len(set))
		for k, v := range rs.state {
			next[k] = v
		}
		for k, v := range set {
			next[k] = v
		}
		set = next
	}
	if rs.state != nil && jsonEqual(map[string]any(rs.state), map[string]any(set)) {
		// Unchanged; a repeat still confirms a state-confirmed command below, so report it as applied.
		return true
	}
	rs.state = set
	rs.dirty = true
	return true
}

// confirmByState completes commands confirmed by state whose field now holds the expected value.
func (s *Session) confirmByState(res *resourceSpec, out *Output) {
	rs := s.res[res.key]
	for id, pc := range s.pending {
		if pc.cmd.confirm.kind != ConfirmState || pc.cmd.res != res {
			continue
		}
		if v, ok := rs.state[pc.cmd.confirm.field]; ok && jsonEqual(v, pc.equals) {
			delete(s.pending, id)
			ackFrame(out, id, "done", map[string]any{"state": copyState(rs.state)}, "")
		}
	}
}

func copyState(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// flushStates sends a state frame for every changed resource whose last one is at least StateInterval old.
func (s *Session) flushStates(now time.Time, out *Output) {
	for _, res := range s.m.resources {
		rs := s.res[res.key]
		if !rs.dirty || (!rs.lastSent.IsZero() && now.Sub(rs.lastSent) < StateInterval) {
			continue
		}
		rs.dirty = false
		if res.stateSchema != nil {
			if err := res.stateSchema.Validate(plain(rs.state)); err != nil {
				s.stats.StatesInvalid++
				continue
			}
		}
		rs.lastSent = now
		s.sseq++
		out.frame(struct {
			V        int            `json:"v"`
			Type     string         `json:"type"`
			Resource string         `json:"resource"`
			State    map[string]any `json:"state"`
			SSeq     int64          `json:"sseq"`
		}{ProtocolVersion, "state", res.key, rs.state, s.sseq})
	}
}

// takeEvent turns a matching publish into events: one per each item, deduped by topic and payload hash.
func (s *Session) takeEvent(ev *eventSpec, msg *message, now time.Time, out *Output) {
	if ev.dedupe > 0 {
		sum := sha256.Sum256(msg.raw)
		key := ev.res.key + "\x00" + ev.name + "\x00" + msg.topic + "\x00" + hex.EncodeToString(sum[:])
		if until, ok := s.dedupe[key]; ok && now.Before(until) {
			s.stats.EventsDuplicate++
			return
		}
		s.dedupe[key] = now.Add(ev.dedupe)
	}
	n, ok := rootNode(ev.root, msg)
	if !ok {
		return
	}
	items := []node{n}
	if ev.each != nil {
		var vals []any
		if n.root {
			vals = ev.each.evalValue(n.val)
		} else {
			vals = ev.each.Eval(msg)
		}
		items = items[:0]
		for _, v := range vals {
			items = append(items, node{msg: msg, val: v, root: true})
		}
	}
	for _, it := range items {
		payload := map[string]any{}
		for _, name := range ev.fields {
			f := ev.payload[name]
			v, found := it.first(f.path)
			if !found {
				continue
			}
			cv, ok := coerce(v, f.typ, f.enum)
			if !ok {
				s.stats.FieldsDropped++
				continue
			}
			payload[name] = cv
		}
		var ts int64
		if ev.ts != nil {
			if v, found := it.first(ev.ts.path); found {
				if ms, ok := timeMillis(v, ev.ts.unit); ok {
					ts = ms
				} else {
					s.stats.FieldsDropped++
				}
			}
		}
		if ev.schema != nil {
			if err := ev.schema.Validate(plain(payload)); err != nil {
				s.stats.EventsInvalid++
				continue
			}
		}
		e := earlyEvent{res: ev.res.key, event: ev.name, payload: payload, ts: ts}
		if !s.ready {
			if len(s.early) >= maxEarlyEvents {
				s.stats.EventsEarlyDropped++
				continue
			}
			s.early = append(s.early, e)
			continue
		}
		s.eventFrame(e, out)
	}
}

func (s *Session) eventFrame(e earlyEvent, out *Output) {
	s.n++
	out.frame(struct {
		V        int            `json:"v"`
		Type     string         `json:"type"`
		ID       string         `json:"id"`
		Resource string         `json:"resource"`
		Event    string         `json:"event"`
		Payload  map[string]any `json:"payload"`
		TS       int64          `json:"ts,omitempty"`
	}{ProtocolVersion, "event", s.recordID(), e.res, e.event, e.payload, e.ts})
}

// recordID is "<generation>.<epoch>.<n>": the session epoch stands in for the boot (spec 14.1).
func (s *Session) recordID() string {
	return strconv.FormatInt(s.generation, 10) + "." + strconv.FormatInt(s.epoch, 10) + "." + strconv.FormatInt(s.n, 10)
}

// ---------------------------------------------------------------------------------------------------------------
// Time.

// Tick sends coalesced states that are now due and ends confirmations past timeout_s (unknown, no_ack).
func (s *Session) Tick(now time.Time) Output {
	var out Output
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ready {
		s.flushStates(now, &out)
	}
	for id, pc := range s.pending {
		if !now.Before(pc.deadline) {
			delete(s.pending, id)
			out.Unconfirmed = append(out.Unconfirmed, Unconfirmed{ID: id, Seq: pc.seq, Reason: ReasonNoAck})
		}
	}
	for k, until := range s.dedupe {
		if !now.Before(until) {
			delete(s.dedupe, k)
		}
	}
	return out
}

// NextTick is when Tick next has work; zero when nothing waits.
func (s *Session) NextTick() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	var next time.Time
	earlier := func(t time.Time) {
		if next.IsZero() || t.Before(next) {
			next = t
		}
	}
	if s.ready {
		for _, rs := range s.res {
			if rs.dirty {
				earlier(rs.lastSent.Add(StateInterval))
			}
		}
	}
	for _, pc := range s.pending {
		earlier(pc.deadline)
	}
	return next
}

// plain converts json.Number values to float64 for schema validation.
func plain(v any) any {
	switch x := v.(type) {
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			return string(x)
		}
		return f
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = plain(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = plain(e)
		}
		return out
	}
	return v
}

// topicMatch is MQTT filter matching: + is one level, # the rest (including none: "a/#" matches "a").
func topicMatch(filter, topic string) bool {
	if filter == "" {
		return false
	}
	f, t := strings.Split(filter, "/"), strings.Split(topic, "/")
	for i, l := range f {
		if l == "#" {
			return true
		}
		if i >= len(t) || (l != "+" && l != t[i]) {
			return false
		}
	}
	return len(f) == len(t)
}

// String names the session for logs.
func (s *Session) String() string {
	return fmt.Sprintf("edgeadapt session %s (%s)", s.m.EndpointID, s.m.Lib())
}
