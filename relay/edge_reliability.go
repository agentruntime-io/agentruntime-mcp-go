package relay

// Edge reliability, Phase A (monorepo docs/architecture/EDGE_RELIABILITY_SPEC.md), the relay's part (R4): protocol
// v2 frames from the device that the session in edge_conn.go hands here.
//
//   - Outbox records (event, history state, events_dropped) carry an id "<generation>.<boot>.<hseq>". The relay
//     checks each, batches the checked ones per connection (32, or 100 ms) into one EdgeBackend.Events call and then
//     answers one event_ack: stored and duplicate ids, and refused ids with their code (its own refusals ride in the
//     same frame). event_ack is final for the device. When the backend fails, nothing is acked: each record gets
//     error unavailable with retry_after_ms, and the device keeps it and sends it again (section 5.3). The relay
//     never drops a record it did not refuse.
//   - Rate limits per connection: live records 10/s burst 50, replayed records (replay: true) 20/s burst 50, both
//     answered rate_limited; a server-wide replay bucket (RELAY_EDGE_REPLAY_PER_S, default 500/s) answers slow_down.
//   - stage, outcome and acks nobody waits for, and device refusals, are reported with EdgeBackend.CommandReport;
//     an answer with retire sends journal_ack.
//   - Recheck: the welcome carries the first batch; each frame is reported to RecheckNext once every item is
//     answered, or after 30 s when some are, or after 60 s when none are (the attempt then counts as completed), and
//     the next batch goes out in a recheck frame until control answers none.
//   - health frames are forwarded at most every 5 minutes per endpoint (a changed degraded list after 10 s).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// EdgeReplayRate and EdgeReplayBurst are the per-connection replay bucket (records sent with replay: true).
	EdgeReplayRate  = 20.0
	EdgeReplayBurst = 50.0
	// EdgeEventWindow is how many outbox records a device may have unacked in flight (welcome limits).
	EdgeEventWindow = 8
	// EdgeDefaultReplayPerSecond is the server-wide replay bucket (ServerConfig.EdgeReplayPerSecond).
	EdgeDefaultReplayPerSecond = 500
	// EdgeReportExpired is the report the relay makes for a command it did not send because its admission deadline
	// was under 500 ms.
	EdgeReportExpired = "expired"

	edgeBatchMax           = 32
	edgeBatchWait          = 100 * time.Millisecond
	edgeUnavailableRetry   = 30 * time.Second
	edgeSlowDownMin        = time.Second
	edgeSlowDownMax        = 10 * time.Second
	edgeRateLimitedRetry   = time.Second
	edgeHealthInterval     = 5 * time.Minute
	edgeHealthMinInterval  = 10 * time.Second
	edgeSentMemory         = 256
	edgeMinAdmission       = 500 * time.Millisecond
	edgeRecheckWait        = 30 * time.Second
	edgeRecheckComplete    = 60 * time.Second
	edgeMaxRecheckItems    = 32
	edgeMaxStorageBytes    = 4 * 1024
	edgeMaxDropRanges      = 64
	edgeMaxClockAhead      = 5 * time.Minute
	edgeMaxClockBehind     = 30 * 24 * time.Hour
	edgeMaxAge             = 7 * 24 * time.Hour
	edgeReportAttempts     = 2
	edgeReportRetryBackoff = time.Second
	edgeMaxUint32          = 1<<32 - 1
	edgeMaxHSeq            = 1<<53 - 1
)

var edgeJournalIDPattern = regexp.MustCompile(`^[0-9a-f]{8}$`)

// ---------------------------------------------------------------------------------------------------------------
// Small JSON readers.

// rawBool reads an optional boolean: absent or null is false; anything else that is not a boolean is not ok.
func rawBool(raw json.RawMessage) (bool, bool) {
	if absentJSON(raw) {
		return false, true
	}
	var b bool
	if json.Unmarshal(raw, &b) != nil {
		return false, false
	}
	return b, true
}

// rawOptBool reads an optional boolean and keeps "absent" apart (nil).
func rawOptBool(raw json.RawMessage) (*bool, bool) {
	if absentJSON(raw) {
		return nil, true
	}
	var b bool
	if json.Unmarshal(raw, &b) != nil {
		return nil, false
	}
	return &b, true
}

// rawInt reads an optional whole number in [lo, hi]: present reports whether it was there.
func rawInt(raw json.RawMessage, lo, hi int64) (v int64, present, ok bool) {
	if absentJSON(raw) {
		return 0, false, true
	}
	t := strings.TrimSpace(string(raw))
	n, err := strconv.ParseInt(t, 10, 64)
	if err != nil || n < lo || n > hi {
		return 0, true, false
	}
	return n, true, true
}

func isStaleSession(err error) bool {
	if errors.Is(err, ErrEdgeStaleSession) {
		return true
	}
	var refusal *EdgeRefusal
	return errors.As(err, &refusal) && refusal.Code == EdgeCodeStaleSession
}

// closeStale closes a connection whose session control says is stale (section 8.2).
func (ec *edgeConn) closeStale(what string) {
	log.Printf("relay: edge endpoint %s: %s answered stale_session; closing the connection (replaced)", ec.ep.EndpointID, what)
	go ec.closeWithReason(EdgeCloseReplaced)
}

// ---------------------------------------------------------------------------------------------------------------
// hello.device (section 2.1).

type edgeDeviceV2 struct {
	Boot       int64
	Generation int64
	Storage    json.RawMessage
}

// parseEdgeDeviceV2 checks the reliability fields of a hello's device block (already shape-checked by
// parseEdgeDevice): boot and generation are u32, journal {"id": 8 hex, "slots": 4..64}, outbox {"ram": N,
// "persistent": N} and storage an object.
func parseEdgeDeviceV2(device json.RawMessage) (edgeDeviceV2, error) {
	var out edgeDeviceV2
	if device == nil {
		return out, nil
	}
	var d map[string]json.RawMessage
	if json.Unmarshal(device, &d) != nil {
		return out, errors.New("device must be an object")
	}
	var ok bool
	if out.Boot, _, ok = rawInt(d["boot"], 0, edgeMaxUint32); !ok {
		return out, errors.New("device.boot must be a whole number from 0 to 4294967295")
	}
	if out.Generation, _, ok = rawInt(d["generation"], 0, edgeMaxUint32); !ok {
		return out, errors.New("device.generation must be a whole number from 0 to 4294967295")
	}
	if raw := d["journal"]; !absentJSON(raw) {
		var j map[string]json.RawMessage
		if !isJSONObject(raw) || json.Unmarshal(raw, &j) != nil {
			return out, errors.New(`device.journal must be {"id","slots"}`)
		}
		id, _ := rawString(j["id"])
		if _, present, sok := rawInt(j["slots"], 4, 64); !edgeJournalIDPattern.MatchString(id) || !present || !sok {
			return out, errors.New(`device.journal must be {"id": 8 lower-case hex characters, "slots": 4 to 64}`)
		}
	}
	if raw := d["outbox"]; !absentJSON(raw) {
		var o map[string]json.RawMessage
		if !isJSONObject(raw) || json.Unmarshal(raw, &o) != nil {
			return out, errors.New(`device.outbox must be {"ram": N, "persistent": N}`)
		}
		for _, k := range []string{"ram", "persistent"} {
			if _, _, ok := rawInt(o[k], 0, 1<<20); !ok {
				return out, fmt.Errorf("device.outbox.%s must be a whole number", k)
			}
		}
	}
	if raw := d["storage"]; !absentJSON(raw) {
		if err := checkStorage(raw); err != nil {
			return out, fmt.Errorf("device.%v", err)
		}
		out.Storage = append(json.RawMessage(nil), raw...)
	}
	return out, nil
}

// checkStorage checks a storage health block (section 5.7): an object of at most 4 KB whose degraded, when present,
// is an array of names.
func checkStorage(raw json.RawMessage) error {
	if !isJSONObject(raw) || len(raw) > edgeMaxStorageBytes {
		return fmt.Errorf("storage must be an object of at most %d bytes", edgeMaxStorageBytes)
	}
	var probe struct {
		Degraded []string `json:"degraded"`
	}
	if json.Unmarshal(raw, &probe) != nil {
		return errors.New("storage.degraded must be an array of names")
	}
	return nil
}

// storageDegraded is the storage block's degraded list, sorted and joined: what decides an early health forward.
func storageDegraded(raw json.RawMessage) string {
	var probe struct {
		Degraded []string `json:"degraded"`
	}
	_ = json.Unmarshal(raw, &probe)
	sort.Strings(probe.Degraded)
	return strings.Join(probe.Degraded, ",")
}

// ---------------------------------------------------------------------------------------------------------------
// Outbox records.

type edgeRefusedRecord struct {
	ID   string `json:"id"`
	Code string `json:"code"`
}

type edgeEventAckFrame struct {
	V       int                 `json:"v"`
	Type    string              `json:"type"`
	IDs     []string            `json:"ids"`
	Refused []edgeRefusedRecord `json:"refused,omitempty"`
}

// edgeBatch holds the checked records and the relay's refusals of one connection until the next Events call.
type edgeBatch struct {
	mu      sync.Mutex
	events  []EdgeEvent
	refused []edgeRefusedRecord
	timer   *time.Timer
}

// parseRecordID reads "<generation>.<boot>.<hseq>".
func parseRecordID(id string) (gen, boot, hseq int64, ok bool) {
	parts := strings.Split(id, ".")
	if len(parts) != 3 {
		return 0, 0, 0, false
	}
	nums := [3]int64{}
	limits := [3]int64{edgeMaxUint32, edgeMaxUint32, edgeMaxHSeq}
	for i, p := range parts {
		if p == "" || len(p) > 16 || (len(p) > 1 && p[0] == '0') {
			return 0, 0, 0, false
		}
		n, err := strconv.ParseInt(p, 10, 64)
		if err != nil || n < 0 || n > limits[i] {
			return 0, 0, 0, false
		}
		nums[i] = n
	}
	if nums[2] < 1 {
		return 0, 0, 0, false
	}
	return nums[0], nums[1], nums[2], true
}

// occurredAt works out when a record happened (section 5.4): the device clock when ts is plausible, else the
// device's uptime age, else the time it was received.
func occurredAt(m map[string]json.RawMessage, received time.Time) (time.Time, string, bool) {
	ts, hasTS, ok1 := rawInt(m["ts"], 0, 1<<62)
	age, hasAge, ok2 := rawInt(m["age_ms"], 0, 1<<62)
	if !ok1 || !ok2 {
		return time.Time{}, "", false
	}
	if hasTS {
		at := time.UnixMilli(ts)
		if !at.Before(received.Add(-edgeMaxClockBehind)) && !at.After(received.Add(edgeMaxClockAhead)) {
			return at, EdgeOccurredDeviceClock, true
		}
	}
	if hasAge && time.Duration(age)*time.Millisecond <= edgeMaxAge {
		return received.Add(-time.Duration(age) * time.Millisecond), EdgeOccurredDeviceUptime, true
	}
	return received, EdgeOccurredReceived, true
}

// admitRecord runs the checks every outbox record shares: the session is ready, the id is a record id, replay is a
// boolean, and the record is within its rate limits (the live bucket unless liveBucket is false: live history
// states take the per-resource state limit instead). Refusals here are transient error frames: the device keeps
// the record. ok false: the frame was answered.
func (ec *edgeConn) admitRecord(m map[string]json.RawMessage, id, frameType string, at time.Time, liveBucket bool) (gen, boot, hseq int64, replay, ok bool) {
	if !ec.isReady() {
		ec.sendError("not_ready", "send hello and wait for welcome first", id, frameType)
		return
	}
	var idOK bool
	if gen, boot, hseq, idOK = parseRecordID(id); !idOK {
		ec.sendError("invalid_event_id", `the id must be "<generation>.<boot>.<hseq>" (whole numbers, hseq from 1)`, id, frameType)
		return
	}
	replay, rok := rawBool(m["replay"])
	if !rok {
		ec.batchRefuse(id, "invalid_event")
		return
	}
	if replay || liveBucket {
		if took, wait := ec.lim.takeRecord(replay, at); !took {
			retry := max(wait, edgeRateLimitedRetry)
			ec.sendErrorRetry("rate_limited", "over the record rate (live 10/s burst 50, replay 20/s burst 50)", id, frameType, retry)
			return
		}
	}
	if replay {
		if took, wait := ec.s.takeServerReplay(at); !took {
			ec.sendErrorRetry("slow_down", "the platform takes fewer replayed records now", id, frameType, min(max(wait, edgeSlowDownMin), edgeSlowDownMax))
			return
		}
	}
	return gen, boot, hseq, replay, true
}

func (ec *edgeConn) onEvent(m map[string]json.RawMessage, id string, at time.Time) {
	gen, boot, hseq, replay, ok := ec.admitRecord(m, id, "event", at, true)
	if !ok {
		return
	}
	resource, ok1 := rawString(m["resource"])
	name, ok2 := rawString(m["event"])
	key, ok3 := rawString(m["key"])
	occurred, source, ok4 := occurredAt(m, at)
	if !ok1 || !ok2 || !ok3 || !ok4 || len(key) > edgeMaxEventKeyBytes {
		ec.batchRefuse(id, "invalid_event")
		return
	}
	r := ec.resource(resource)
	if r == nil {
		ec.batchRefuse(id, "unknown_resource")
		return
	}
	schema, declared := r.events[name]
	if !declared {
		ec.batchRefuse(id, "unknown_event")
		return
	}
	if r.eventErrs[name] != nil {
		ec.batchRefuse(id, "invalid_payload")
		return
	}
	payload := m["payload"]
	if absentJSON(payload) {
		payload = json.RawMessage(`{}`)
	}
	if validateEdgeJSON(schema, payload) != nil {
		ec.batchRefuse(id, "invalid_payload")
		return
	}
	ec.batchAdd(EdgeEvent{ID: id, Generation: gen, Boot: boot, HSeq: hseq, Kind: EdgeKindEvent, ResourceID: r.r.ID, Resource: resource, Event: name,
		Key: key, EventKey: ec.eventKey(key, id), Payload: payload, OccurredAt: occurred, OccurredAtSource: source, ReceivedAt: at, Replayed: replay})
}

func (ec *edgeConn) eventKey(key, id string) string {
	if key != "" {
		return ec.ep.EndpointID + ":" + key
	}
	return ec.ep.EndpointID + ":" + id
}

// onEventsDropped takes a drop report: an outbox record about records the device dropped (section 5.2).
func (ec *edgeConn) onEventsDropped(m map[string]json.RawMessage, id string, at time.Time) {
	gen, boot, hseq, replay, ok := ec.admitRecord(m, id, "events_dropped", at, true)
	if !ok {
		return
	}
	resource, ok1 := rawString(m["resource"])
	name, ok2 := rawString(m["event"])
	reason, ok3 := rawString(m["reason"])
	count, cPresent, ok4 := rawInt(m["count"], 1, edgeMaxHSeq)
	occurred, source, ok5 := occurredAt(m, at)
	var ranges [][2]int64
	rangesOK := json.Unmarshal(m["ranges"], &ranges) == nil && len(ranges) > 0 && len(ranges) <= edgeMaxDropRanges
	for _, rg := range ranges {
		if rg[0] < 1 || rg[1] < rg[0] || rg[1] > edgeMaxHSeq {
			rangesOK = false
		}
	}
	if !ok1 || !ok2 || !ok3 || !ok4 || !cPresent || !ok5 || !rangesOK || (reason != "overflow" && reason != "expired" && reason != "sleep") {
		ec.batchRefuse(id, "invalid_event")
		return
	}
	r := ec.resource(resource)
	if r == nil {
		ec.batchRefuse(id, "unknown_resource")
		return
	}
	if _, declared := r.events[name]; !declared {
		ec.batchRefuse(id, "unknown_event")
		return
	}
	ec.batchAdd(EdgeEvent{ID: id, Generation: gen, Boot: boot, HSeq: hseq, Kind: EdgeKindDropped, ResourceID: r.r.ID, Resource: resource, Event: name,
		EventKey: ec.eventKey("", id), Payload: json.RawMessage(`{}`), OccurredAt: occurred, OccurredAtSource: source, ReceivedAt: at, Replayed: replay,
		Dropped: &EdgeEventsDropped{Ranges: ranges, Count: count, Reason: reason}})
}

// onState takes a state frame: a plain report (latest wins, ordered by sseq) goes to State; a history state
// (history: true, with a record id) is an outbox record, acked like an event (section 6.2).
func (ec *edgeConn) onState(m map[string]json.RawMessage, id string, at time.Time) {
	history, hok := rawBool(m["history"])
	if !hok {
		ec.sendError("invalid_state", "history must be a boolean", id, "state")
		return
	}
	if history {
		ec.onHistoryState(m, id, at)
		return
	}
	if !ec.isReady() {
		ec.sendError("not_ready", "send hello and wait for welcome first", id, "state")
		return
	}
	resource, ok := rawString(m["resource"])
	if !ok {
		ec.sendError("invalid_state", "resource must be a string", id, "state")
		return
	}
	sseq, present, sok := rawInt(m["sseq"], 0, edgeMaxHSeq)
	occurred, source, tok := occurredAt(m, at)
	if !present || !sok || !tok {
		ec.sendError("invalid_state", "sseq must be a whole number; age_ms and ts whole numbers when sent", id, "state")
		return
	}
	r := ec.resource(resource)
	if r == nil {
		ec.sendError("unknown_resource", "resource not accepted", id, "state")
		return
	}
	if !ec.lim.takeState(resource, at) {
		ec.sendError("rate_limited", "at most 1 state update per second per resource", id, "state")
		return
	}
	state := m["state"]
	if code, msg := stateProblem(r, state); code != "" {
		ec.sendError(code, msg, id, "state")
		return
	}
	ec.mu.Lock()
	epoch, generation, boot := ec.epoch, ec.generation, ec.boot
	ec.mu.Unlock()
	st := EdgeState{ResourceID: r.r.ID, Resource: resource, State: state, ReceivedAt: at, Epoch: epoch, Generation: generation, Boot: boot, SSeq: sseq,
		OccurredAt: occurred, OccurredAtSource: source}
	if !ec.enqueue(func(ctx context.Context) {
		err := ec.s.Config.EdgeBackend.State(ctx, ec.ep, st)
		switch {
		case err == nil:
		case isStaleSession(err):
			ec.closeStale("state")
		default:
			ec.backendRefused(err, id, "state")
		}
	}) {
		ec.sendErrorRetry("slow_down", "too many frames waiting; slow down", id, "state", edgeSlowDownMin)
	}
}

// stateProblem checks a state against the resource's state_schema: "" when it passes.
func stateProblem(r *edgeRes, state json.RawMessage) (code, msg string) {
	switch {
	case absentJSON(r.r.Capabilities.StateSchema):
		return "invalid_state", "the resource declares no state_schema"
	case r.stateErr != nil:
		return "invalid_state", "the resource's state_schema cannot be checked"
	case absentJSON(state):
		return "invalid_state", "state is missing"
	}
	if err := validateEdgeJSON(r.state, state); err != nil {
		return "invalid_state", truncate(err.Error(), 500)
	}
	return "", ""
}

func (ec *edgeConn) onHistoryState(m map[string]json.RawMessage, id string, at time.Time) {
	gen, boot, hseq, replay, ok := ec.admitRecord(m, id, "state", at, false)
	if !ok {
		return
	}
	resource, ok1 := rawString(m["resource"])
	occurred, source, ok2 := occurredAt(m, at)
	if !ok1 || !ok2 {
		ec.batchRefuse(id, "invalid_state")
		return
	}
	r := ec.resource(resource)
	if r == nil {
		ec.batchRefuse(id, "unknown_resource")
		return
	}
	if !replay && !ec.lim.takeState(resource, at) {
		ec.sendErrorRetry("rate_limited", "at most 1 state update per second per resource", id, "state", edgeRateLimitedRetry)
		return
	}
	state := m["state"]
	if code, _ := stateProblem(r, state); code != "" {
		ec.batchRefuse(id, code)
		return
	}
	ec.batchAdd(EdgeEvent{ID: id, Generation: gen, Boot: boot, HSeq: hseq, Kind: EdgeKindState, ResourceID: r.r.ID, Resource: resource,
		EventKey: ec.eventKey("", id), Payload: state, OccurredAt: occurred, OccurredAtSource: source, ReceivedAt: at, Replayed: replay})
}

// backendRefused tells the device that a plain state did not go through. Plain state is not an outbox record: the
// device reports its latest state again on its next change or connection.
func (ec *edgeConn) backendRefused(err error, id, frameType string) {
	var refusal *EdgeRefusal
	if errors.As(err, &refusal) && refusal.Code != "" {
		ec.sendError(refusal.Code, refusal.Message, id, frameType)
		return
	}
	log.Printf("relay: edge endpoint %s: %s not delivered: %v", ec.ep.EndpointID, frameType, err)
	ec.sendErrorRetry("unavailable", "the platform could not take this "+frameType+" now", id, frameType, edgeUnavailableRetry)
}

// batchAdd adds a checked record to the connection's batch: sent at 32 records, or 100 ms after the first. A record
// whose id the batch already holds (a resend, an MQTT QoS 1 duplicate) is answered by that one's ack.
func (ec *edgeConn) batchAdd(ev EdgeEvent) {
	ec.batchPut(func(b *edgeBatch) {
		if !b.holdsLocked(ev.ID) {
			b.events = append(b.events, ev)
		}
	})
}

// batchRefuse adds a refusal the relay found to the next event_ack (final for the device).
func (ec *edgeConn) batchRefuse(id, code string) {
	ec.batchPut(func(b *edgeBatch) {
		if !b.holdsLocked(id) {
			b.refused = append(b.refused, edgeRefusedRecord{ID: id, Code: code})
		}
	})
}

func (b *edgeBatch) holdsLocked(id string) bool {
	for _, ev := range b.events {
		if ev.ID == id {
			return true
		}
	}
	for _, r := range b.refused {
		if r.ID == id {
			return true
		}
	}
	return false
}

func (ec *edgeConn) batchPut(add func(b *edgeBatch)) {
	b := &ec.batch
	b.mu.Lock()
	add(b)
	n := len(b.events) + len(b.refused)
	if n >= edgeBatchMax {
		events, refused := b.takeLocked()
		b.mu.Unlock()
		ec.dispatchBatch(events, refused)
		return
	}
	if b.timer == nil {
		wait := ec.s.edgeBatchWait
		if wait <= 0 {
			wait = edgeBatchWait
		}
		b.timer = time.AfterFunc(wait, ec.flushBatch)
	}
	b.mu.Unlock()
}

func (b *edgeBatch) takeLocked() ([]EdgeEvent, []edgeRefusedRecord) {
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	events, refused := b.events, b.refused
	b.events, b.refused = nil, nil
	return events, refused
}

// flushBatch sends what the batch holds now.
func (ec *edgeConn) flushBatch() {
	ec.batch.mu.Lock()
	events, refused := ec.batch.takeLocked()
	ec.batch.mu.Unlock()
	ec.dispatchBatch(events, refused)
}

// dispatchBatch queues one Events call for events and answers the device with one event_ack.
func (ec *edgeConn) dispatchBatch(events []EdgeEvent, refused []edgeRefusedRecord) {
	if len(events) == 0 && len(refused) == 0 {
		return
	}
	epoch := ec.sessionEpoch()
	job := func(ctx context.Context) {
		var acked []string
		refusals := refused
		if len(events) > 0 {
			receipts, err := ec.s.Config.EdgeBackend.Events(ctx, ec.ep, epoch, events)
			if err != nil {
				if isStaleSession(err) {
					ec.closeStale("events")
				}
				log.Printf("relay: edge endpoint %s: %d records not stored (the device keeps them): %v", ec.ep.EndpointID, len(events), err)
				for _, ev := range events {
					ec.sendErrorRetry("unavailable", "the platform could not store this record now; send it again", ev.ID, "", edgeUnavailableRetry)
				}
			} else {
				byID := make(map[string]EdgeEventReceipt, len(receipts))
				for _, r := range receipts {
					byID[r.ID] = r
				}
				for _, ev := range events {
					r, ok := byID[ev.ID]
					switch {
					case ok && (r.Status == EdgeEventStored || r.Status == EdgeEventDuplicate):
						acked = append(acked, ev.ID)
					case ok && r.Status == EdgeEventRefused:
						code := r.Code
						if code == "" {
							code = "invalid_event"
						}
						refusals = append(refusals, edgeRefusedRecord{ID: ev.ID, Code: code})
					default:
						ec.sendErrorRetry("unavailable", "the platform did not answer for this record; send it again", ev.ID, "", edgeUnavailableRetry)
					}
				}
			}
		}
		ec.sendEventAck(acked, refusals)
	}
	if !ec.enqueue(job) {
		// The queue is full: nothing is stored, so nothing is acked; the device sends the records again.
		for _, ev := range events {
			ec.sendErrorRetry("slow_down", "too many frames waiting; send it again", ev.ID, "", edgeSlowDownMin)
		}
		ec.sendEventAck(nil, refused)
	}
}

// sendEventAck sends event_ack frames, at most 32 ids and 32 refusals each.
func (ec *edgeConn) sendEventAck(ids []string, refused []edgeRefusedRecord) {
	for len(ids) > 0 || len(refused) > 0 {
		f := edgeEventAckFrame{V: EdgeProtocolVersion, Type: "event_ack", IDs: []string{}}
		n := min(len(ids), edgeBatchMax)
		f.IDs, ids = append(f.IDs, ids[:n]...), ids[n:]
		k := min(len(refused), edgeBatchMax)
		if k > 0 {
			f.Refused, refused = refused[:k], refused[k:]
		}
		if err := ec.base.Send(mustJSON(f)); err != nil {
			return
		}
	}
}

// takeServerReplay spends one token of the server-wide replay bucket.
func (s *Server) takeServerReplay(at time.Time) (bool, time.Duration) {
	t := s.edgeTable()
	t.replayMu.Lock()
	defer t.replayMu.Unlock()
	if t.replay.rate == 0 {
		rate := float64(s.Config.EdgeReplayPerSecond)
		if rate <= 0 {
			rate = EdgeDefaultReplayPerSecond
		}
		t.replay = newEdgeBucket(rate, rate, at)
	}
	return t.replay.take(at)
}

// ---------------------------------------------------------------------------------------------------------------
// Health (section 5.7).

func (ec *edgeConn) onHealth(m map[string]json.RawMessage, id string, at time.Time) {
	if !ec.isReady() {
		ec.sendError("not_ready", "send hello and wait for welcome first", id, "health")
		return
	}
	storage := m["storage"]
	if err := checkStorage(storage); err != nil {
		ec.sendError("invalid_health", err.Error(), id, "health")
		return
	}
	storage = append(json.RawMessage(nil), storage...)
	ec.mu.Lock()
	ec.storage = storage
	epoch := ec.epoch
	ec.mu.Unlock()
	if !ec.lim.takeHealth(storageDegraded(storage), at) {
		return // at most every 5 minutes per endpoint; the latest block still rides on the next seen report
	}
	ec.enqueue(func(ctx context.Context) {
		err := ec.s.Config.EdgeBackend.Health(ctx, ec.ep, epoch, storage)
		switch {
		case err == nil:
		case isStaleSession(err):
			ec.closeStale("health")
		default:
			log.Printf("relay: edge endpoint %s: storage health not stored: %v", ec.ep.EndpointID, err)
		}
	})
}

// ---------------------------------------------------------------------------------------------------------------
// Command reports, outcomes and journal_ack.

// Outcome statuses of the outcome frame (section 2.1).
var edgeOutcomeStatuses = map[string]bool{"done": true, "failed": true, "executing": true, "not_executed": true, "forgotten": true}

// onOutcome takes the device's answer to one recheck item and reports it.
func (ec *edgeConn) onOutcome(m map[string]json.RawMessage, id string) {
	if !ec.isReady() {
		ec.sendError("not_ready", "send hello and wait for welcome first", id, "outcome")
		return
	}
	status, sok := rawString(m["status"])
	seq, _, qok := rawInt(m["seq"], 0, 1<<62)
	interrupted, iok := rawBool(m["interrupted"])
	resolved, rok := rawBool(m["resolved"])
	recorded, cok := rawOptBool(m["recorded"])
	if (id == "" && seq <= 0) || !sok || !edgeOutcomeStatuses[status] || !qok || !iok || !rok || !cok {
		ec.sendError("invalid_outcome", "an outcome needs id, seq and status done, failed, executing, not_executed or forgotten", id, "outcome")
		return
	}
	r := EdgeCommandReport{ID: id, Seq: seq, Recorded: recorded}
	if r.Seq == 0 {
		r.Seq = ec.seqOf(id)
	}
	switch status {
	case "done", "failed":
		r.Report, r.Resolved = status, resolved
		if !absentJSON(m["result"]) {
			r.Result = m["result"]
		}
		if raw := m["error"]; !absentJSON(raw) {
			if s, ok := rawString(raw); ok {
				r.Error = s
			} else {
				r.Error = string(raw)
			}
		}
	case "executing":
		r.Report = EdgeReportRecheckExecuting
		if interrupted {
			r.Report = EdgeReportRecheckInterrupted
		}
	case "not_executed":
		r.Report = EdgeReportRecheckNotExecuted
	case "forgotten":
		r.Report = EdgeReportRecheckForgotten
	}
	if id != "" {
		ec.recheckAnswered(id)
	}
	ec.report(r, "outcome")
}

// report queues a CommandReport; an answer with retire sends journal_ack for the report's seq. A failure that is
// not a refusal is tried once more (the report may not have reached control).
func (ec *edgeConn) report(r EdgeCommandReport, what string) {
	epoch := ec.sessionEpoch()
	if !ec.enqueue(func(ctx context.Context) {
		var (
			ans EdgeReportAnswer
			err error
		)
		for attempt := 0; attempt < edgeReportAttempts; attempt++ {
			ans, err = ec.s.Config.EdgeBackend.CommandReport(ctx, ec.ep, epoch, r)
			var refusal *EdgeRefusal
			if err == nil || isStaleSession(err) || errors.As(err, &refusal) || ctx.Err() != nil {
				break
			}
			select {
			case <-time.After(edgeReportRetryBackoff):
			case <-ctx.Done():
			}
		}
		switch {
		case err == nil:
		case isStaleSession(err):
			ec.closeStale("a command report")
			return
		default:
			log.Printf("relay: edge endpoint %s: %s report %s of %s not recorded: %v", ec.ep.EndpointID, what, r.Report, truncate(r.ID, 64), err)
			return
		}
		if ans.Retire {
			seq := ans.Seq
			if seq == 0 {
				seq = r.Seq
			}
			if seq > 0 {
				_ = ec.sendJournalAck([]int64{seq})
			}
		}
	}) {
		log.Printf("relay: edge endpoint %s: %s report %s of %s dropped (job queue full)", ec.ep.EndpointID, what, r.Report, truncate(r.ID, 64))
	}
}

type edgeJournalAckFrame struct {
	V    int     `json:"v"`
	Type string  `json:"type"`
	Seqs []int64 `json:"seqs"`
}

// sendJournalAck sends a journal_ack frame.
func (ec *edgeConn) sendJournalAck(seqs []int64) error {
	if !ec.isReady() {
		return errors.New("the connection is not ready")
	}
	return ec.base.Send(mustJSON(edgeJournalAckFrame{V: EdgeProtocolVersion, Type: "journal_ack", Seqs: seqs}))
}

// ---------------------------------------------------------------------------------------------------------------
// Recheck frames (section 4.5).

type edgeRecheckState struct {
	ids      []string
	seqs     map[string]int64
	answered map[string]bool
	more     bool
	sentAt   time.Time
	timer    *time.Timer
}

type edgeRecheckFrameOut struct {
	V     int           `json:"v"`
	Type  string        `json:"type"`
	Items []EdgeRecheck `json:"items"`
	More  bool          `json:"more"`
}

// fitRecheck keeps as many recheck items as fit the device's largest frame (hello max_rx, compact protocol spec
// 3.8) next to n journal_ack seqs; cut is true when some were left for a later frame. Control answers the rest again
// in the next batch: they are still unknown.
func (ec *edgeConn) fitRecheck(items []EdgeRecheck, n int) ([]EdgeRecheck, bool) {
	ec.mu.Lock()
	maxRx := ec.maxRx
	ec.mu.Unlock()
	if maxRx <= 0 || len(items) == 0 {
		return items, false
	}
	// Compact: 21 bytes an item and 4 a seq after about 48 bytes of welcome; JSON: about 110 and 12 after 400.
	base, per, seqB := 400, 110, 12
	if ec.compact() {
		base, per, seqB = 48, 21, 4
	}
	fit := (maxRx - base - n*seqB) / per
	if fit < 1 {
		fit = 1
	}
	if fit >= len(items) {
		return items, false
	}
	return items[:fit], true
}

// fitJournalAck keeps as many journal_ack seqs (newest first) as fit next to an empty welcome in the device's
// largest frame; the device retires the rest when they come again, or never needs to (retiring frees a slot early).
func (ec *edgeConn) fitJournalAck(seqs []int64) []int64 {
	ec.mu.Lock()
	maxRx := ec.maxRx
	ec.mu.Unlock()
	if maxRx <= 0 {
		return seqs
	}
	base, per := 400, 12
	if ec.compact() {
		base, per = 48, 4
	}
	fit := max((maxRx-base)/per, 0)
	if c := 255; fit > c {
		fit = c
	}
	if fit < len(seqs) {
		return seqs[:fit]
	}
	return seqs
}

// cleanRecheck drops items without an id and repeated ids, and keeps at most 32.
func cleanRecheck(items []EdgeRecheck) []EdgeRecheck {
	out := make([]EdgeRecheck, 0, min(len(items), edgeMaxRecheckItems))
	seen := map[string]bool{}
	for _, it := range items {
		it.ID = strings.TrimSpace(it.ID)
		if it.ID == "" || seen[it.ID] {
			continue
		}
		seen[it.ID] = true
		out = append(out, it)
		if len(out) == edgeMaxRecheckItems {
			break
		}
	}
	return out
}

func (s *Server) recheckTimings() (wait, complete time.Duration) {
	wait, complete = s.edgeRecheckWait, s.edgeRecheckComplete
	if wait <= 0 {
		wait = edgeRecheckWait
	}
	if complete <= 0 {
		complete = edgeRecheckComplete
	}
	return
}

// trackRecheck makes items the session's recheck frame waiting for answers. With idleOnly it refuses (false) while
// another frame waits; otherwise it replaces that frame (a new session's welcome batch).
func (ec *edgeConn) trackRecheck(items []EdgeRecheck, more, idleOnly bool) bool {
	st := &edgeRecheckState{seqs: map[string]int64{}, answered: map[string]bool{}, more: more, sentAt: time.Now()}
	for _, it := range items {
		st.ids = append(st.ids, it.ID)
		st.seqs[it.ID] = it.Seq
	}
	wait, _ := ec.s.recheckTimings()
	ec.mu.Lock()
	defer ec.mu.Unlock()
	if old := ec.recheck; old != nil {
		if idleOnly {
			return false
		}
		if old.timer != nil {
			old.timer.Stop()
		}
	}
	ec.recheck = st
	st.timer = time.AfterFunc(wait, func() { ec.recheckDue(st) })
	return true
}

// sendRecheck sends a recheck frame and waits for its answers. It refuses while another frame waits.
func (ec *edgeConn) sendRecheck(items []EdgeRecheck, more bool) error {
	items, cut := ec.fitRecheck(cleanRecheck(items), 0)
	more = more || cut
	if len(items) == 0 {
		return errors.New("no recheck items")
	}
	if !ec.trackRecheck(items, more, true) {
		return errors.New("a recheck frame of this session still waits for answers")
	}
	if err := ec.base.Send(mustJSON(edgeRecheckFrameOut{V: EdgeProtocolVersion, Type: "recheck", Items: items, More: more})); err != nil {
		ec.stopRecheck()
		return err
	}
	return nil
}

// recheckAnswered marks id answered in the waiting recheck frame; the frame is done once every item is.
func (ec *edgeConn) recheckAnswered(id string) {
	ec.mu.Lock()
	st := ec.recheck
	if st == nil {
		ec.mu.Unlock()
		return
	}
	if _, ok := st.seqs[id]; !ok {
		ec.mu.Unlock()
		return
	}
	st.answered[id] = true
	all := len(st.answered) == len(st.ids)
	ec.mu.Unlock()
	if all {
		ec.finishRecheck(st)
	}
}

// recheckDue runs 30 s after a frame went out: with an answer the frame is done; without one it waits until 60 s
// after sending, when the attempt counts as completed anyway (the session stayed up).
func (ec *edgeConn) recheckDue(st *edgeRecheckState) {
	_, complete := ec.s.recheckTimings()
	ec.mu.Lock()
	if ec.recheck != st {
		ec.mu.Unlock()
		return
	}
	answered := len(st.answered) > 0
	if !answered {
		if left := complete - time.Since(st.sentAt); left > 0 {
			st.timer = time.AfterFunc(left, func() { ec.finishRecheck(st) })
			ec.mu.Unlock()
			return
		}
	}
	ec.mu.Unlock()
	ec.finishRecheck(st)
}

// finishRecheck reports the frame to RecheckNext and sends the next batch, if any.
func (ec *edgeConn) finishRecheck(st *edgeRecheckState) {
	_, complete := ec.s.recheckTimings()
	ec.mu.Lock()
	if ec.recheck != st {
		ec.mu.Unlock()
		return
	}
	ec.recheck = nil
	if st.timer != nil {
		st.timer.Stop()
	}
	frame := EdgeRecheckFrame{Items: append([]string(nil), st.ids...), Answered: []string{}}
	for _, id := range st.ids {
		if st.answered[id] {
			frame.Answered = append(frame.Answered, id)
		}
	}
	frame.Completed = len(frame.Answered) > 0 || time.Since(st.sentAt) >= complete
	epoch := ec.epoch
	ec.mu.Unlock()
	if ec.s.Draining() {
		return // section 7.1: recheck batches stop; the next session starts them again
	}
	ec.enqueue(func(ctx context.Context) {
		items, more, err := ec.s.Config.EdgeBackend.RecheckNext(ctx, ec.ep, epoch, frame)
		switch {
		case err == nil:
		case isStaleSession(err):
			ec.closeStale("recheck")
			return
		default:
			log.Printf("relay: edge endpoint %s: recheck frame not reported (the next session rechecks): %v", ec.ep.EndpointID, err)
			return
		}
		if len(items) == 0 || !ec.isReady() || ec.s.Draining() || ec.sessionEpoch() != epoch {
			return
		}
		if err := ec.sendRecheck(items, more); err != nil {
			log.Printf("relay: edge endpoint %s: next recheck batch not sent: %v", ec.ep.EndpointID, err)
		}
	})
}

// stopRecheck forgets the waiting recheck frame without reporting it (the session ended or a new one began).
func (ec *edgeConn) stopRecheck() {
	ec.mu.Lock()
	if st := ec.recheck; st != nil && st.timer != nil {
		st.timer.Stop()
	}
	ec.recheck = nil
	ec.mu.Unlock()
}
