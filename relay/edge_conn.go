package relay

// One device socket on /v1/edge/connect: hello and welcome, pings, commands and acks, events, state, MCP frames,
// the limits of spec section 9 and the close frame. See edge.go for the table and the router-facing API.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay/edgecodec"
)

// edgeReadLimit is the largest frame read at all. Frames above EdgeMaxFrameBytes and up to this size are answered
// with frame_too_large and the socket stays up; larger ones close the socket (1009).
const edgeReadLimit = 4 * EdgeMaxFrameBytes

const (
	edgeMaxFirmwareBytes = 200
	edgeMaxEventKeyBytes = 256
	edgeJobQueue         = 64
	edgeEventSlack       = 0.2                    // tokens: arrival jitter (the conformance server allows the same)
	edgeStateSlack       = 100 * time.Millisecond // early state frames allowed for arrival jitter
	// edgeCloseGrace is how long the relay waits, after a close frame, for the device to hang up itself before it
	// sends the WebSocket close and drops the socket. Closing at once can make a client that sees the end of the
	// stream in the same read lose the close frame (the edge-arduino host transport does), and then it reconnects.
	edgeCloseGrace = time.Second
	// edgeMCPReadSlack is read beyond the MCP frame limit, so a frame a little over it is answered (the caller gets
	// 502) instead of closing the socket.
	edgeMCPReadSlack = 4 * 1024
)

var (
	errEdgeInvalidJSON = errors.New("frame is not a JSON object")
	errEdgeTooDeep     = fmt.Errorf("JSON is nested deeper than %d levels", EdgeMaxJSONDepth)
)

// Outbound frames. Field order puts v and type first, as the device library and conformance server write them.
type edgeWelcomeFrame struct {
	V           int                          `json:"v"`
	Type        string                       `json:"type"`
	EndpointID  string                       `json:"endpoint_id"`
	Epoch       int64                        `json:"epoch"`
	Generation  int64                        `json:"generation"`
	Accepted    map[string][]string          `json:"accepted"`
	Pending     map[string][]string          `json:"pending"`
	Unavailable map[string]map[string]string `json:"unavailable,omitempty"`
	Limits      EdgeLimits                   `json:"limits"`
	Recheck     []EdgeRecheck                `json:"recheck,omitempty"`
	RecheckMore bool                         `json:"recheck_more,omitempty"`
	JournalAck  []int64                      `json:"journal_ack,omitempty"`
	Queued      int                          `json:"queued"`
	// HeartbeatS is the heartbeat the relay applied (compact protocol spec 5): the device pings after that long
	// without a frame.
	HeartbeatS int `json:"heartbeat_s"`
}

type edgeDesiredFrame struct {
	V        int             `json:"v"`
	Type     string          `json:"type"`
	Resource string          `json:"resource"`
	State    json.RawMessage `json:"state"`
}

type edgeCommandFrame struct {
	V        int             `json:"v"`
	Type     string          `json:"type"`
	ID       string          `json:"id"`
	Seq      int64           `json:"seq"`
	Epoch    int64           `json:"epoch"`
	Resource string          `json:"resource"`
	Command  string          `json:"command"`
	Args     json.RawMessage `json:"args"`
	TTLMs    int64           `json:"ttl_ms"`
	Journal  bool            `json:"journal,omitempty"`
	Order    string          `json:"order,omitempty"`
}

type edgeErrorFrame struct {
	V            int    `json:"v"`
	Type         string `json:"type"`
	Code         string `json:"code"`
	Message      string `json:"message"`
	ID           string `json:"id,omitempty"`
	RetryAfterMs int64  `json:"retry_after_ms,omitempty"`
}

type edgeSimpleFrame struct {
	V      int    `json:"v"`
	Type   string `json:"type"`
	ID     string `json:"id,omitempty"`
	Reason string `json:"reason,omitempty"`
}

type edgeCloseFrame struct {
	V                int    `json:"v"`
	Type             string `json:"type"`
	Reason           string `json:"reason"`
	ReconnectAfterMs int64  `json:"reconnect_after_ms,omitempty"`
}

type edgeMCPRequest struct {
	V        int             `json:"v"`
	Type     string          `json:"type"`
	ID       string          `json:"id"`
	Resource string          `json:"resource"`
	Body     json.RawMessage `json:"body"`
}

// edgeRes is one accepted resource with its schemas compiled.
type edgeRes struct {
	r         EdgeResource
	events    map[string]*jsonschema.Resolved // nil value: no payload_schema
	eventErrs map[string]error                // payload_schema the relay cannot compile
	state     *jsonschema.Resolved
	stateErr  error
}

// edgeLimits is an endpoint's budget; a replacing connection takes over its predecessor's.
type edgeLimits struct {
	mu      sync.Mutex
	live    edgeBucket // live outbox records: 10/s, burst 50
	replay  edgeBucket // replayed outbox records (replay: true): 20/s, burst 50
	stateAt map[string]time.Time
	// otaSecond and otaCount count ota_status frames in the current second (edgeOTAStatusPerSecond).
	otaSecond int64
	otaCount  int
	// healthAt and healthDegraded are the last health frame forwarded and its degraded list (edgeHealthInterval).
	healthAt       time.Time
	healthDegraded string
}

// edgeBucket is a token bucket refilled by arrival time.
type edgeBucket struct {
	rate, burst, tokens float64
	at                  time.Time
}

func newEdgeBucket(rate, burst float64, now time.Time) edgeBucket {
	return edgeBucket{rate: rate, burst: burst, tokens: burst, at: now}
}

// take spends one token, allowing edgeEventSlack for arrival jitter; it reports the wait until a token is there
// when it refuses.
func (b *edgeBucket) take(at time.Time) (bool, time.Duration) {
	if at.After(b.at) {
		b.tokens += at.Sub(b.at).Seconds() * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
		b.at = at
	}
	if b.tokens < 1-edgeEventSlack {
		return false, time.Duration((1 - b.tokens) / b.rate * float64(time.Second))
	}
	b.tokens--
	return true, 0
}

// takeOTAStatus allows edgeOTAStatusPerSecond ota_status frames per wall-clock second.
func (l *edgeLimits) takeOTAStatus(at time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if sec := at.Unix(); sec != l.otaSecond {
		l.otaSecond, l.otaCount = sec, 0
	}
	if l.otaCount >= edgeOTAStatusPerSecond {
		return false
	}
	l.otaCount++
	return true
}

func newEdgeLimits(now time.Time) *edgeLimits {
	return &edgeLimits{live: newEdgeBucket(EdgeEventRate, EdgeEventBurst, now), replay: newEdgeBucket(EdgeReplayRate, EdgeReplayBurst, now),
		stateAt: map[string]time.Time{}}
}

// takeEvent spends one live record token: 10 per second, burst 50.
func (l *edgeLimits) takeEvent(at time.Time) bool {
	ok, _ := l.takeRecord(false, at)
	return ok
}

// takeRecord spends one token of the live or the replay bucket.
func (l *edgeLimits) takeRecord(replay bool, at time.Time) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if replay {
		return l.replay.take(at)
	}
	return l.live.take(at)
}

// takeHealth decides whether a health frame is forwarded: at most one every edgeHealthInterval per endpoint, except
// that a change of the degraded list goes through once edgeHealthMinInterval has passed since the last one.
func (l *edgeLimits) takeHealth(degraded string, at time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	since := at.Sub(l.healthAt)
	if !l.healthAt.IsZero() && since < edgeHealthInterval && (degraded == l.healthDegraded || since < edgeHealthMinInterval) {
		return false
	}
	l.healthAt, l.healthDegraded = at, degraded
	return true
}

// takeState allows one state update per second per resource, counted from the last accepted one.
func (l *edgeLimits) takeState(resource string, at time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if last, ok := l.stateAt[resource]; ok && at.Sub(last) < EdgeStateInterval-edgeStateSlack {
		return false
	}
	l.stateAt[resource] = at
	return true
}

type edgeConn struct {
	s    *Server
	wire EdgeWire
	base *Conn
	ep   EdgeEndpoint
	lim  *edgeLimits
	done chan struct{} // closed when the read loop has ended

	// jobs carries the backend calls of the connection, in order. enqueue and closeJobs take jobsMu, so a timer
	// (event batches, recheck frames) can never send on the closed channel. jobsDone closes when the last job ran.
	jobsMu     sync.Mutex
	jobs       chan func(context.Context)
	jobsClosed bool
	jobsDone   chan struct{}

	// mcpLimit is the largest mcp_request or mcp_response frame on this connection: EdgeMaxFrameBytes until a hello
	// that asks for more is answered with a welcome accepting an mcp_server resource. Only the read loop raises it,
	// and it raises the socket's read limit with it.
	mcpLimit atomic.Int64
	mcpSlots chan struct{} // MCP calls in flight (forwardEdgeMCP)

	mu          sync.Mutex
	ready       bool
	online      bool
	closed      bool
	closeReason string
	fw          string
	resources   map[string]*edgeRes // by key
	byID        map[string]string   // resource id -> key
	waiters     map[string][]chan EdgeCommandResult
	stages      map[string]string // command id -> last stage frame, while a SendEdgeCommand waits for it
	sent        map[string]int64  // command id -> seq of the commands sent on this connection (the last edgeSentMemory)
	sentOrder   []string
	lastSeen    time.Time
	sleepUntil  time.Time // set by a sleep frame: the device said it sleeps until then (Phase 4 D9)
	// Phase 5: keySlot is the verify answer's key slot, connectedAt when the session started, features the hello's
	// device.features, rekeyID the rekey frame waiting for its ack (edge_rekey.go).
	keySlot     string
	connectedAt time.Time
	features    []string
	rekeyID     string
	// Reliability (EDGE_RELIABILITY_SPEC.md): epoch and generation from the announce answer, boot and storage from
	// the hello (storage also from health frames).
	epoch      int64
	generation int64
	boot       int64
	storage    json.RawMessage
	recheck    *edgeRecheckState // the recheck frame waiting for answers (edge_reliability.go)
	batch      edgeBatch         // outbox records waiting for the next Events call (edge_reliability.go)

	// Compact protocol (EDGE_COMPACT_PROTOCOL_SPEC.md sections 4, 5): the codec the first frame picked (codecState
	// 0 undecided, 1 JSON, 2 compact; codec is the compact session's state), the applied heartbeat (0 before the
	// first welcome), the device's largest frame (hello max_rx, 0 = unknown) and the session's command signatures
	// ("<resource key>/<command>" -> sig).
	codecState atomic.Int32
	codec      atomic.Pointer[edgecodec.Session]
	heartbeat  time.Duration
	maxRx      int
	sigs       map[string]string
}

const (
	edgeCodecUndecided int32 = iota
	edgeCodecIsJSON
	edgeCodecIsCompact
)

func newEdgeConn(s *Server, wire EdgeWire, id EdgeIdentity) *edgeConn {
	ep := EdgeEndpoint{TenantID: id.TenantID, EndpointID: id.EndpointID, ProjectID: id.ProjectID}
	base := &Conn{ID: uuid.NewString(), Kind: "edge", TenantID: id.TenantID, InstanceID: id.EndpointID, LastSeen: time.Now(), Mux: NewRequestMultiplexer(0)}
	attachEdgeWire(base, wire)
	ec := &edgeConn{s: s, wire: wire, base: base, ep: ep, lim: newEdgeLimits(time.Now()), jobs: make(chan func(context.Context), edgeJobQueue),
		jobsDone: make(chan struct{}), done: make(chan struct{}),
		mcpSlots:  make(chan struct{}, s.edgeMCPConcurrency()),
		resources: map[string]*edgeRes{}, byID: map[string]string{}, waiters: map[string][]chan EdgeCommandResult{},
		stages: map[string]string{}, sent: map[string]int64{},
		keySlot: id.KeySlot, connectedAt: time.Now()}
	ec.mcpLimit.Store(EdgeMaxFrameBytes)
	// Every outbound frame is written as a protocol v2 JSON frame; a compact session encodes it on the way out.
	sendJSON := base.Send
	base.Send = func(b []byte) error {
		cs := ec.codec.Load()
		if cs == nil {
			return sendJSON(b)
		}
		frames, err := cs.Encode(b)
		if err != nil {
			log.Printf("relay: edge endpoint %s: frame not encoded for the compact codec: %v", ec.ep.EndpointID, err)
			return err
		}
		for _, f := range frames {
			if err := ec.writeBinary(f); err != nil {
				return err
			}
		}
		return nil
	}
	// Until the device's hello is answered, the verify answer's accepted resources are the ones known.
	kept, _ := ec.transportResources(id.Resources)
	ec.setResources(kept)
	return ec
}

func (ec *edgeConn) inheritLimits(old *edgeConn) {
	if old != nil && old.lim != nil {
		ec.lim = old.lim
	}
}

func (ec *edgeConn) isReady() bool {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	return ec.ready && !ec.closed
}

func (ec *edgeConn) mcpFrameLimit() int { return int(ec.mcpLimit.Load()) }

func (ec *edgeConn) acquireMCP() bool {
	select {
	case ec.mcpSlots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (ec *edgeConn) releaseMCP() { <-ec.mcpSlots }

// setMCPLimit sets the MCP frame limit for this connection and the socket's read limit to match. Call it only from
// the read loop: the wire's read limit is not safe to change from another goroutine.
func (ec *edgeConn) setMCPLimit(limit int) {
	ec.mcpLimit.Store(int64(limit))
	readLimit := int64(edgeReadLimit)
	if l := int64(limit) + edgeMCPReadSlack; l > readLimit {
		readLimit = l
	}
	ec.wire.SetReadLimit(readLimit)
}

func (ec *edgeConn) mcpResourceKey(resourceID string) (string, bool) {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	key, ok := ec.byID[resourceID]
	if !ok {
		return "", false
	}
	r := ec.resources[key]
	return key, r != nil && r.r.ResourceType == EdgeResourceMCPServer
}

func (s *Server) edgeTiming() (stale, hello time.Duration) {
	stale, hello = s.edgeStale, s.edgeHelloWait
	if stale <= 0 {
		stale = edgeDefaultStaleAfter
	}
	if hello <= 0 {
		hello = edgeDefaultHelloWait
	}
	return
}

// edgeHeartbeat applies a hello's heartbeat_s (0: the default) within the server's limits (compact protocol spec 5).
func (s *Server) edgeHeartbeat(askedS int64) time.Duration {
	def, lo, hi := s.Config.EdgeHeartbeatDefault, s.Config.EdgeHeartbeatMin, s.Config.EdgeHeartbeatMax
	if def <= 0 {
		def = EdgeHeartbeatDefault
	}
	if lo <= 0 {
		lo = EdgeHeartbeatMin
	}
	if hi <= 0 {
		hi = EdgeHeartbeatMax
	}
	if hi < lo {
		hi = lo
	}
	h := def
	if askedS > 0 {
		h = time.Duration(askedS) * time.Second
	}
	return min(max(h, lo), hi)
}

// silence is how long the connection may stay silent before it is dropped: the test override, else 2H + 30 s once a
// welcome applied a heartbeat, else the stale window before the first welcome.
func (ec *edgeConn) silence(staleAfter time.Duration) time.Duration {
	if ec.s.edgeStale > 0 {
		return ec.s.edgeStale
	}
	ec.mu.Lock()
	h := ec.heartbeat
	ec.mu.Unlock()
	if h > 0 {
		return 2*h + edgeHeartbeatSlack
	}
	return staleAfter
}

// writeBinary writes one compact frame; a failed write closes the session (as the JSON path does).
func (ec *edgeConn) writeBinary(f []byte) error {
	var err error
	if bw, ok := ec.wire.(EdgeBinaryWire); ok {
		err = bw.WriteBinaryFrame(f)
	} else {
		err = ec.wire.WriteFrame(f)
	}
	if err != nil {
		ec.base.Close()
	}
	return err
}

// compact reports whether the session uses the compact codec.
func (ec *edgeConn) compact() bool { return ec.codecState.Load() == edgeCodecIsCompact }

// runEdgeSession serves one verified device connection until it ends.
func (s *Server) runEdgeSession(wire EdgeWire, id EdgeIdentity) {
	ec := newEdgeConn(s, wire, id)
	t := s.edgeTable()
	if old := t.register(ec); old != nil && old != ec {
		log.Printf("relay: edge endpoint %s reconnected; closing the previous session (replaced)", ec.ep.EndpointID)
		go old.closeWithReason(EdgeCloseReplaced)
	}
	if r, ok := wire.(EdgeWireRegistrar); ok {
		r.EdgeRegistered()
	}
	if ws, ok := wire.(EdgeWireSession); ok {
		ws.EdgeSessionStarted(EdgeSessionHandle{ec: ec})
	}
	log.Printf("relay: edge endpoint %s connected (tenant=%s)", ec.ep.EndpointID, ec.ep.TenantID)
	go ec.runJobs()
	// The device pings (compact protocol spec 5): the relay only answers and drops a silent connection.
	staleAfter, helloWait := s.edgeTiming()
	helloTimer := time.AfterFunc(helloWait, func() {
		if ec.isReady() {
			return
		}
		ec.sendError("hello_timeout", "no hello answered within the hello timeout", "", "")
		ec.setCloseReason("hello_timeout")
		ec.base.Close()
	})

	reason := ec.readLoop(staleAfter)
	close(ec.done)

	helloTimer.Stop()
	ec.markClosed(EdgeUnknownConnectionLost, "the connection dropped after the command was sent")
	ec.stopRecheck()
	ec.flushBatch() // records read before the end still reach the backend; their acks go nowhere, so they come again
	owned := t.unregister(ec)
	if owned {
		s.edgeRelease(ec)
	}
	ec.base.Close()
	ec.mu.Lock()
	wasOnline := ec.online
	wakeAt := ec.sleepUntil
	epoch := ec.epoch
	ec.mu.Unlock()
	off := EdgeConnectivity{Status: EdgeOffline, Reason: reason, At: time.Now(), Transport: wire.Transport(), Epoch: epoch}
	if !wakeAt.IsZero() && (reason == "disconnect" || reason == "heartbeat_timeout" || reason == EdgeReasonSleep) {
		off.Reason, off.WakeAt = EdgeReasonSleep, wakeAt
	}
	log.Printf("relay: edge endpoint %s disconnected (%s)", ec.ep.EndpointID, off.Reason)
	if owned && wasOnline {
		ec.enqueueWait(func(ctx context.Context) {
			_ = ec.s.Config.EdgeBackend.Connectivity(ctx, ec.ep, off)
		})
	}
	ec.closeJobs()
}

// readLoop reads frames until the wire ends and returns why it ended. A wire that owns keepalive gets no read
// deadline: it drops a silent device itself.
func (ec *edgeConn) readLoop(staleAfter time.Duration) string {
	deadlines := !ec.wire.OwnsKeepalive()
	ec.wire.SetReadLimit(edgeReadLimit)
	if deadlines {
		_ = ec.wire.SetReadDeadline(time.Now().Add(ec.silence(staleAfter)))
	}
	for {
		data, text, err := ec.wire.ReadFrame()
		if err != nil {
			ec.mu.Lock()
			reason := ec.closeReason
			ec.mu.Unlock()
			if reason != "" {
				return reason
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				log.Printf("relay: edge endpoint %s sent nothing for %s; evicting", ec.ep.EndpointID, ec.silence(staleAfter))
				return "heartbeat_timeout"
			}
			return "disconnect"
		}
		now := time.Now()
		if deadlines {
			_ = ec.wire.SetReadDeadline(now.Add(ec.silence(staleAfter)))
		}
		ec.handleFrame(text, data, now)
		ec.maybeReportSeen(now)
	}
}

// runJobs makes the backend calls of one connection in order (online, events, state, reports, offline), off the read
// loop. Each call gets edgeBackendTimeout, cut short when a drain's flush window ends.
func (ec *edgeConn) runJobs() {
	defer close(ec.jobsDone)
	for job := range ec.jobs {
		ctx, cancel := context.WithTimeout(ec.s.edgeJobBase(), edgeBackendTimeout)
		job(ctx)
		cancel()
	}
}

// enqueue queues a backend call without blocking; false when the queue is full or closed.
func (ec *edgeConn) enqueue(job func(context.Context)) bool {
	ec.jobsMu.Lock()
	defer ec.jobsMu.Unlock()
	if ec.jobsClosed {
		return false
	}
	select {
	case ec.jobs <- job:
		return true
	default:
		return false
	}
}

// enqueueWait queues a backend call, waiting for room; false once the queue is closed.
func (ec *edgeConn) enqueueWait(job func(context.Context)) bool {
	ec.jobsMu.Lock()
	defer ec.jobsMu.Unlock()
	if ec.jobsClosed {
		return false
	}
	ec.jobs <- job // runJobs drains the queue without jobsMu, so this cannot deadlock
	return true
}

// closeJobs ends the job queue: runJobs runs what is queued and returns.
func (ec *edgeConn) closeJobs() {
	ec.jobsMu.Lock()
	defer ec.jobsMu.Unlock()
	if !ec.jobsClosed {
		ec.jobsClosed = true
		close(ec.jobs)
	}
}

func (ec *edgeConn) maybeReportSeen(now time.Time) {
	ec.mu.Lock()
	due := ec.online && !ec.closed && now.Sub(ec.lastSeen) >= edgeSeenInterval
	if due {
		ec.lastSeen = now
	}
	epoch, storage := ec.epoch, ec.storage
	ec.mu.Unlock()
	if due {
		ec.enqueue(func(ctx context.Context) {
			_ = ec.s.Config.EdgeBackend.Connectivity(ctx, ec.ep, EdgeConnectivity{Status: EdgeSeen, At: now, Epoch: epoch, Storage: storage})
		})
	}
}

func (ec *edgeConn) setCloseReason(reason string) {
	ec.mu.Lock()
	if ec.closeReason == "" {
		ec.closeReason = reason
	}
	ec.mu.Unlock()
}

// closeWithReason sends the close frame, waits up to edgeCloseGrace for the device to hang up, ends the wire
// politely (WebSocket close) and drops it. Commands still waiting get unknown once the read loop ends.
func (ec *edgeConn) closeWithReason(reason string) { ec.closeWithHint(reason, 0) }

// closeWithHint is closeWithReason with reconnect_after_ms in the close frame when after > 0 (server_shutdown).
func (ec *edgeConn) closeWithHint(reason string, after time.Duration) {
	ec.setCloseReason(reason)
	ec.mu.Lock()
	ec.ready = false // no new commands or MCP calls on a closing socket
	ec.mu.Unlock()
	frame := edgeCloseFrame{V: EdgeProtocolVersion, Type: "close", Reason: reason}
	if after > 0 {
		frame.ReconnectAfterMs = after.Milliseconds()
	}
	if ec.base.Send(mustJSON(frame)) == nil {
		select {
		case <-ec.done:
		case <-time.After(edgeCloseGrace):
		}
		ec.wire.SendClose(reason)
	}
	ec.base.Close()
}

// markClosed stops new commands and answers every waiting one with unknown and reason: it was sent and no ack came.
func (ec *edgeConn) markClosed(reason, msg string) {
	ec.mu.Lock()
	ec.closed = true
	ec.mu.Unlock()
	ec.endWaiters(reason, msg)
}

// endWaiters answers every waiting command with unknown, keeping the last stage each one reached, and reports how
// many there were.
func (ec *edgeConn) endWaiters(reason, msg string) int {
	ec.mu.Lock()
	waiters := ec.waiters
	stages := ec.stages
	ec.waiters = map[string][]chan EdgeCommandResult{}
	ec.stages = map[string]string{}
	ec.mu.Unlock()
	for id, chans := range waiters {
		for _, ch := range chans {
			deliverResult(ch, EdgeCommandResult{ID: id, Status: EdgeCommandUnknown, UnknownReason: reason, Stage: stages[id], Error: msg})
		}
	}
	return len(waiters)
}

// inFlight counts the commands waiting for an ack and the MCP calls in progress on this connection.
func (ec *edgeConn) inFlight() int {
	ec.mu.Lock()
	n := len(ec.waiters)
	ec.mu.Unlock()
	return n + len(ec.mcpSlots)
}

func deliverResult(ch chan EdgeCommandResult, r EdgeCommandResult) {
	select {
	case ch <- r:
	default:
	}
}

func (ec *edgeConn) sendError(code, message, id, frameType string) {
	ec.sendErrorRetry(code, message, id, frameType, 0)
}

// sendErrorRetry is sendError with retry_after_ms (transient refusals of outbox records, section 2.3).
func (ec *edgeConn) sendErrorRetry(code, message, id, frameType string, retryAfter time.Duration) {
	if frameType != "" {
		log.Printf("relay: edge endpoint %s refused a %s frame: %s", ec.ep.EndpointID, frameType, code)
	}
	_ = ec.base.Send(mustJSON(edgeErrorFrame{V: EdgeProtocolVersion, Type: "error", Code: code, Message: message, ID: id, RetryAfterMs: retryAfter.Milliseconds()}))
}

// sessionEpoch is the connection's epoch (0 before the first welcome).
func (ec *edgeConn) sessionEpoch() int64 {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	return ec.epoch
}

// pushable reports whether the platform may push to this connection now: ready, and the router is not draining.
func (ec *edgeConn) pushable() bool { return ec.isReady() && !ec.s.Draining() }

// ---------------------------------------------------------------------------------------------------------------
// Inbound frames.

// checkJSONDepth reads data as one JSON value and refuses nesting deeper than max.
func checkJSONDepth(data []byte, max int) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	depth := 0
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return errEdgeInvalidJSON
		}
		if d, ok := tok.(json.Delim); ok {
			switch d {
			case '{', '[':
				depth++
				if depth > max {
					return errEdgeTooDeep
				}
			case '}', ']':
				depth--
			}
		}
	}
}

func rawString(raw json.RawMessage) (string, bool) {
	if absentJSON(raw) {
		return "", true
	}
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return "", false
	}
	return s, true
}

func absentJSON(raw json.RawMessage) bool {
	t := strings.TrimSpace(string(raw))
	return t == "" || t == "null"
}

func isJSONObject(raw json.RawMessage) bool {
	t := bytes.TrimSpace(raw)
	return len(t) > 0 && t[0] == '{'
}

func (ec *edgeConn) handleFrame(text bool, data []byte, at time.Time) {
	// The first frame picks the codec (compact protocol spec 4): a binary hello is compact, anything else JSON.
	if ec.codecState.Load() == edgeCodecUndecided {
		if !text && edgecodec.Opcode(data) == edgecodec.OpHello {
			ec.codec.Store(edgecodec.NewSession())
			ec.codecState.Store(edgeCodecIsCompact)
		} else {
			ec.codecState.Store(edgeCodecIsJSON)
		}
	}
	if ec.compact() {
		if text {
			// A frame of the other codec mid-session closes the connection (spec 4, conformance C1).
			ec.sendError("invalid_frame", "this connection uses the compact codec: binary frames only", "", "text")
			go ec.closeWithReason(EdgeCloseProtocolError)
			return
		}
		js, err := ec.codec.Load().Decode(data)
		if err != nil {
			ec.sendError("invalid_frame", err.Error(), "", "compact")
			// A bad header (spec 3.1, conformance C2) or a hello that cannot be read ends the connection; a body
			// that does not fit its layout is refused and the connection stays.
			if errors.Is(err, edgecodec.ErrFraming) || edgecodec.Opcode(data) == edgecodec.OpHello {
				go ec.closeWithReason(EdgeCloseProtocolError)
			}
			return
		}
		data, text = js, true
	}
	if !text {
		ec.sendError("unsupported_frame", "a JSON connection uses text frames only", "", "binary")
		go ec.closeWithReason(EdgeCloseProtocolError)
		return
	}
	if len(data) > EdgeMaxFrameBytes && !ec.largeMCPResponse(data) {
		return
	}
	if err := checkJSONDepth(data, EdgeMaxJSONDepth); err != nil {
		code := "invalid_json"
		if errors.Is(err, errEdgeTooDeep) {
			code = "json_too_deep"
		}
		ec.sendError(code, err.Error(), "", "malformed")
		return
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil || m == nil {
		ec.sendError("invalid_json", errEdgeInvalidJSON.Error(), "", "malformed")
		return
	}
	typ, _ := rawString(m["type"])
	id, _ := rawString(m["id"])
	var v int
	if json.Unmarshal(m["v"], &v) != nil || v != EdgeProtocolVersion {
		ec.sendError("unsupported_version", fmt.Sprintf("v must be %d", EdgeProtocolVersion), id, typ)
		if typ == "hello" {
			// Section 13: an old client is told once and dropped; it must be updated to talk to this platform.
			ec.setCloseReason("unsupported_version")
			ec.base.Close()
		}
		return
	}
	switch typ {
	case "hello":
		ec.onHello(m, id)
	case "pong":
		// any frame counts as a sign of life; nothing else to do
	case "ping":
		_ = ec.base.Send(mustJSON(edgeSimpleFrame{V: EdgeProtocolVersion, Type: "pong", ID: id}))
	case "ack":
		ec.onAck(m, id)
	case "stage":
		ec.onStage(m, id)
	case "outcome":
		ec.onOutcome(m, id)
	case "events_dropped":
		ec.onEventsDropped(m, id, at)
	case "health":
		ec.onHealth(m, id, at)
	case "rekey_ack":
		ec.onRekeyAck(id)
	case "ota_status":
		ec.onOTAStatus(m, id, at)
	case "sleep":
		ec.onSleep(m, id, at)
	case "error":
		ec.onDeviceError(m, id)
	case "event":
		ec.onEvent(m, id, at)
	case "state":
		ec.onState(m, id, at)
	case "mcp_response":
		var status int
		_ = json.Unmarshal(m["status"], &status)
		if id != "" {
			ec.base.Mux.CompleteWithStatus(id, status, m["body"])
		}
	default:
		ec.sendError("unknown_type", "unknown frame type "+truncate(typ, 64), id, "unknown")
	}
}

// largeMCPResponse decides about a frame over EdgeMaxFrameBytes: only an mcp_response within this connection's MCP
// frame limit may be that large. Anything else is refused with frame_too_large; an mcp_response over the limit
// also answers its waiting call with 502, so the caller does not wait out the timeout.
func (ec *edgeConn) largeMCPResponse(data []byte) bool {
	limit := ec.mcpFrameLimit()
	var head struct {
		Type string `json:"type"`
		ID   string `json:"id"`
	}
	_ = json.Unmarshal(data, &head)
	if head.Type == "mcp_response" && len(data) <= limit {
		return true
	}
	msg := fmt.Sprintf("frames are at most %d bytes", EdgeMaxFrameBytes)
	if head.Type == "mcp_response" {
		msg = fmt.Sprintf("mcp_response frames are at most %d bytes on this connection", limit)
		if head.ID != "" {
			body, _ := json.Marshal(map[string]any{"error": "response_too_large", "message": fmt.Sprintf("the MCP answer is over the %d-byte edge frame limit", limit)})
			ec.base.Mux.CompleteWithStatus(head.ID, 502, body)
		}
	}
	ec.sendError("frame_too_large", msg, head.ID, "oversized")
	return false
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

func (ec *edgeConn) onHello(m map[string]json.RawMessage, id string) {
	if ec.s.Draining() {
		// A session that connected just before the drain began gets no epoch: back off and come again elsewhere.
		go ec.closeWithHint(EdgeCloseServerShutdown, ec.s.edgeReconnectHint())
		return
	}
	fw, ok := rawString(m["fw"])
	if !ok || len(fw) > edgeMaxFirmwareBytes {
		ec.sendError("invalid_hello", "fw must be a string of at most 200 bytes", id, "hello")
		return
	}
	caps := m["capabilities"]
	var profile *EdgeProfileRef
	if !absentJSON(m["profile"]) {
		profile = &EdgeProfileRef{}
		if json.Unmarshal(m["profile"], profile) != nil || profile.Number <= 0 || profile.Version <= 0 || len(profile.Hash) != 16 {
			ec.sendError("invalid_hello", `profile must be {"number", "version", "hash": 16 hex characters}`, id, "hello")
			return
		}
	}
	switch {
	case profile != nil && !absentJSON(caps):
		ec.sendError("invalid_hello", "a hello carries a profile or capabilities, not both", id, "hello")
		return
	case profile == nil && !isJSONObject(caps):
		ec.sendError("invalid_hello", "capabilities must be the capability document (a JSON object), or send a profile", id, "hello")
		return
	case profile != nil:
		caps = nil
	}
	askedHB, _, hbok := rawInt(m["heartbeat_s"], 0, 3600)
	maxRx, _, rxok := rawInt(m["max_rx"], 0, 1<<20)
	if !hbok || !rxok {
		ec.sendError("invalid_hello", "heartbeat_s and max_rx must be whole numbers", id, "hello")
		return
	}
	heartbeat := ec.s.edgeHeartbeat(askedHB)
	codec := EdgeCodecJSON
	if ec.compact() {
		codec = EdgeCodecCompact
	}
	device, features, derr := parseEdgeDevice(m["device"])
	if derr != nil {
		ec.sendError("invalid_hello", derr.Error(), id, "hello")
		return
	}
	dv, verr := parseEdgeDeviceV2(device)
	if verr != nil {
		ec.sendError("invalid_hello", verr.Error(), id, "hello")
		return
	}
	otaResult, omsg := helloOTAResult(m["ota"])
	if omsg != "" {
		ec.sendError("invalid_hello", omsg, id, "hello")
		return
	}
	backend := ec.s.Config.EdgeBackend
	ec.mu.Lock()
	slot := ec.keySlot
	ec.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), edgeBackendTimeout)
	w, err := backend.Announce(ctx, ec.ep, EdgeAnnouncement{FirmwareVersion: fw, Capabilities: caps, Device: device, KeySlot: slot,
		ConnectedAt: ec.edgeConnectedAt(), OTAResult: otaResult, Profile: profile, Codec: codec, HeartbeatS: int(heartbeat / time.Second)})
	cancel()
	var refusal *EdgeRefusal
	if errors.As(err, &refusal) {
		code := refusal.Code
		if code == "" {
			code = "invalid_capabilities"
		}
		ec.sendError(code, refusal.Message, id, "hello")
		// The relay closes the connection after the refusal (spec 2.6). No close frame: the error is the device's
		// reason, and it retries on its own slow refusal backoff.
		ec.setCloseReason("announce_refused")
		ec.base.Close()
		return
	}
	if err == nil && (w.Epoch <= 0 || w.Generation <= 0) {
		err = errors.New("the announce answer has no epoch or generation")
	}
	if err != nil {
		log.Printf("relay: edge endpoint %s: announce failed: %v", ec.ep.EndpointID, err)
		ec.sendError("unavailable", "the platform cannot take the announcement now; reconnect later", id, "")
		ec.setCloseReason("announce_failed")
		ec.base.Close()
		return
	}
	// The session's numbering: control's, else the hello's document in its own order (a dynamic hello).
	table := w.Wire
	if table == nil && caps != nil {
		table, _ = edgecodec.DynamicTable(caps)
	}
	if table == nil && ec.compact() {
		log.Printf("relay: edge endpoint %s: the announce answer has no wire table for a profile hello", ec.ep.EndpointID)
		ec.sendError("unavailable", "the platform cannot number this profile now; reconnect later", id, "")
		ec.setCloseReason("announce_failed")
		ec.base.Close()
		return
	}
	if cs := ec.codec.Load(); cs != nil {
		cs.SetTable(table)
	}
	sigs := map[string]string{}
	if table != nil {
		for _, r := range table.Resources {
			for _, c := range r.Commands {
				if c.Sig != "" {
					sigs[r.Key+"/"+c.Name] = c.Sig
				}
			}
		}
	}
	ec.mu.Lock()
	ec.sigs = sigs
	ec.heartbeat = heartbeat
	ec.maxRx = int(maxRx)
	ec.fw = fw
	ec.features = features
	ec.boot = dv.Boot
	if dv.Storage != nil {
		ec.storage = dv.Storage
	}
	ec.mu.Unlock()
	ec.stopRecheck() // a re-hello starts a new session: the old one's recheck frame is no longer answered there
	ec.setMCPLimit(ec.negotiateMCPLimit(m["limits"], w))
	rekey, offer := w.Rekey, w.OTA
	w.Rekey, w.OTA = nil, nil
	// The registry claim carries the session's epoch, so it is made once the announce answered (section 8.4), and
	// before the welcome goes out: by the time the device hears welcome, every task routes to this session.
	if !ec.s.edgeClaim(ec, w.Epoch) {
		return // a newer session of the endpoint holds it on another task: this one is closing (replaced)
	}
	if err := ec.applyWelcome(w, true); err != nil {
		return
	}
	if rekey != nil {
		if err := ec.sendRekey(strings.TrimSpace(rekey.Key)); err != nil {
			log.Printf("relay: edge endpoint %s: rekey from the announce answer not sent: %v", ec.ep.EndpointID, err)
		}
	} else if !absentJSON(offer) {
		if err := ec.sendOTA(offer); err != nil {
			log.Printf("relay: edge endpoint %s: ota offer from the announce answer not sent: %v", ec.ep.EndpointID, err)
		}
	}
	ec.mu.Lock()
	first := !ec.online
	ec.online = true
	ec.lastSeen = time.Now()
	ec.mu.Unlock()
	if first {
		epoch := w.Epoch
		ec.enqueueWait(func(ctx context.Context) {
			_ = backend.Connectivity(ctx, ec.ep, EdgeConnectivity{Status: EdgeOnline, FirmwareVersion: fw, At: time.Now(), Transport: ec.wire.Transport(), Device: device, Epoch: epoch})
		})
	}
}

// negotiateMCPLimit is the MCP frame limit for a connection after hello: the configured limit, at most what the
// client said it takes in hello's limits.mcp_frame_bytes, and only when the welcome accepts an mcp_server resource.
// A client that says nothing (every device, and ar connect before it learned limits) keeps EdgeMaxFrameBytes, so
// it is never sent a frame larger than it expects.
func (ec *edgeConn) negotiateMCPLimit(raw json.RawMessage, w EdgeWelcome) int {
	var asked EdgeLimits
	if absentJSON(raw) || json.Unmarshal(raw, &asked) != nil || asked.MCPFrameBytes <= EdgeMaxFrameBytes {
		return EdgeMaxFrameBytes
	}
	serves := false
	for _, r := range w.Resources {
		if r.ResourceType == EdgeResourceMCPServer {
			serves = true
			break
		}
	}
	if !serves {
		return EdgeMaxFrameBytes
	}
	return min(asked.MCPFrameBytes, ec.s.edgeMCPFrameBytes())
}

// applyWelcome installs the accepted resources, sends welcome and marks the connection ready. The welcome's
// limits are this connection's: a welcome pushed later keeps the MCP frame limit set at hello. announce is true for
// the announce answer: it sets the session's epoch and generation and carries the first recheck batch and the
// journal_ack list; a pushed welcome keeps the connection's epoch and generation and carries neither.
func (ec *edgeConn) applyWelcome(w EdgeWelcome, announce bool) error {
	kept, dropped := ec.transportResources(w.Resources)
	w.Resources = kept
	ec.setResources(w.Resources)
	pending := map[string][]string{}
	for k, v := range w.Pending {
		if !slices.Contains(dropped, k) {
			pending[k] = append([]string{}, v...)
		}
	}
	ec.mu.Lock()
	accepted := make(map[string][]string, len(ec.resources))
	for key, r := range ec.resources {
		names := make([]string, 0, len(r.r.Capabilities.Commands))
		for name := range r.r.Capabilities.Commands {
			names = append(names, name)
		}
		sort.Strings(names)
		accepted[key] = names
	}
	if announce {
		ec.epoch, ec.generation = w.Epoch, w.Generation
	}
	epoch, generation := ec.epoch, ec.generation
	heartbeatS := int(ec.heartbeat / time.Second)
	ec.mu.Unlock()
	frame := edgeWelcomeFrame{V: EdgeProtocolVersion, Type: "welcome", EndpointID: ec.ep.EndpointID, Epoch: epoch, Generation: generation,
		Accepted: accepted, Pending: pending, Unavailable: w.Unavailable, Limits: ec.welcomeLimits(), Queued: max(w.Queued, 0),
		HeartbeatS: heartbeatS}
	var recheck []EdgeRecheck
	if announce {
		var cut bool
		recheck, cut = ec.fitRecheck(cleanRecheck(w.Recheck), len(w.JournalAck))
		frame.Recheck, frame.RecheckMore = recheck, (w.RecheckMore || cut) && len(recheck) > 0
		frame.JournalAck = ec.fitJournalAck(w.JournalAck)
		if len(recheck) > 0 {
			ec.trackRecheck(recheck, frame.RecheckMore, false) // before the frame goes out: the answers may come at once
		}
	}
	if err := ec.base.Send(mustJSON(frame)); err != nil {
		return err
	}
	ec.mu.Lock()
	ec.ready = ec.sleepUntil.IsZero() // a device that said it sleeps takes no new commands
	ec.mu.Unlock()
	if len(dropped) > 0 {
		ec.sendError("unsupported_transport", "local MCP servers need the WebSocket connection (agentruntime connect); not served over "+ec.wire.Transport()+": "+strings.Join(dropped, ", "), "", "")
	}
	ec.s.edgeTable().indexMCP(ec, w.Resources)
	ec.s.edgePublishMCP(ec, w.Resources)
	// Desired states after the welcome, one frame each, in key order.
	keys := make([]string, 0, len(w.Desired))
	for k := range w.Desired {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if err := ec.sendDesired(k, w.Desired[k]); err != nil {
			log.Printf("relay: edge endpoint %s resource %s: desired state not sent: %v", ec.ep.EndpointID, k, err)
		}
	}
	return nil
}

// welcomeLimits is the welcome frame's limits object.
func (ec *edgeConn) welcomeLimits() EdgeLimits {
	return EdgeLimits{MCPFrameBytes: ec.mcpFrameLimit(), EventsPerS: int(EdgeEventRate), EventBurst: int(EdgeEventBurst),
		ReplayPerS: int(EdgeReplayRate), ReplayBurst: int(EdgeReplayBurst), EventWindow: EdgeEventWindow}
}

// sendDesired sends a desired frame for an accepted resource. The state must be a JSON object.
func (ec *edgeConn) sendDesired(key string, state json.RawMessage) error {
	if !isJSONObject(state) {
		return errors.New("the desired state is not a JSON object")
	}
	ec.mu.Lock()
	_, ok := ec.resources[key]
	ec.mu.Unlock()
	if !ok {
		return errors.New("not an accepted resource of this connection")
	}
	frame, err := json.Marshal(edgeDesiredFrame{V: EdgeProtocolVersion, Type: "desired", Resource: key, State: state})
	if err != nil {
		return err
	}
	if len(frame) > EdgeMaxFrameBytes {
		return errors.New("the desired frame would be over 64 KB")
	}
	return ec.base.Send(frame)
}

// transportResources splits resources into the ones this connection's transport can serve and the keys of the
// ones it cannot: mcp_server resources need the WebSocket transport (Phase 4 D10).
func (ec *edgeConn) transportResources(list []EdgeResource) (kept []EdgeResource, dropped []string) {
	if ec.wire.Transport() == EdgeTransportWS {
		return list, nil
	}
	kept = make([]EdgeResource, 0, len(list))
	for _, r := range list {
		if r.ResourceType == EdgeResourceMCPServer {
			dropped = append(dropped, r.Key)
			continue
		}
		kept = append(kept, r)
	}
	sort.Strings(dropped)
	return kept, dropped
}

// onSleep takes a sleep frame (Phase 4 D9): the device goes to sleep for for_s seconds and hangs up. From now on it
// takes no new commands (they answer not_connected, so callers queue them), and its offline report says sleep with
// wake_at. A device still connected edgeSleepGrace later is dropped.
func (ec *edgeConn) onSleep(m map[string]json.RawMessage, id string, at time.Time) {
	if !ec.isReady() {
		ec.sendError("not_ready", "send hello and wait for welcome first", id, "sleep")
		return
	}
	var forS int64
	if json.Unmarshal(m["for_s"], &forS) != nil || forS < 1 || forS > EdgeMaxSleepSeconds {
		ec.sendError("invalid_sleep", fmt.Sprintf("for_s must be a whole number of seconds from 1 to %d", EdgeMaxSleepSeconds), id, "sleep")
		return
	}
	ec.mu.Lock()
	ec.sleepUntil = at.Add(time.Duration(forS) * time.Second)
	ec.ready = false
	ec.mu.Unlock()
	log.Printf("relay: edge endpoint %s goes to sleep for %ds", ec.ep.EndpointID, forS)
	time.AfterFunc(edgeSleepGrace, func() {
		select {
		case <-ec.done:
		default:
			ec.setCloseReason(EdgeReasonSleep)
			ec.base.Close()
		}
	})
}

// setResources replaces the accepted resources and compiles their schemas.
func (ec *edgeConn) setResources(list []EdgeResource) {
	resources := make(map[string]*edgeRes, len(list))
	byID := make(map[string]string, len(list))
	for _, r := range list {
		if r.Key == "" {
			continue
		}
		if r.ResourceType == "" {
			r.ResourceType = EdgeResourceDevice
		}
		er := &edgeRes{r: r, events: map[string]*jsonschema.Resolved{}, eventErrs: map[string]error{}}
		for name, ev := range r.Capabilities.Events {
			if absentJSON(ev.PayloadSchema) {
				er.events[name] = nil
				continue
			}
			s, err := compileEdgeSchema(ev.PayloadSchema)
			if err != nil {
				log.Printf("relay: edge endpoint %s resource %s event %s: payload_schema cannot be compiled: %v", ec.ep.EndpointID, r.Key, name, err)
				er.eventErrs[name] = err
			}
			er.events[name] = s
		}
		if !absentJSON(r.Capabilities.StateSchema) {
			er.state, er.stateErr = compileEdgeSchema(r.Capabilities.StateSchema)
			if er.stateErr != nil {
				log.Printf("relay: edge endpoint %s resource %s: state_schema cannot be compiled: %v", ec.ep.EndpointID, r.Key, er.stateErr)
			}
		}
		resources[r.Key] = er
		if r.ID != "" {
			byID[r.ID] = r.Key
		}
	}
	ec.mu.Lock()
	ec.resources = resources
	ec.byID = byID
	ec.mu.Unlock()
}

func compileEdgeSchema(raw json.RawMessage) (*jsonschema.Resolved, error) {
	var s jsonschema.Schema
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	return s.Resolve(nil)
}

func validateEdgeJSON(s *jsonschema.Resolved, raw json.RawMessage) error {
	if s == nil {
		return nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return err
	}
	return s.Validate(v)
}

func (ec *edgeConn) resource(key string) *edgeRes {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	return ec.resources[key]
}

// onAck takes an ack: it answers the waiting SendEdgeCommand, or (nobody waits: a late ack, an ack on a later
// connection, an ack after a recheck) goes to the backend as a report, with journal_ack when control retires it.
func (ec *edgeConn) onAck(m map[string]json.RawMessage, id string) {
	status, _ := rawString(m["status"])
	replayed, ok1 := rawBool(m["replayed"])
	recorded, ok2 := rawOptBool(m["recorded"])
	// A compact device names the attempt only (spec 3.2): with no id the seq says which, and the backend resolves it.
	frameSeq, _, _ := rawInt(m["seq"], 0, 1<<62)
	if (id == "" && frameSeq <= 0) || (status != EdgeCommandDone && status != EdgeCommandFailed) || !ok1 || !ok2 {
		ec.sendError("invalid_ack", "an ack needs the command's id and status done or failed; replayed and recorded are booleans", id, "ack")
		return
	}
	res := EdgeCommandResult{ID: id, Status: status, Replayed: replayed, Recorded: recorded}
	if !absentJSON(m["result"]) {
		res.Result = m["result"]
	}
	if raw := m["error"]; !absentJSON(raw) {
		if s, ok := rawString(raw); ok {
			res.Error = s
		} else {
			res.Error = string(raw)
		}
	}
	if id == "" {
		ec.report(EdgeCommandReport{Seq: frameSeq, Report: status, Result: res.Result, Error: res.Error, Recorded: recorded}, "ack")
		return
	}
	seq := ec.seqOf(id) // before the recheck frame that may name it is done
	ec.recheckAnswered(id)
	edgeFault(EdgeFaultAck, ec, id) // boundary 8: the router got the ack (build tag edgefault)
	if ec.deliver(id, res) {
		return
	}
	ec.report(EdgeCommandReport{ID: id, Seq: seq, Report: status, Result: res.Result, Error: res.Error, Recorded: recorded}, "ack")
}

// onStage takes a stage frame of a journal-tracked command: a waiting SendEdgeCommand keeps waiting and remembers
// the stage, and the stage is reported to the backend.
func (ec *edgeConn) onStage(m map[string]json.RawMessage, id string) {
	if !ec.isReady() {
		ec.sendError("not_ready", "send hello and wait for welcome first", id, "stage")
		return
	}
	stage, ok := rawString(m["stage"])
	frameSeq, _, _ := rawInt(m["seq"], 0, 1<<62)
	if (id == "" && frameSeq <= 0) || !ok || (stage != EdgeStageReceived && stage != EdgeStageExecuting) {
		ec.sendError("invalid_stage", "a stage frame needs the command's id and stage received or executing", id, "stage")
		return
	}
	if id == "" {
		ec.report(EdgeCommandReport{Seq: frameSeq, Report: stage}, "stage")
		return
	}
	ec.mu.Lock()
	if _, waiting := ec.waiters[id]; waiting {
		ec.stages[id] = stage
	}
	ec.mu.Unlock()
	seq := ec.seqOf(id)
	ec.recheckAnswered(id)
	ec.report(EdgeCommandReport{ID: id, Seq: seq, Report: stage}, "stage")
}

// onDeviceError takes an error frame from the device. A refusal code (section 2.3) means the command named was not
// executed: it is reported (refused) and answers a waiting call failed with NotExecuted. Any other error naming a
// waiting command fails it with the code.
func (ec *edgeConn) onDeviceError(m map[string]json.RawMessage, id string) {
	code, _ := rawString(m["code"])
	msg, _ := rawString(m["message"])
	if frameSeq, _, _ := rawInt(m["seq"], 0, 1<<62); id == "" && frameSeq > 0 && edgeDeviceRefusals[code] {
		ec.report(EdgeCommandReport{Seq: frameSeq, Report: EdgeReportRefused, Code: code, Error: msg}, "refusal")
		return
	}
	if id != "" && edgeDeviceRefusals[code] {
		seq := ec.seqOf(id)
		ec.recheckAnswered(id)
		ec.deliver(id, EdgeCommandResult{ID: id, Status: EdgeCommandFailed, Code: code, Error: msg, NotExecuted: true})
		ec.report(EdgeCommandReport{ID: id, Seq: seq, Report: EdgeReportRefused, Code: code, Error: msg}, "refusal")
		return
	}
	if id != "" && ec.deliver(id, EdgeCommandResult{ID: id, Status: EdgeCommandFailed, Code: code, Error: msg}) {
		return
	}
	log.Printf("relay: edge endpoint %s sent error %q (id %q)", ec.ep.EndpointID, truncate(code, 64), truncate(id, 64))
}

func (ec *edgeConn) deliver(id string, res EdgeCommandResult) bool {
	ec.mu.Lock()
	chans := ec.waiters[id]
	delete(ec.waiters, id)
	delete(ec.stages, id)
	ec.mu.Unlock()
	for _, ch := range chans {
		deliverResult(ch, res)
	}
	return len(chans) > 0
}

// dropWaiter removes ch from the waiters of id and returns the last stage id reached.
func (ec *edgeConn) dropWaiter(id string, ch chan EdgeCommandResult) string {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	stage := ec.stages[id]
	list := ec.waiters[id]
	for i, c := range list {
		if c == ch {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(ec.waiters, id)
		delete(ec.stages, id)
	} else {
		ec.waiters[id] = list
	}
	return stage
}

// rememberSent records the seq of a command sent on this connection, for reports about it that name only its id.
func (ec *edgeConn) rememberSentLocked(id string, seq int64) {
	if _, ok := ec.sent[id]; !ok {
		ec.sentOrder = append(ec.sentOrder, id)
		if len(ec.sentOrder) > edgeSentMemory {
			delete(ec.sent, ec.sentOrder[0])
			ec.sentOrder = ec.sentOrder[1:]
		}
	}
	ec.sent[id] = seq
}

// seqOf is the seq of a command sent on this connection or named by its recheck frame, 0 when unknown.
func (ec *edgeConn) seqOf(id string) int64 {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	if seq, ok := ec.sent[id]; ok {
		return seq
	}
	if ec.recheck != nil {
		return ec.recheck.seqs[id]
	}
	return 0
}

// ---------------------------------------------------------------------------------------------------------------
// Commands.

func clampEdgeTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return EdgeCommandDefaultTimeout
	}
	if d > EdgeCommandMaxTimeout {
		return EdgeCommandMaxTimeout
	}
	return d
}

func (ec *edgeConn) sendCommand(ctx context.Context, cmd EdgeCommand) EdgeCommandResult {
	timeout := clampEdgeTimeout(cmd.Timeout)
	fail := func(code, msg string) EdgeCommandResult {
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandFailed, Code: code, Error: msg}
	}
	args := cmd.Args
	if absentJSON(args) {
		args = json.RawMessage(`{}`)
	}
	if !json.Valid(args) {
		return fail("invalid_args", "args must be JSON")
	}
	if cmd.Order != "" && cmd.Order != EdgeOrderLatest {
		return fail("invalid_order", `order must be empty or "latest"`)
	}
	ttl := cmd.TTL
	if ttl <= 0 {
		ttl = timeout
	}

	ec.mu.Lock()
	key := cmd.Resource
	if cmd.ResourceID != "" {
		key = ec.byID[cmd.ResourceID]
	}
	r := ec.resources[key]
	switch {
	case ec.closed || !ec.ready:
		ec.mu.Unlock()
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandNotConnected, Error: "the endpoint is not connected"}
	case cmd.Epoch != ec.epoch:
		ec.mu.Unlock()
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandNotConnected, Code: EdgeCodeStaleSession,
			Error: fmt.Sprintf("the command is for session %d; the endpoint's connection is session %d", cmd.Epoch, ec.epoch)}
	case r == nil:
		ec.mu.Unlock()
		return fail("unknown_resource", "the resource is not an accepted resource of this endpoint")
	}
	if _, ok := r.r.Capabilities.Commands[cmd.Command]; !ok {
		ec.mu.Unlock()
		return fail("unknown_command", "the command is not accepted for this resource")
	}
	// Compact protocol spec 2.6: a command authorized against another meaning of it (the firmware changed) is not
	// sent.
	if sig := ec.sigs[key+"/"+cmd.Command]; cmd.Sig != "" && sig != "" && sig != cmd.Sig {
		ec.mu.Unlock()
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandFailed, Code: EdgeCodeIncompatibleProfile, NotExecuted: true,
			Error: "the device's firmware changed this command since it was authorized; nothing was sent"}
	}
	if cmd.TTL > 0 && ttl < edgeMinAdmission {
		ec.mu.Unlock()
		// Section 3.5: too little time left to admit it; expire it instead of sending.
		ec.report(EdgeCommandReport{ID: cmd.ID, Seq: cmd.Seq, Report: EdgeReportExpired}, "expiry")
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandFailed, Code: "expired", NotExecuted: true, Error: "less than 500 ms left to the dispatch deadline"}
	}
	frame, err := json.Marshal(edgeCommandFrame{V: EdgeProtocolVersion, Type: "command", ID: cmd.ID, Seq: cmd.Seq, Epoch: cmd.Epoch, Resource: key,
		Command: cmd.Command, Args: args, TTLMs: ttl.Milliseconds(), Journal: cmd.Journal, Order: cmd.Order})
	if err != nil || len(frame) > EdgeMaxFrameBytes {
		ec.mu.Unlock()
		return fail("frame_too_large", "the command frame would be over 64 KB")
	}
	ch := make(chan EdgeCommandResult, 1)
	ec.waiters[cmd.ID] = append(ec.waiters[cmd.ID], ch)
	ec.rememberSentLocked(cmd.ID, cmd.Seq)
	ec.mu.Unlock()

	if err := ec.base.Send(frame); err != nil {
		// A failed write may still have reached the device in part: the outcome is unknown.
		stage := ec.dropWaiter(cmd.ID, ch)
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandUnknown, UnknownReason: EdgeUnknownConnectionLost, Stage: stage, Error: "sending the command failed: " + err.Error()}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return res
	case <-timer.C:
		stage := ec.dropWaiter(cmd.ID, ch)
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandUnknown, UnknownReason: EdgeUnknownNoAck, Stage: stage, Error: fmt.Sprintf("no ack within %s", timeout)}
	case <-ctx.Done():
		stage := ec.dropWaiter(cmd.ID, ch)
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandUnknown, UnknownReason: EdgeUnknownNoAck, Stage: stage, Error: "stopped waiting: " + ctx.Err().Error()}
	}
}
