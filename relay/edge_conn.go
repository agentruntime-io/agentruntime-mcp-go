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
	V          int                 `json:"v"`
	Type       string              `json:"type"`
	EndpointID string              `json:"endpoint_id"`
	Accepted   map[string][]string `json:"accepted"`
	Pending    map[string][]string `json:"pending"`
	Limits     EdgeLimits          `json:"limits"`
	Recheck    []string            `json:"recheck,omitempty"`
	Queued     int                 `json:"queued"`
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
	Resource string          `json:"resource"`
	Command  string          `json:"command"`
	Args     json.RawMessage `json:"args"`
	TTLMs    int64           `json:"ttl_ms"`
}

type edgeErrorFrame struct {
	V       int    `json:"v"`
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
	ID      string `json:"id,omitempty"`
}

type edgeSimpleFrame struct {
	V      int    `json:"v"`
	Type   string `json:"type"`
	ID     string `json:"id,omitempty"`
	Reason string `json:"reason,omitempty"`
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
	tokens  float64
	at      time.Time
	stateAt map[string]time.Time
	// otaSecond and otaCount count ota_status frames in the current second (edgeOTAStatusPerSecond).
	otaSecond int64
	otaCount  int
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
	return &edgeLimits{tokens: EdgeEventBurst, at: now, stateAt: map[string]time.Time{}}
}

// takeEvent spends one event token: 10 per second, burst 50, refilled by arrival time.
func (l *edgeLimits) takeEvent(at time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if at.After(l.at) {
		l.tokens += at.Sub(l.at).Seconds() * EdgeEventRate
		if l.tokens > EdgeEventBurst {
			l.tokens = EdgeEventBurst
		}
		l.at = at
	}
	if l.tokens < 1-edgeEventSlack {
		return false
	}
	l.tokens--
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
	jobs chan func(context.Context)
	done chan struct{} // closed when the read loop has ended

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
	lastSeen    time.Time
	rechecked   map[string]bool // ids of the last welcome.recheck
	sleepUntil  time.Time       // set by a sleep frame: the device said it sleeps until then (Phase 4 D9)
	// Phase 5: keySlot is the verify answer's key slot, connectedAt when the session started, features the hello's
	// device.features, rekeyID the rekey frame waiting for its ack (edge_rekey.go).
	keySlot     string
	connectedAt time.Time
	features    []string
	rekeyID     string
}

func newEdgeConn(s *Server, wire EdgeWire, id EdgeIdentity) *edgeConn {
	ep := EdgeEndpoint{TenantID: id.TenantID, EndpointID: id.EndpointID, ProjectID: id.ProjectID}
	base := &Conn{ID: uuid.NewString(), Kind: "edge", TenantID: id.TenantID, InstanceID: id.EndpointID, LastSeen: time.Now(), Mux: NewRequestMultiplexer(0)}
	attachEdgeWire(base, wire)
	ec := &edgeConn{s: s, wire: wire, base: base, ep: ep, lim: newEdgeLimits(time.Now()), jobs: make(chan func(context.Context), edgeJobQueue), done: make(chan struct{}),
		mcpSlots:  make(chan struct{}, s.edgeMCPConcurrency()),
		resources: map[string]*edgeRes{}, byID: map[string]string{}, waiters: map[string][]chan EdgeCommandResult{},
		keySlot: id.KeySlot, connectedAt: time.Now()}
	ec.mcpLimit.Store(EdgeMaxFrameBytes)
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

func (s *Server) edgeTiming() (ping, stale, hello time.Duration) {
	ping, stale, hello = s.edgePing, s.edgeStale, s.edgeHelloWait
	if ping <= 0 {
		ping = edgeDefaultPing
	}
	if stale <= 0 {
		stale = edgeDefaultStaleAfter
	}
	if hello <= 0 {
		hello = edgeDefaultHelloWait
	}
	return
}

// runEdgeSession serves one verified device connection until it ends.
func (s *Server) runEdgeSession(wire EdgeWire, id EdgeIdentity) {
	ec := newEdgeConn(s, wire, id)
	t := s.edgeTable()
	if old := t.register(ec); old != nil && old != ec {
		log.Printf("relay: edge endpoint %s reconnected; closing the previous session (replaced)", ec.ep.EndpointID)
		go old.closeWithReason(EdgeCloseReplaced)
	}
	s.edgeClaim(ec)
	if r, ok := wire.(EdgeWireRegistrar); ok {
		r.EdgeRegistered()
	}
	log.Printf("relay: edge endpoint %s connected (tenant=%s)", ec.ep.EndpointID, ec.ep.TenantID)
	go ec.runJobs()
	pingEvery, staleAfter, helloWait := s.edgeTiming()
	stopPing := make(chan struct{})
	if !wire.OwnsKeepalive() {
		go ec.pinger(pingEvery, stopPing)
	}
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
	close(stopPing)
	ec.markClosed()
	owned := t.unregister(ec)
	if owned {
		s.edgeRelease(ec)
	}
	ec.base.Close()
	ec.mu.Lock()
	wasOnline := ec.online
	wakeAt := ec.sleepUntil
	ec.mu.Unlock()
	off := EdgeConnectivity{Status: EdgeOffline, Reason: reason, At: time.Now(), Transport: wire.Transport()}
	if !wakeAt.IsZero() && (reason == "disconnect" || reason == "heartbeat_timeout" || reason == EdgeReasonSleep) {
		off.Reason, off.WakeAt = EdgeReasonSleep, wakeAt
	}
	log.Printf("relay: edge endpoint %s disconnected (%s)", ec.ep.EndpointID, off.Reason)
	if owned && wasOnline {
		ec.jobs <- func(ctx context.Context) {
			_ = ec.s.Config.EdgeBackend.Connectivity(ctx, ec.ep, off)
		}
	}
	close(ec.jobs)
}

// readLoop reads frames until the wire ends and returns why it ended. A wire that owns keepalive gets no read
// deadline: it drops a silent device itself.
func (ec *edgeConn) readLoop(staleAfter time.Duration) string {
	deadlines := !ec.wire.OwnsKeepalive()
	ec.wire.SetReadLimit(edgeReadLimit)
	if deadlines {
		_ = ec.wire.SetReadDeadline(time.Now().Add(staleAfter))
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
				log.Printf("relay: edge endpoint %s sent nothing for %s; evicting", ec.ep.EndpointID, staleAfter)
				return "heartbeat_timeout"
			}
			return "disconnect"
		}
		now := time.Now()
		if deadlines {
			_ = ec.wire.SetReadDeadline(now.Add(staleAfter))
		}
		ec.handleFrame(text, data, now)
		ec.maybeReportSeen(now)
	}
}

func (ec *edgeConn) pinger(every time.Duration, stop <-chan struct{}) {
	t := time.NewTicker(every)
	defer t.Stop()
	n := 0
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		}
		n++
		if err := ec.base.Send(mustJSON(edgeSimpleFrame{V: EdgeProtocolVersion, Type: "ping", ID: fmt.Sprintf("p%d", n)})); err != nil {
			return
		}
	}
}

// runJobs makes the backend calls of one connection in order (online, events, state, offline), off the read loop.
func (ec *edgeConn) runJobs() {
	for job := range ec.jobs {
		ctx, cancel := context.WithTimeout(context.Background(), edgeBackendTimeout)
		job(ctx)
		cancel()
	}
}

// enqueue queues a backend call without blocking; false when the queue is full.
func (ec *edgeConn) enqueue(job func(context.Context)) bool {
	select {
	case ec.jobs <- job:
		return true
	default:
		return false
	}
}

func (ec *edgeConn) maybeReportSeen(now time.Time) {
	ec.mu.Lock()
	due := ec.online && !ec.closed && now.Sub(ec.lastSeen) >= edgeSeenInterval
	if due {
		ec.lastSeen = now
	}
	ec.mu.Unlock()
	if due {
		ec.enqueue(func(ctx context.Context) {
			_ = ec.s.Config.EdgeBackend.Connectivity(ctx, ec.ep, EdgeConnectivity{Status: EdgeSeen, At: now})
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
func (ec *edgeConn) closeWithReason(reason string) {
	ec.setCloseReason(reason)
	ec.mu.Lock()
	ec.ready = false // no new commands or MCP calls on a closing socket
	ec.mu.Unlock()
	if ec.base.Send(mustJSON(edgeSimpleFrame{V: EdgeProtocolVersion, Type: "close", Reason: reason})) == nil {
		select {
		case <-ec.done:
		case <-time.After(edgeCloseGrace):
		}
		ec.wire.SendClose(reason)
	}
	ec.base.Close()
}

// markClosed stops new commands and answers every waiting one with unknown: it was sent and the socket dropped.
func (ec *edgeConn) markClosed() {
	ec.mu.Lock()
	ec.closed = true
	waiters := ec.waiters
	ec.waiters = map[string][]chan EdgeCommandResult{}
	ec.mu.Unlock()
	for id, chans := range waiters {
		for _, ch := range chans {
			deliverResult(ch, EdgeCommandResult{ID: id, Status: EdgeCommandUnknown, Error: "the connection dropped after the command was sent"})
		}
	}
}

func deliverResult(ch chan EdgeCommandResult, r EdgeCommandResult) {
	select {
	case ch <- r:
	default:
	}
}

func (ec *edgeConn) sendError(code, message, id, frameType string) {
	if frameType != "" {
		log.Printf("relay: edge endpoint %s refused a %s frame: %s", ec.ep.EndpointID, frameType, code)
	}
	_ = ec.base.Send(mustJSON(edgeErrorFrame{V: EdgeProtocolVersion, Type: "error", Code: code, Message: message, ID: id}))
}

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
	if !text {
		ec.sendError("unsupported_frame", "the protocol uses text frames only", "", "binary")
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
		ec.sendError("unsupported_version", "v must be 1", id, typ)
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
	fw, ok := rawString(m["fw"])
	if !ok || len(fw) > edgeMaxFirmwareBytes {
		ec.sendError("invalid_hello", "fw must be a string of at most 200 bytes", id, "hello")
		return
	}
	caps := m["capabilities"]
	if !isJSONObject(caps) {
		ec.sendError("invalid_hello", "capabilities must be the capability document (a JSON object)", id, "hello")
		return
	}
	device, features, derr := parseEdgeDevice(m["device"])
	if derr != nil {
		ec.sendError("invalid_hello", derr.Error(), id, "hello")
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
		ConnectedAt: ec.edgeConnectedAt(), OTAResult: otaResult})
	cancel()
	var refusal *EdgeRefusal
	if errors.As(err, &refusal) {
		code := refusal.Code
		if code == "" {
			code = "invalid_capabilities"
		}
		ec.sendError(code, refusal.Message, id, "hello")
		return
	}
	if err != nil {
		log.Printf("relay: edge endpoint %s: announce failed: %v", ec.ep.EndpointID, err)
		ec.sendError("unavailable", "the platform cannot take the announcement now; reconnect later", id, "")
		ec.setCloseReason("announce_failed")
		ec.base.Close()
		return
	}
	ec.mu.Lock()
	ec.fw = fw
	ec.features = features
	ec.mu.Unlock()
	ec.setMCPLimit(ec.negotiateMCPLimit(m["limits"], w))
	rekey, offer := w.Rekey, w.OTA
	w.Rekey, w.OTA = nil, nil
	if err := ec.applyWelcome(w); err != nil {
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
		ec.jobs <- func(ctx context.Context) {
			_ = backend.Connectivity(ctx, ec.ep, EdgeConnectivity{Status: EdgeOnline, FirmwareVersion: fw, At: time.Now(), Transport: ec.wire.Transport(), Device: device})
		}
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
// limits are this connection's: a welcome pushed later keeps the MCP frame limit set at hello.
func (ec *edgeConn) applyWelcome(w EdgeWelcome) error {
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
	ec.mu.Unlock()
	recheck := make([]string, 0, len(w.Recheck))
	seen := map[string]bool{}
	for _, id := range w.Recheck {
		if id = strings.TrimSpace(id); id != "" && !seen[id] {
			seen[id] = true
			recheck = append(recheck, id)
		}
	}
	frame := edgeWelcomeFrame{V: EdgeProtocolVersion, Type: "welcome", EndpointID: ec.ep.EndpointID, Accepted: accepted, Pending: pending,
		Limits: EdgeLimits{MCPFrameBytes: ec.mcpFrameLimit()}, Recheck: recheck, Queued: max(w.Queued, 0)}
	ec.mu.Lock()
	if len(recheck) > 0 {
		ec.rechecked = seen
	}
	ec.mu.Unlock()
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

func (ec *edgeConn) onEvent(m map[string]json.RawMessage, id string, at time.Time) {
	if !ec.isReady() {
		ec.sendError("not_ready", "send hello and wait for welcome first", id, "event")
		return
	}
	if !ec.lim.takeEvent(at) {
		ec.sendError("rate_limited", "over 10 events per second (burst 50)", id, "event")
		return
	}
	resource, ok1 := rawString(m["resource"])
	name, ok2 := rawString(m["event"])
	key, ok3 := rawString(m["key"])
	if !ok1 || !ok2 || !ok3 || len(key) > edgeMaxEventKeyBytes {
		ec.sendError("invalid_event", "resource, event and key must be strings; key at most 256 bytes", id, "event")
		return
	}
	r := ec.resource(resource)
	if r == nil {
		ec.sendError("unknown_resource", "resource not accepted", id, "event")
		return
	}
	schema, declared := r.events[name]
	if !declared {
		ec.sendError("unknown_event", "event not declared", id, "event")
		return
	}
	if err := r.eventErrs[name]; err != nil {
		ec.sendError("invalid_payload", "the event's payload_schema cannot be checked", id, "event")
		return
	}
	payload := m["payload"]
	if absentJSON(payload) {
		payload = json.RawMessage(`{}`)
	}
	if err := validateEdgeJSON(schema, payload); err != nil {
		ec.sendError("invalid_payload", truncate(err.Error(), 500), id, "event")
		return
	}
	ev := EdgeEvent{ResourceID: r.r.ID, Resource: resource, Event: name, Key: key, Payload: payload, ReceivedAt: at}
	if key != "" {
		ev.EventKey = ec.ep.EndpointID + ":" + key
	} else {
		ev.EventKey = ec.ep.EndpointID + ":relay-" + uuid.NewString()
	}
	if !ec.enqueue(func(ctx context.Context) {
		if err := ec.s.Config.EdgeBackend.Event(ctx, ec.ep, ev); err != nil {
			ec.backendRefused(err, id, "event")
		}
	}) {
		ec.sendError("busy", "too many frames waiting; slow down", id, "event")
	}
}

func (ec *edgeConn) onState(m map[string]json.RawMessage, id string, at time.Time) {
	if !ec.isReady() {
		ec.sendError("not_ready", "send hello and wait for welcome first", id, "state")
		return
	}
	resource, ok := rawString(m["resource"])
	if !ok {
		ec.sendError("invalid_state", "resource must be a string", id, "state")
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
	switch {
	case absentJSON(r.r.Capabilities.StateSchema):
		ec.sendError("invalid_state", "the resource declares no state_schema", id, "state")
		return
	case r.stateErr != nil:
		ec.sendError("invalid_state", "the resource's state_schema cannot be checked", id, "state")
		return
	case absentJSON(state):
		ec.sendError("invalid_state", "state is missing", id, "state")
		return
	}
	if err := validateEdgeJSON(r.state, state); err != nil {
		ec.sendError("invalid_state", truncate(err.Error(), 500), id, "state")
		return
	}
	st := EdgeState{ResourceID: r.r.ID, Resource: resource, State: state, ReceivedAt: at}
	if !ec.enqueue(func(ctx context.Context) {
		if err := ec.s.Config.EdgeBackend.State(ctx, ec.ep, st); err != nil {
			ec.backendRefused(err, id, "state")
		}
	}) {
		ec.sendError("busy", "too many frames waiting; slow down", id, "state")
	}
}

// backendRefused tells the device that an event or state did not go through.
func (ec *edgeConn) backendRefused(err error, id, frameType string) {
	var refusal *EdgeRefusal
	if errors.As(err, &refusal) && refusal.Code != "" {
		ec.sendError(refusal.Code, refusal.Message, id, frameType)
		return
	}
	log.Printf("relay: edge endpoint %s: %s not delivered: %v", ec.ep.EndpointID, frameType, err)
	ec.sendError("unavailable", "the platform could not take this "+frameType+"; it was dropped", id, frameType)
}

func (ec *edgeConn) onAck(m map[string]json.RawMessage, id string) {
	status, _ := rawString(m["status"])
	if id == "" || (status != EdgeCommandDone && status != EdgeCommandFailed) {
		ec.sendError("invalid_ack", "an ack needs the command's id and status done or failed", id, "ack")
		return
	}
	res := EdgeCommandResult{ID: id, Status: status}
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
	if ec.deliver(id, res) {
		return
	}
	ec.mu.Lock()
	rechecked := ec.rechecked[id]
	delete(ec.rechecked, id)
	ec.mu.Unlock()
	ob, ok := ec.s.Config.EdgeBackend.(EdgeOutcomeBackend)
	if !ok {
		log.Printf("relay: edge endpoint %s: ack for %s, which nobody waits for (late or repeated; rechecked=%v)", ec.ep.EndpointID, truncate(id, 64), rechecked)
		return
	}
	// The outcome of a command whose caller was answered unknown, or that welcome.recheck asked about.
	queued := ec.enqueue(func(ctx context.Context) {
		if err := ob.CommandOutcome(ctx, ec.ep, res, rechecked); err != nil {
			log.Printf("relay: edge endpoint %s: outcome of %s not recorded: %v", ec.ep.EndpointID, truncate(id, 64), err)
		}
	})
	if !queued {
		log.Printf("relay: edge endpoint %s: outcome of %s dropped (job queue full)", ec.ep.EndpointID, truncate(id, 64))
	}
}

// onDeviceError takes an error frame from the device: one naming a waiting command fails it with the code.
func (ec *edgeConn) onDeviceError(m map[string]json.RawMessage, id string) {
	code, _ := rawString(m["code"])
	msg, _ := rawString(m["message"])
	if id != "" && ec.deliver(id, EdgeCommandResult{ID: id, Status: EdgeCommandFailed, Code: code, Error: msg}) {
		return
	}
	log.Printf("relay: edge endpoint %s sent error %q (id %q)", ec.ep.EndpointID, truncate(code, 64), truncate(id, 64))
}

func (ec *edgeConn) deliver(id string, res EdgeCommandResult) bool {
	ec.mu.Lock()
	chans := ec.waiters[id]
	delete(ec.waiters, id)
	ec.mu.Unlock()
	for _, ch := range chans {
		deliverResult(ch, res)
	}
	return len(chans) > 0
}

func (ec *edgeConn) dropWaiter(id string, ch chan EdgeCommandResult) {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	list := ec.waiters[id]
	for i, c := range list {
		if c == ch {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(ec.waiters, id)
	} else {
		ec.waiters[id] = list
	}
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
	case r == nil:
		ec.mu.Unlock()
		return fail("unknown_resource", "the resource is not an accepted resource of this endpoint")
	}
	if _, ok := r.r.Capabilities.Commands[cmd.Command]; !ok {
		ec.mu.Unlock()
		return fail("unknown_command", "the command is not accepted for this resource")
	}
	frame, err := json.Marshal(edgeCommandFrame{V: EdgeProtocolVersion, Type: "command", ID: cmd.ID, Resource: key, Command: cmd.Command, Args: args, TTLMs: timeout.Milliseconds()})
	if err != nil || len(frame) > EdgeMaxFrameBytes {
		ec.mu.Unlock()
		return fail("frame_too_large", "the command frame would be over 64 KB")
	}
	ch := make(chan EdgeCommandResult, 1)
	ec.waiters[cmd.ID] = append(ec.waiters[cmd.ID], ch)
	ec.mu.Unlock()

	if err := ec.base.Send(frame); err != nil {
		// A failed write may still have reached the device in part: the outcome is unknown.
		ec.dropWaiter(cmd.ID, ch)
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandUnknown, Error: "sending the command failed: " + err.Error()}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return res
	case <-timer.C:
		ec.dropWaiter(cmd.ID, ch)
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandUnknown, Error: fmt.Sprintf("no ack within %s", timeout)}
	case <-ctx.Done():
		ec.dropWaiter(cmd.ID, ch)
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandUnknown, Error: "stopped waiting: " + ctx.Err().Error()}
	}
}
