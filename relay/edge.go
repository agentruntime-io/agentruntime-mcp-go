package relay

// Edge, Phase 2 (monorepo docs/architecture/EDGE_PHASE2_SPEC.md sections 3, 4, 7 and 9): devices keep one outbound
// WebSocket to the relay, authenticated with their own endpoint key, and speak version 1 of the Edge frames. This
// file holds the router-facing API (EdgeBackend, the command call, the close route) and the endpoint connection
// table; edge_conn.go runs one device socket.
//
// The relay never calls control-service itself. The router implements EdgeBackend on top of control's internal
// edge routes and passes it in ServerConfig.EdgeBackend.

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const (
	// EdgeConnectPath is the device WebSocket route. The device key travels only in Authorization: Bearer are_….
	EdgeConnectPath = "/v1/edge/connect"
	// EdgeMQTTPath serves MQTT over WebSocket (Phase 4) when ServerConfig.EdgeMQTTWebSocket is on. The device key is
	// the MQTT CONNECT password; topics edge/v1/{endpoint_id}/up and /down carry the same v1 frames.
	EdgeMQTTPath = "/v1/edge/mqtt"
	// EdgeEndpointPrefix starts the relay-token routes about one endpoint: POST {prefix}{endpoint_id}/close.
	EdgeEndpointPrefix = "/relay/edge/endpoints/"
	// EdgeResourcePrefix starts the relay-token routes about one resource: POST {prefix}{resource_id}/desired
	// (Phase 3, desired state).
	EdgeResourcePrefix = "/relay/edge/resources/"
	// EdgeMaxDesiredBodyBytes caps the body of the desired route.
	EdgeMaxDesiredBodyBytes = 128 * 1024

	EdgeProtocolVersion = 1
	// EdgeMaxFrameBytes caps every frame in both directions (spec section 9, D4).
	EdgeMaxFrameBytes = 64 * 1024
	// EdgeMaxJSONDepth caps the nesting of a frame's JSON (spec section 9).
	EdgeMaxJSONDepth = 32
	// EdgeCommandDefaultTimeout and EdgeCommandMaxTimeout bound the wait for a command's ack (D3).
	EdgeCommandDefaultTimeout = 10 * time.Second
	EdgeCommandMaxTimeout     = 60 * time.Second
	// EdgeVerifyCacheMaxTTL is the longest a verified key is trusted without asking the backend again.
	EdgeVerifyCacheMaxTTL = 60 * time.Second
	// EdgeEventRate and EdgeEventBurst are the per-endpoint event limit; EdgeStateInterval the per-resource state
	// limit (D4).
	EdgeEventRate     = 10.0
	EdgeEventBurst    = 50.0
	EdgeStateInterval = time.Second
	// EdgeDefaultMCPFrameBytes and EdgeMaxMCPFrameBytes bound mcp_request and mcp_response frames on a connection
	// that serves a local MCP server and said in hello it takes them (ServerConfig.EdgeMCPFrameBytes picks the
	// value). Device frames stay at EdgeMaxFrameBytes.
	EdgeDefaultMCPFrameBytes = 4 << 20
	EdgeMaxMCPFrameBytes     = 64 << 20
	// EdgeDefaultMCPConcurrency is how many MCP calls may be in flight to one endpoint (ServerConfig.EdgeMCPConcurrency).
	EdgeDefaultMCPConcurrency = 4
	// EdgeMaxWelcomeBodyBytes caps the body of the welcome push route.
	EdgeMaxWelcomeBodyBytes = 1 << 20
	// EdgeMaxSleepSeconds bounds a sleep frame's for_s (Phase 4 D9): seven days.
	EdgeMaxSleepSeconds = 7 * 24 * 3600

	edgeKeyPrefix         = "are_"
	edgeMaxKeyBytes       = 512
	edgeDefaultPing       = 30 * time.Second
	edgeDefaultStaleAfter = 90 * time.Second
	edgeDefaultHelloWait  = 30 * time.Second
	edgeBackendTimeout    = 15 * time.Second
	edgeSeenInterval      = time.Minute
	edgeVerifyCacheMax    = 10000
	// edgeSleepGrace is how long a device may stay connected after its sleep frame before the relay drops it.
	edgeSleepGrace = 10 * time.Second
)

// Transports of an edge connection (EdgeConnectivity.Transport, EdgeWire.Transport).
const (
	EdgeTransportWS   = "ws"
	EdgeTransportMQTT = "mqtt"
)

// EdgeReasonSleep is an offline reason, never a close frame reason: the device said in a sleep frame that it goes to
// sleep (Phase 4 D9); EdgeConnectivity.WakeAt says until when.
const EdgeReasonSleep = "sleep"

// Close reasons of the close frame (spec section 3.2).
const (
	EdgeCloseRevoked        = "revoked"
	EdgeCloseRotated        = "rotated"
	EdgeCloseReplaced       = "replaced"
	EdgeCloseServerShutdown = "server_shutdown"
)

// Resource types (Phase 1).
const (
	EdgeResourceDevice    = "device"
	EdgeResourceMCPServer = "mcp_server"
)

// ErrEdgeInvalidKey is what EdgeBackend.Verify returns for a malformed, unknown, wrong or revoked key. The relay
// answers 401 for it, 403 enrollment_pending for ErrEdgeEnrollmentPending; any other Verify error is read as "the
// backend cannot answer" and gets 503 (fail closed).
var ErrEdgeInvalidKey = errors.New("relay: edge key is malformed, unknown, wrong or revoked")

// EdgeRefusal is a definite "no" from the backend with a code for the device's error frame: Announce returns one
// for a capability document control refuses (code invalid_capabilities), Event and State for an event or state
// control refuses. Any other error from those calls is read as "the backend is unavailable".
type EdgeRefusal struct {
	Code    string
	Message string
}

func (e *EdgeRefusal) Error() string { return "edge: refused: " + e.Code + ": " + e.Message }

// EdgeEndpoint names the endpoint a backend call is about. It always comes from the verify answer, never from
// the device.
type EdgeEndpoint struct {
	TenantID   string
	EndpointID string
	ProjectID  string
}

// EdgeIdentity is the verify answer: control's POST /internal/edge/credentials/verify body decodes into it as is.
type EdgeIdentity struct {
	EndpointID      string         `json:"endpoint_id"`
	TenantID        string         `json:"tenant_id"`
	ProjectID       string         `json:"project_id,omitempty"`
	Name            string         `json:"name,omitempty"`
	Kind            string         `json:"kind,omitempty"`
	Status          string         `json:"status,omitempty"`
	Resources       []EdgeResource `json:"resources"`
	CacheTTLSeconds int            `json:"cache_ttl_seconds,omitempty"`
	// KeySlot says which of the endpoint's keys the presented key is (Phase 5 part D): current, or next (a key sent
	// in a rekey frame and not yet used). Promoted: this verify made the next key the current one, and the old key
	// stopped working; the relay drops every cached answer for the endpoint.
	KeySlot  string `json:"key_slot,omitempty"`
	Promoted bool   `json:"promoted,omitempty"`
}

// EdgeResource is one of an endpoint's resources with its accepted capabilities only.
type EdgeResource struct {
	ID           string           `json:"id"`
	Key          string           `json:"key"`
	ResourceType string           `json:"resource_type"`
	Name         string           `json:"name,omitempty"`
	Capabilities EdgeCapabilities `json:"capabilities"`
}

// EdgeCapabilities is what a resource may do (Phase 1 capability document, accepted part).
type EdgeCapabilities struct {
	Commands    map[string]EdgeCommandSpec `json:"commands,omitempty"`
	Events      map[string]EdgeEventSpec   `json:"events,omitempty"`
	StateSchema json.RawMessage            `json:"state_schema,omitempty"`
	MCPURL      string                     `json:"mcp_url,omitempty"`
}

// EdgeCommandSpec is one accepted command.
type EdgeCommandSpec struct {
	Description string          `json:"description,omitempty"`
	Class       string          `json:"class,omitempty"`
	InputSchema json.RawMessage `json:"input_schema,omitempty"`
}

// EdgeEventSpec is one accepted event.
type EdgeEventSpec struct {
	Description   string          `json:"description,omitempty"`
	PayloadSchema json.RawMessage `json:"payload_schema,omitempty"`
}

// EdgeAnnouncement is what a device's hello carries.
type EdgeAnnouncement struct {
	FirmwareVersion string
	Capabilities    json.RawMessage // the capability document, as the device sent it
	// Phase 5: Device is the hello's device block as sent ({hardware_id, lib, features, ota}; nil without one).
	// KeySlot is the verify answer's key_slot for the key this connection used, ConnectedAt when the relay accepted
	// the connection: control reads a device that comes back with its old key after a rekey from the two.
	Device      json.RawMessage
	KeySlot     string
	ConnectedAt time.Time
	// OTAResult is the hello's ota object after a reboot into a new image (Phase 5 part C, edge_ota.go).
	OTAResult *EdgeOTAResult
}

// EdgeWelcome is the announce answer. Resources are the endpoint's resources with their accepted capabilities after
// the announcement; the relay derives the welcome frame's accepted map (resource key -> accepted command names)
// from them, and uses them to check later frames and to route commands and MCP calls. Pending maps a resource key
// to the command names waiting for approval.
//
// The welcome frame also carries "limits": {"mcp_frame_bytes": N}, the largest mcp_request or mcp_response frame
// on this connection. The relay works N out itself (EdgeMCPFrameBytes, what the client said in hello, whether an
// mcp_server resource is accepted); a limits field in an EdgeWelcome body is ignored.
//
// Phase 3: Desired maps a resource key to its desired state; after the welcome frame the relay sends one desired
// frame per accepted resource in it ({"v":1,"type":"desired","resource":<key>,"state":{...}}), separate frames so
// the welcome stays small for boards with a small receive buffer. Recheck lists command ids whose outcome the
// platform never learned (decision D3); they go in the welcome frame's "recheck", and the device answers an ack for
// each id it still remembers. Such an ack, and any ack nobody waits for, is handed to the backend's CommandOutcome
// when it implements EdgeOutcomeBackend.
//
// Phase 4 (D9): Queued is how many queued commands the router will deliver now that the endpoint is online; it goes
// in the welcome frame's "queued", so a sleepy device knows how many commands to wait for before it sleeps.
type EdgeWelcome struct {
	Resources []EdgeResource             `json:"resources"`
	Queued    int                        `json:"queued,omitempty"`
	Pending   map[string][]string        `json:"pending,omitempty"`
	Desired   map[string]json.RawMessage `json:"desired,omitempty"`
	Recheck   []string                   `json:"recheck,omitempty"`
	// Rekey (Phase 5 part D, announce answers only) is a new key the relay sends in a rekey frame right after the
	// welcome. Ignored in a pushed welcome.
	Rekey *EdgeRekey `json:"rekey,omitempty"`
	// OTA (Phase 5 part C, announce answers only) is an offer the relay sends in an ota frame right after the
	// welcome: the "ota" frame without "v" (edge_ota.go). Not sent when Rekey is (the rekey closes the socket; the
	// platform offers again on the next connect). Ignored in a pushed welcome.
	OTA json.RawMessage `json:"ota,omitempty"`
}

// EdgeOutcomeBackend is an optional EdgeBackend extension (Phase 3, D3). CommandOutcome gets an ack that no
// SendEdgeCommand call waits for: the answer to a command listed in welcome.recheck, or one that arrived after its
// wait ended (the caller was answered unknown). Rechecked says whether the id was in the connection's last
// welcome.recheck. The backend must only resolve a command of this endpoint whose recorded outcome is unknown: the
// device can send an ack for any id.
type EdgeOutcomeBackend interface {
	CommandOutcome(ctx context.Context, ep EdgeEndpoint, res EdgeCommandResult, rechecked bool) error
}

// EdgeLimits is the welcome frame's limits object; a client's hello may carry one too, saying the most it takes.
type EdgeLimits struct {
	MCPFrameBytes int `json:"mcp_frame_bytes"`
}

// edgeMCPFrameBytes is the configured MCP frame limit, clamped.
func (s *Server) edgeMCPFrameBytes() int {
	n := s.Config.EdgeMCPFrameBytes
	switch {
	case n <= 0:
		return EdgeDefaultMCPFrameBytes
	case n < EdgeMaxFrameBytes:
		return EdgeMaxFrameBytes
	case n > EdgeMaxMCPFrameBytes:
		return EdgeMaxMCPFrameBytes
	}
	return n
}

func (s *Server) edgeMCPConcurrency() int {
	if n := s.Config.EdgeMCPConcurrency; n > 0 {
		return n
	}
	return EdgeDefaultMCPConcurrency
}

// Connectivity statuses.
const (
	EdgeOnline  = "online"  // welcome sent; FirmwareVersion set
	EdgeOffline = "offline" // the socket ended; Reason says why
	EdgeSeen    = "seen"    // still connected: update last_seen_at (at most once a minute)
)

// EdgeConnectivity is one connectivity change of an endpoint.
type EdgeConnectivity struct {
	Status          string
	FirmwareVersion string
	// Reason, for offline: disconnect, heartbeat_timeout, replaced is never sent (the new session stays online),
	// revoked, rotated, rekey (Phase 5: the device reconnects at once with its new key), server_shutdown, hello_timeout
	// or announce_failed.
	Reason string
	At     time.Time
	// Transport is the connection's transport, EdgeTransportWS or EdgeTransportMQTT (online and offline reports).
	Transport string
	// WakeAt is set with Reason sleep: when the device said it wakes up (Phase 4 D9).
	WakeAt time.Time
	// Device is the hello's device block as sent (online reports only; nil without one), Phase 5. Announce gets it
	// too; online carries it for backends that act on the online report (OTA offers, part C).
	Device json.RawMessage
}

// EdgeEvent is an event the relay accepted: its resource and event are accepted, it is within the rate limit and
// its payload passes the event's payload_schema.
type EdgeEvent struct {
	ResourceID string
	Resource   string // the resource key
	Event      string
	// Key is the device's idempotency key, empty when it sent none. EventKey is the trigger event key
	// "<endpoint_id>:<key>"; without a device key the relay makes a random one and dedup cannot help.
	Key        string
	EventKey   string
	Payload    json.RawMessage // {} when the device sent none
	ReceivedAt time.Time
}

// EdgeState is a state report the relay accepted: its resource is accepted, it is within one update per second and
// it passes the resource's state_schema.
type EdgeState struct {
	ResourceID string
	Resource   string
	State      json.RawMessage
	ReceivedAt time.Time
}

// EdgeBackend is what the router implements on top of control-service. Every call gets a context with a timeout.
type EdgeBackend interface {
	// Verify checks a device key. ErrEdgeInvalidKey for a bad key (401); any other error is 503.
	Verify(ctx context.Context, key string) (EdgeIdentity, error)
	// Announce applies the Phase 1 rules to the capability document of a hello and returns the welcome content.
	// *EdgeRefusal refuses the document (the device gets an error frame and no welcome).
	Announce(ctx context.Context, ep EdgeEndpoint, a EdgeAnnouncement) (EdgeWelcome, error)
	// Connectivity reports online, offline and last-seen changes.
	Connectivity(ctx context.Context, ep EdgeEndpoint, c EdgeConnectivity) error
	// Event hands over an accepted event (to the trigger engine).
	Event(ctx context.Context, ep EdgeEndpoint, ev EdgeEvent) error
	// State stores an accepted state report.
	State(ctx context.Context, ep EdgeEndpoint, st EdgeState) error
}

// ---------------------------------------------------------------------------------------------------------------
// Commands.

// Command outcomes (spec section 4).
const (
	EdgeCommandDone         = "done"
	EdgeCommandFailed       = "failed"
	EdgeCommandUnknown      = "unknown"       // no ack in time, or the socket dropped after sending: may or may not have run
	EdgeCommandNotConnected = "not_connected" // nothing was sent
)

// EdgeCommand is one command to deliver. Name the resource by ID (res_…) or Key.
type EdgeCommand struct {
	// ID is the command's lifecycle id; a retry with the same id is answered by the device from its dedup memory.
	// Empty: the relay makes one.
	ID         string
	ResourceID string
	Resource   string // resource key, when ResourceID is empty
	Command    string
	Args       json.RawMessage // {} when empty
	// Timeout is how long to wait for the ack, and the frame's ttl_ms: 0 means 10 s, more than 60 s means 60 s.
	Timeout time.Duration
}

// EdgeCommandResult is the device's answer, or why there is none.
type EdgeCommandResult struct {
	ID     string
	Status string          // done | failed | unknown | not_connected
	Result json.RawMessage // with done (and failed, when the device sent one)
	// Error is the device's error text with failed, or the relay's reason with unknown and not_connected.
	Error string
	// Code is set when the refusal came from an error frame or from the relay's own checks: unknown_resource,
	// unknown_command, frame_too_large, or the device's error code.
	Code string
}

// SendEdgeCommand delivers cmd to the endpoint's live connection and waits for the ack. It never queues: an
// endpoint with no ready connection gets not_connected at once. The resource and command must be in the
// connection's accepted capabilities; otherwise the answer is failed and nothing is sent. Run the Phase 1 authorize
// check before calling this.
func (s *Server) SendEdgeCommand(ctx context.Context, endpointID string, cmd EdgeCommand) EdgeCommandResult {
	if strings.TrimSpace(cmd.ID) == "" {
		cmd.ID = "cmd_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	}
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgeCommand(ctx, endpointID, cmd) // another router task may hold it (edge_registry.go)
	}
	if !ec.isReady() {
		log.Printf("relay: edge command %s to endpoint %s: not_connected", cmd.ID, endpointID)
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandNotConnected, Error: "the endpoint is not connected"}
	}
	res := ec.sendCommand(ctx, cmd)
	log.Printf("relay: edge command %s to endpoint %s resource %s %s: %s %s", cmd.ID, endpointID, cmd.Resource+cmd.ResourceID, cmd.Command, res.Status, res.Code)
	return res
}

// EdgeConnected reports whether the endpoint has a connection that finished hello and welcome.
func (s *Server) EdgeConnected(endpointID string) bool {
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgeConnected(endpointID)
	}
	return ec.isReady()
}

// CloseEdgeEndpoint sends close with reason to the endpoint's connection and drops it; it also forgets every cached
// verify answer for the endpoint, so a revoked key must be verified again. It reports whether a connection was
// closed.
func (s *Server) CloseEdgeEndpoint(endpointID, reason string) bool {
	t := s.edgeTable()
	t.forgetEndpoint(endpointID)
	ec := t.get(endpointID)
	if ec == nil {
		return s.remoteEdgeClose(endpointID, reason)
	}
	log.Printf("relay: edge endpoint %s closed by the platform (%s)", endpointID, reason)
	ec.closeWithReason(reason)
	return true
}

// CloseAllEdge closes every edge connection with reason (server_shutdown on a graceful stop).
func (s *Server) CloseAllEdge(reason string) {
	var wg sync.WaitGroup
	for _, ec := range s.edgeTable().all() {
		wg.Add(1)
		go func(ec *edgeConn) {
			defer wg.Done()
			ec.closeWithReason(reason)
		}(ec)
	}
	wg.Wait()
}

// PushEdgeWelcome replaces the endpoint's accepted set and sends it a new welcome, for example after an admin
// approved pending commands (spec section 3.3). It reports whether a ready connection got it.
func (s *Server) PushEdgeWelcome(endpointID string, w EdgeWelcome) bool {
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgePushWelcome(endpointID, w)
	}
	if !ec.isReady() {
		return false
	}
	return ec.applyWelcome(w) == nil
}

// SendEdgeDesired sends a desired frame for one resource (by id) to the endpoint's ready connection. It reports
// whether the frame was sent: false when the endpoint is not connected, the connection does not have the resource
// among its accepted ones, or the frame would be over 64 KB.
func (s *Server) SendEdgeDesired(endpointID, resourceID string, state json.RawMessage) bool {
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgeDesired(endpointID, "", resourceID, state) // another router task may hold it
	}
	if !ec.isReady() {
		return false
	}
	ec.mu.Lock()
	key := ec.byID[resourceID]
	ec.mu.Unlock()
	if key == "" {
		return false
	}
	return ec.sendDesired(key, state) == nil
}

// ---------------------------------------------------------------------------------------------------------------
// Connection table and verify cache.

type edgeTable struct {
	mu    sync.RWMutex
	conns map[string]*edgeConn // endpoint id -> its one connection
	mcp   map[string]string    // mcp_server resource id -> endpoint id, for ready connections

	cacheMu sync.Mutex
	cache   map[[32]byte]edgeCacheEntry
}

type edgeCacheEntry struct {
	id      EdgeIdentity
	expires time.Time
}

func newEdgeTable() *edgeTable {
	return &edgeTable{conns: map[string]*edgeConn{}, mcp: map[string]string{}, cache: map[[32]byte]edgeCacheEntry{}}
}

func (s *Server) edgeTable() *edgeTable {
	s.edgeOnce.Do(func() {
		if s.edge == nil {
			s.edge = newEdgeTable()
		}
	})
	return s.edge
}

func (t *edgeTable) get(endpointID string) *edgeConn {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.conns[endpointID]
}

func (t *edgeTable) all() []*edgeConn {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]*edgeConn, 0, len(t.conns))
	for _, c := range t.conns {
		out = append(out, c)
	}
	return out
}

// register makes ec the endpoint's connection and returns the one it replaced, if any. The new connection keeps the
// old one's event budget, so reconnecting does not refill it.
func (t *edgeTable) register(ec *edgeConn) *edgeConn {
	t.mu.Lock()
	defer t.mu.Unlock()
	old := t.conns[ec.ep.EndpointID]
	if old != nil {
		ec.inheritLimits(old)
		t.dropMCPLocked(ec.ep.EndpointID)
	}
	t.conns[ec.ep.EndpointID] = ec
	return old
}

// unregister removes ec only while the table still holds it, and reports whether it did.
func (t *edgeTable) unregister(ec *edgeConn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conns[ec.ep.EndpointID] != ec {
		return false
	}
	delete(t.conns, ec.ep.EndpointID)
	t.dropMCPLocked(ec.ep.EndpointID)
	return true
}

func (t *edgeTable) dropMCPLocked(endpointID string) {
	for rid, ep := range t.mcp {
		if ep == endpointID {
			delete(t.mcp, rid)
		}
	}
}

// indexMCP records ec's mcp_server resources, while the table still holds ec.
func (t *edgeTable) indexMCP(ec *edgeConn, resources []EdgeResource) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conns[ec.ep.EndpointID] != ec {
		return
	}
	t.dropMCPLocked(ec.ep.EndpointID)
	for _, r := range resources {
		if r.ResourceType == EdgeResourceMCPServer && r.ID != "" {
			t.mcp[r.ID] = ec.ep.EndpointID
		}
	}
}

// mcpTarget finds the ready connection serving the mcp_server resource id.
func (t *edgeTable) mcpTarget(resourceID string) (*edgeConn, string, bool) {
	t.mu.RLock()
	ep, ok := t.mcp[resourceID]
	var ec *edgeConn
	if ok {
		ec = t.conns[ep]
	}
	t.mu.RUnlock()
	if ec == nil || !ec.isReady() {
		return nil, "", false
	}
	key, ok := ec.mcpResourceKey(resourceID)
	return ec, key, ok
}

func edgeKeyHash(key string) [32]byte { return sha256.Sum256([]byte(key)) }

func (t *edgeTable) cached(key string, now time.Time) (EdgeIdentity, bool) {
	h := edgeKeyHash(key)
	t.cacheMu.Lock()
	defer t.cacheMu.Unlock()
	e, ok := t.cache[h]
	if !ok {
		return EdgeIdentity{}, false
	}
	if !now.Before(e.expires) {
		delete(t.cache, h)
		return EdgeIdentity{}, false
	}
	return e.id, true
}

func (t *edgeTable) remember(key string, id EdgeIdentity, now time.Time) {
	ttl := EdgeVerifyCacheMaxTTL
	if id.CacheTTLSeconds > 0 && time.Duration(id.CacheTTLSeconds)*time.Second < ttl {
		ttl = time.Duration(id.CacheTTLSeconds) * time.Second
	}
	t.cacheMu.Lock()
	defer t.cacheMu.Unlock()
	if len(t.cache) >= edgeVerifyCacheMax {
		for h, e := range t.cache {
			if !now.Before(e.expires) {
				delete(t.cache, h)
			}
		}
		if len(t.cache) >= edgeVerifyCacheMax {
			t.cache = map[[32]byte]edgeCacheEntry{}
		}
	}
	t.cache[edgeKeyHash(key)] = edgeCacheEntry{id: id, expires: now.Add(ttl)}
}

func (t *edgeTable) forgetEndpoint(endpointID string) {
	t.cacheMu.Lock()
	defer t.cacheMu.Unlock()
	for h, e := range t.cache {
		if e.id.EndpointID == endpointID {
			delete(t.cache, h)
		}
	}
}

// ---------------------------------------------------------------------------------------------------------------
// Routes.

// verifyEdgeKey authenticates a WebSocket device connect: the key comes only from the Authorization header.
func (s *Server) verifyEdgeKey(r *http.Request) (EdgeIdentity, int, error) {
	if s.Config.EdgeBackend == nil {
		return EdgeIdentity{}, http.StatusServiceUnavailable, errors.New("no edge backend configured")
	}
	key, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		return EdgeIdentity{}, http.StatusUnauthorized, errAuthMissing
	}
	id, err := s.VerifyEdgeKey(r.Context(), key)
	if errors.Is(err, ErrEdgeInvalidKey) {
		return EdgeIdentity{}, http.StatusUnauthorized, err
	}
	if errors.Is(err, ErrEdgeEnrollmentPending) {
		return EdgeIdentity{}, http.StatusForbidden, err
	}
	if err != nil {
		return EdgeIdentity{}, http.StatusServiceUnavailable, err
	}
	return id, 0, nil
}

// VerifyEdgeKey checks a device key for any transport: a yes is cached for at most 60 s, and a backend that cannot
// answer refuses (fail closed). An error wrapping ErrEdgeInvalidKey means the key is bad (WebSocket 401, MQTT "not
// authorized"); any other error means the platform cannot answer now (503, MQTT "server unavailable").
func (s *Server) VerifyEdgeKey(ctx context.Context, key string) (EdgeIdentity, error) {
	backend := s.Config.EdgeBackend
	if backend == nil {
		return EdgeIdentity{}, errors.New("no edge backend configured")
	}
	if !strings.HasPrefix(key, edgeKeyPrefix) || len(key) > edgeMaxKeyBytes {
		return EdgeIdentity{}, fmt.Errorf("%w: not an edge key", ErrEdgeInvalidKey)
	}
	t := s.edgeTable()
	now := time.Now()
	if id, ok := t.cached(key, now); ok {
		return id, nil
	}
	ctx, cancel := context.WithTimeout(ctx, edgeBackendTimeout)
	defer cancel()
	id, err := backend.Verify(ctx, key)
	if errors.Is(err, ErrEdgeInvalidKey) || errors.Is(err, ErrEdgeEnrollmentPending) {
		return EdgeIdentity{}, err
	}
	if err != nil {
		return EdgeIdentity{}, fmt.Errorf("verify unavailable: %w", err)
	}
	if strings.TrimSpace(id.EndpointID) == "" || strings.TrimSpace(id.TenantID) == "" {
		return EdgeIdentity{}, errors.New("verify answer has no endpoint or tenant")
	}
	if id.Status != "" && id.Status != "active" {
		return EdgeIdentity{}, fmt.Errorf("%w: endpoint status %q", ErrEdgeInvalidKey, id.Status)
	}
	if id.Promoted {
		// A new key was just proven: the old one must not live on in any task's cache (Phase 5 D22).
		log.Printf("relay: edge endpoint %s: new key promoted; dropping cached verify answers", id.EndpointID)
		s.forgetEdgeEverywhere(id.EndpointID)
		id.Promoted = false
		id.KeySlot = EdgeKeySlotCurrent
	}
	t.remember(key, id, now)
	return id, nil
}

// ServeEdgeWire runs one verified device connection on wire until it ends: the same session, frames, limits and
// registry as /v1/edge/connect. id must be VerifyEdgeKey's answer for the key the device presented. Other
// transports (package relay/edgemqtt) call it; it blocks.
func (s *Server) ServeEdgeWire(wire EdgeWire, id EdgeIdentity) { s.runEdgeSession(wire, id) }

// edgeUpgrader is the device connect route's own upgrader. Devices are not browsers: the endpoint key in
// Authorization proves the caller and no cookie is involved, so the Origin header is ignored whatever its value
// (arduinoWebSockets sends "Origin: file://" by default; connectors#266). Kept apart from the shared upgrader so a
// later Origin rule for browser routes cannot reach devices.
var edgeUpgrader = websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

func (s *Server) handleEdgeConnect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id, status, err := s.verifyEdgeKey(r)
	if err != nil {
		log.Printf("relay: edge connect refused from %s: %d (%v)", r.RemoteAddr, status, err)
		if status == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", `Bearer realm="edge"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if status == http.StatusForbidden {
			// Phase 5 D10: the key is right; an admin has not approved the device yet. Retry slowly.
			w.Header().Set("Retry-After", "60")
			http.Error(w, "enrollment_pending", http.StatusForbidden)
			return
		}
		w.Header().Set("Retry-After", "5")
		http.Error(w, "edge service unavailable", http.StatusServiceUnavailable)
		return
	}
	ws, err := edgeUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return // the upgrader has already answered (400 with its reason); never a 401 once the key is good
	}
	s.runEdgeSession(newWSEdgeWire(ws), id)
}

// handleEdgeEndpoint serves the relay-token routes about one endpoint, both called by control:
//
//	POST /relay/edge/endpoints/{id}/close    {"reason":"revoked"|"rotated"}  on revoke and rotate
//	POST /relay/edge/endpoints/{id}/welcome  an EdgeWelcome                  after an admin approves or rejects
//	POST /relay/edge/endpoints/{id}/rekey    {"key":"are_…"}                  on schedule or "Rotate with overlap"
func (s *Server) handleEdgeEndpoint(w http.ResponseWriter, r *http.Request) {
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, EdgeEndpointPrefix), "/")
	parts := strings.Split(rest, "/")
	if len(parts) != 2 || parts[0] == "" || (parts[1] != "close" && parts[1] != "welcome" && parts[1] != "ota" && parts[1] != "rekey") {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if parts[1] == "welcome" {
		s.handleEdgeWelcomePush(w, r, parts[0])
		return
	}
	if parts[1] == "ota" {
		s.handleEdgeOTAPush(w, r, parts[0]) // edge_ota.go
		return
	}
	if parts[1] == "rekey" {
		s.handleEdgeRekey(w, r, parts[0])
		return
	}
	var body struct {
		Reason string `json:"reason"`
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4096))
	if err != nil || (len(strings.TrimSpace(string(raw))) > 0 && json.Unmarshal(raw, &body) != nil) {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	reason := strings.TrimSpace(body.Reason)
	if reason != EdgeCloseRevoked && reason != EdgeCloseRotated {
		http.Error(w, "reason must be revoked or rotated", http.StatusBadRequest)
		return
	}
	closed := s.CloseEdgeEndpoint(parts[0], reason)
	writeJSON(w, http.StatusOK, map[string]any{"endpoint_id": parts[0], "closed": closed})
}

// handleEdgeWelcomePush replaces a connected endpoint's accepted set with the posted EdgeWelcome (the same JSON
// control's announce answers) and sends the device a new welcome. 200 {"endpoint_id","pushed"}: pushed is false
// when the endpoint has no ready connection (it gets the new set on its next hello). 400 for a body that is not
// an EdgeWelcome: invalid JSON, no resources array, or a resource without a key.
func (s *Server) handleEdgeWelcomePush(w http.ResponseWriter, r *http.Request, endpointID string) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, EdgeMaxWelcomeBodyBytes+1))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	if len(raw) > EdgeMaxWelcomeBodyBytes {
		http.Error(w, "welcome body over 1 MB", http.StatusRequestEntityTooLarge)
		return
	}
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil || probe == nil {
		http.Error(w, "body must be a JSON object (an EdgeWelcome)", http.StatusBadRequest)
		return
	}
	if res, ok := probe["resources"]; !ok || !strings.HasPrefix(strings.TrimSpace(string(res)), "[") {
		http.Error(w, "resources must be an array", http.StatusBadRequest)
		return
	}
	var welcome EdgeWelcome
	if err := json.Unmarshal(raw, &welcome); err != nil {
		http.Error(w, "invalid welcome: "+truncate(err.Error(), 200), http.StatusBadRequest)
		return
	}
	for i, res := range welcome.Resources {
		if strings.TrimSpace(res.Key) == "" {
			http.Error(w, fmt.Sprintf("resources[%d] has no key", i), http.StatusBadRequest)
			return
		}
	}
	welcome.Rekey = nil // keys travel only on the rekey route or in the announce answer
	welcome.OTA = nil   // offers travel only on the ota route or in the announce answer
	pushed := s.PushEdgeWelcome(endpointID, welcome)
	log.Printf("relay: edge endpoint %s: welcome pushed by the platform (delivered=%v)", endpointID, pushed)
	writeJSON(w, http.StatusOK, map[string]any{"endpoint_id": endpointID, "pushed": pushed})
}

// edgeDesiredRequest is the body of POST /relay/edge/resources/{id}/desired (control-service, after a desired state
// is stored).
type edgeDesiredRequest struct {
	TenantID    string          `json:"tenant_id"`
	EndpointID  string          `json:"endpoint_id"`
	ResourceKey string          `json:"resource_key"`
	State       json.RawMessage `json:"state"`
	DesiredAt   string          `json:"desired_at,omitempty"`
}

// handleEdgeResource serves the relay-token route about one resource, called by control:
//
//	POST /relay/edge/resources/{id}/desired  {"tenant_id","endpoint_id","resource_key","state",...}
//
// It sends the device a desired frame. 200 {"resource_id","sent"}: sent is false when the endpoint has no ready
// connection, the connection belongs to another workspace, or the resource id is not an accepted resource of it (the
// device then gets the desired state after its next welcome). 400 when state is not a JSON object.
func (s *Server) handleEdgeResource(w http.ResponseWriter, r *http.Request) {
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, EdgeResourcePrefix), "/")
	parts := strings.Split(rest, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] != "desired" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, EdgeMaxDesiredBodyBytes+1))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	if len(raw) > EdgeMaxDesiredBodyBytes {
		http.Error(w, "desired body over 128 KB", http.StatusRequestEntityTooLarge)
		return
	}
	var body edgeDesiredRequest
	if err := json.Unmarshal(raw, &body); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if !isJSONObject(body.State) {
		http.Error(w, "state must be a JSON object", http.StatusBadRequest)
		return
	}
	resourceID, endpointID := parts[0], strings.TrimSpace(body.EndpointID)
	if endpointID == "" {
		http.Error(w, "endpoint_id is required", http.StatusBadRequest)
		return
	}
	sent := false
	if ec := s.edgeTable().get(endpointID); ec != nil {
		if ec.ep.TenantID == strings.TrimSpace(body.TenantID) {
			sent = s.SendEdgeDesired(endpointID, resourceID, body.State)
		}
	} else {
		sent = s.remoteEdgeDesired(endpointID, strings.TrimSpace(body.TenantID), resourceID, body.State) // edge_registry.go
	}
	log.Printf("relay: edge endpoint %s resource %s: desired state from the platform (sent=%v)", endpointID, resourceID, sent)
	writeJSON(w, http.StatusOK, map[string]any{"resource_id": resourceID, "sent": sent})
}

// forwardEdgeMCP serves the MCP forward route for an mcp_server resource of a connected endpoint (spec section 7):
// the request goes over the endpoint's socket as an mcp_request frame naming the resource, and the mcp_response
// status and body come back as today's forward answers. It reports false when resourceID is not such a resource.
func (s *Server) forwardEdgeMCP(w http.ResponseWriter, r *http.Request, resourceID string) bool {
	ec, key, ok := s.edgeTable().mcpTarget(resourceID)
	if !ok {
		return s.forwardEdgeMCPRemote(w, r, resourceID)
	}
	limit := ec.mcpFrameLimit()
	tooLarge := fmt.Sprintf("request too large for an edge frame (%d bytes on this connection)", limit)
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(limit)+1))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return true
	}
	if len(body) > limit {
		http.Error(w, tooLarge, http.StatusRequestEntityTooLarge)
		return true
	}
	if !json.Valid(body) {
		http.Error(w, "body must be JSON", http.StatusBadRequest)
		return true
	}
	if !ec.acquireMCP() {
		w.Header().Set("Retry-After", "1")
		http.Error(w, fmt.Sprintf("too many MCP calls in flight to this endpoint (at most %d)", cap(ec.mcpSlots)), http.StatusTooManyRequests)
		return true
	}
	defer ec.releaseMCP()
	reqID := uuid.NewString()
	frame, err := json.Marshal(edgeMCPRequest{V: EdgeProtocolVersion, Type: "mcp_request", ID: reqID, Resource: key, Body: body})
	if err != nil || len(frame) > limit {
		http.Error(w, tooLarge, http.StatusRequestEntityTooLarge)
		return true
	}
	respCh := ec.base.Mux.RegisterResponse(reqID)
	if err := ec.base.Send(frame); err != nil {
		ec.base.Mux.Cancel(reqID)
		http.Error(w, "forward failed", http.StatusBadGateway)
		return true
	}
	if wait := strings.TrimSpace(r.Header.Get("X-Relay-Async")); wait == "1" || strings.EqualFold(wait, "true") {
		writeJSON(w, http.StatusAccepted, map[string]any{"status": "forwarded", "id": reqID})
		return true
	}
	resp, timedOut := ec.base.Mux.WaitResponse(respCh)
	if timedOut {
		ec.base.Mux.Cancel(reqID)
		http.Error(w, "relay response timeout", http.StatusGatewayTimeout)
		return true
	}
	if resp.Err != nil {
		http.Error(w, "connector disconnected before it answered", http.StatusBadGateway)
		return true
	}
	status, ok := forwardStatus(resp.Status)
	if !ok {
		log.Printf("relay: edge endpoint %s resource %s answered with invalid status %d", ec.ep.EndpointID, key, resp.Status)
		http.Error(w, "connector answered with an invalid status", http.StatusBadGateway)
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(resp.Body)
	return true
}
