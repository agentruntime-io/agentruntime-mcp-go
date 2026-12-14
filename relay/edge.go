package relay

// Edge, Phase 2 (monorepo docs/architecture/EDGE_PHASE2_SPEC.md sections 3, 4, 7 and 9): devices keep one outbound
// WebSocket to the relay, authenticated with their own endpoint key, and speak version 2 of the Edge frames
// (EDGE_RELIABILITY_SPEC.md section 2; edge_reliability.go has the outbox, report, recheck and health parts). This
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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay/edgecodec"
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

	// EdgeProtocolVersion is the frame version (monorepo docs/architecture/EDGE_RELIABILITY_SPEC.md section 2). The
	// relay takes only v 2: a v 1 hello gets error unsupported_version and a close (section 13).
	EdgeProtocolVersion = 2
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
	// EdgeCloseProtocolError: a frame of the other codec mid-session, a compact frame with a bad header, or a hello
	// that cannot be read (compact protocol spec 3.1, 4).
	EdgeCloseProtocolError = "protocol_error"
	// EdgeCloseReconfigured: an adapted endpoint's mapping was saved (reliability spec 14.4); the device reconnects
	// and the relay builds its hello from the new mapping. Control sends it on the close route ("Reconnect now").
	EdgeCloseReconfigured = "reconfigured"
)

// Endpoint protocols (EdgeIdentity.Protocol, reliability spec 14.2). An empty protocol is native.
const (
	// EdgeProtocolNative: the device runs an AgentRuntime library and speaks the frames itself.
	EdgeProtocolNative = "native"
	// EdgeProtocolAdapted: a third-party MQTT device (Shelly, Tasmota, generic). The relay's adapter (package
	// relay/edgeadapt) speaks for it from the mapping in EdgeIdentity.Adapter; it connects over MQTT only.
	EdgeProtocolAdapted = "adapted"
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
	// Protocol is native (or empty) or adapted (reliability spec 14.2). Adapter is the endpoint's rendered mapping
	// (edge_endpoints.adapter, at most 32 KB), present exactly when Protocol is adapted. An adapted endpoint
	// connects over MQTT only, with the endpoint id as the CONNECT username and topics under edge/ext/{id}/.
	Protocol string          `json:"protocol,omitempty"`
	Adapter  json.RawMessage `json:"adapter,omitempty"`
}

// Adapted reports whether the endpoint is a third-party device served by the relay's adapter.
func (id EdgeIdentity) Adapted() bool { return id.Protocol == EdgeProtocolAdapted }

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

// EdgeProfileRef is a hello's profile reference (compact protocol spec 2.5): number, version and the first 8 bytes
// of the wire hash as 16 hex characters.
type EdgeProfileRef struct {
	Number  int64  `json:"number"`
	Version int    `json:"version"`
	Hash    string `json:"hash"`
}

// EdgeCodeIncompatibleProfile: a command authorized against a meaning of it the device's current firmware does not
// have (signatures differ, compact protocol spec 2.6). Not sent; not executed.
const EdgeCodeIncompatibleProfile = "incompatible_profile"

// Session codecs (compact protocol spec 4): the hello's form picks one for the whole connection.
const (
	EdgeCodecJSON    = "json"
	EdgeCodecCompact = "compact"
)

// Heartbeat (compact protocol spec 5): the device pings when it has received nothing for H; the relay applies the
// hello's heartbeat_s within these limits (ServerConfig overrides them) and drops a connection silent for 2H + 30 s.
const (
	EdgeHeartbeatDefault = 120 * time.Second
	EdgeHeartbeatMin     = 30 * time.Second
	EdgeHeartbeatMax     = 240 * time.Second
	edgeHeartbeatSlack   = 30 * time.Second
)

// EdgeAnnouncement is what a device's hello carries.
type EdgeAnnouncement struct {
	FirmwareVersion string
	Capabilities    json.RawMessage // the capability document, as the device sent it (nil with a profile)
	// Profile is the hello's profile reference instead of a capability document (compact protocol spec 2.5); control
	// expands it. Codec and HeartbeatS are the session's codec and the heartbeat the relay applied.
	Profile    *EdgeProfileRef
	Codec      string
	HeartbeatS int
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
// The welcome frame also carries "limits": {"mcp_frame_bytes": N, …the record buckets}; N is the largest
// mcp_request or mcp_response frame on this connection. The relay works N out itself (EdgeMCPFrameBytes, what the client said in hello, whether an
// mcp_server resource is accepted); a limits field in an EdgeWelcome body is ignored.
//
// Phase 3: Desired maps a resource key to its desired state; after the welcome frame the relay sends one desired
// frame per accepted resource in it ({"v":2,"type":"desired","resource":<key>,"state":{...}}), separate frames so
// the welcome stays small for boards with a small receive buffer.
//
// Phase 4 (D9): Queued is how many queued commands the router will deliver now that the endpoint is online; it goes
// in the welcome frame's "queued", so a sleepy device knows how many commands to wait for before it sleeps.
//
// Reliability (EDGE_RELIABILITY_SPEC.md sections 2.2, 4.5 and 8.1), announce answers only: Epoch is the session's
// epoch, which the relay keeps on the connection, sends in welcome and in every command frame, and passes on every
// backend call about the session. Generation is the device generation the device must store. Recheck is the first
// recheck batch (at most 32 items, oldest first) and RecheckMore says more wait; the relay asks RecheckNext for the
// rest. JournalAck lists the seqs of journal-tracked commands whose final outcome control has committed. A pushed
// welcome keeps the connection's epoch and generation, and ignores Recheck, RecheckMore and JournalAck.
//
// Unavailable maps a resource key to the commands that cannot be used now, each with its reason (for example
// {"motor": {"dispense": "journal_required"}}, section 3.3). It goes in the welcome frame as it is, pushed welcomes
// included.
type EdgeWelcome struct {
	Resources   []EdgeResource               `json:"resources"`
	Queued      int                          `json:"queued,omitempty"`
	Pending     map[string][]string          `json:"pending,omitempty"`
	Desired     map[string]json.RawMessage   `json:"desired,omitempty"`
	Epoch       int64                        `json:"epoch,omitempty"`
	Generation  int64                        `json:"generation,omitempty"`
	Recheck     []EdgeRecheck                `json:"recheck,omitempty"`
	RecheckMore bool                         `json:"recheck_more,omitempty"`
	JournalAck  []int64                      `json:"journal_ack,omitempty"`
	Unavailable map[string]map[string]string `json:"unavailable,omitempty"`
	// Rekey (Phase 5 part D, announce answers only) is a new key the relay sends in a rekey frame right after the
	// welcome. Ignored in a pushed welcome.
	Rekey *EdgeRekey `json:"rekey,omitempty"`
	// Wire is the session's numbering (compact protocol spec 2.6, announce answers only): the profile's, or the
	// announced document's order. A compact session encodes with it; every session checks command signatures with
	// it. Without one (an older control) the relay numbers the hello's capability document itself.
	Wire *edgecodec.Table `json:"wire,omitempty"`
	// OTA (Phase 5 part C, announce answers only) is an offer the relay sends in an ota frame right after the
	// welcome: the "ota" frame without "v" (edge_ota.go). Not sent when Rekey is (the rekey closes the socket; the
	// platform offers again on the next connect). Ignored in a pushed welcome.
	OTA json.RawMessage `json:"ota,omitempty"`
}

// EdgeRecheck is one recheck item (section 4.5): a command whose outcome the platform does not know. Generation and
// Boot are the device's values when the command was dispatched; Tracking is "journal" or "volatile".
type EdgeRecheck struct {
	ID         string `json:"id"`
	Seq        int64  `json:"seq"`
	Generation int64  `json:"generation"`
	Boot       int64  `json:"boot"`
	Tracking   string `json:"tracking"`
}

// EdgeRecheckFrame is what the relay tells RecheckNext about the last recheck frame it sent on a session: the ids
// it carried, the ids the device answered with an outcome, and whether the frame's attempt completed (the device
// answered at least one of its items, or the session stayed up 60 s after it was sent).
type EdgeRecheckFrame struct {
	Items     []string `json:"items"`
	Answered  []string `json:"answered"`
	Completed bool     `json:"completed"`
}

// Command reports (section 10.1, the outcome route's report values) the relay itself sends with CommandReport.
const (
	EdgeReportReceived           = "received"
	EdgeReportExecuting          = "executing"
	EdgeReportDone               = "done"
	EdgeReportFailed             = "failed"
	EdgeReportRefused            = "refused"
	EdgeReportRecheckNotExecuted = "recheck_not_executed"
	EdgeReportRecheckForgotten   = "recheck_forgotten"
	EdgeReportRecheckInterrupted = "recheck_interrupted"
	EdgeReportRecheckExecuting   = "recheck_executing"
	// EdgeReportNoAnswer (+ UnknownReason) ends a sent command unknown. The relay sends it itself only for adapted
	// devices (EdgeSessionHandle.CommandUnknown) when nobody waits for the command; a waited command's unknown is
	// the router's to report, as for every other result.
	EdgeReportNoAnswer = "no_answer"
)

// EdgeCommandReport is one report about a command that the relay makes itself: a stage, a device refusal, a recheck
// outcome, or an ack nobody waits for (a late ack, or one sent on a later connection). Seq is the attempt's seq when
// the relay knows it (it sent the command on this connection, or the device's outcome frame named it), else 0:
// control then reads the report as one about the command's latest attempt. Recorded is the device's recorded flag,
// nil when the frame had none. Resolved is set for an outcome answered from a resolver verdict (section 4.6).
type EdgeCommandReport struct {
	ID            string          `json:"id"`
	Seq           int64           `json:"seq,omitempty"`
	Report        string          `json:"report"`
	Result        json.RawMessage `json:"result,omitempty"`
	Error         string          `json:"error,omitempty"`
	Code          string          `json:"error_code,omitempty"`
	UnknownReason string          `json:"unknown_reason,omitempty"`
	Recorded      *bool           `json:"recorded,omitempty"`
	Resolved      bool            `json:"resolved,omitempty"`
}

// EdgeReportAnswer is control's answer to a report. Retire is true when the report committed the final outcome of a
// journal-tracked command: the relay then sends the device journal_ack with Seq (the report's own seq when Seq is 0).
// RecheckAfter is control's recheck_after_s for a no_answer report (the router schedules SendEdgeRecheck).
type EdgeReportAnswer struct {
	Changed      bool          `json:"changed"`
	Retire       bool          `json:"retire"`
	Seq          int64         `json:"seq,omitempty"`
	Attempt      int           `json:"attempt,omitempty"`
	RecheckAfter time.Duration `json:"-"`
}

// ErrEdgeStaleSession is what a backend call returns (or wraps) for control's 409 stale_session: the session's epoch
// is no longer the endpoint's current one. An *EdgeRefusal with Code "stale_session" means the same. The relay closes
// such a connection with reason replaced (section 8.2).
var ErrEdgeStaleSession = errors.New("relay: the edge session is stale (a newer session of the endpoint exists)")

// EdgeLimits is the welcome frame's limits object; a client's hello may carry one too, saying the most it takes
// (only mcp_frame_bytes is read from a hello). The event and replay fields are the relay's per-connection buckets
// and the device's unacked record window (section 5.3).
type EdgeLimits struct {
	MCPFrameBytes int `json:"mcp_frame_bytes"`
	EventsPerS    int `json:"events_per_s,omitempty"`
	EventBurst    int `json:"event_burst,omitempty"`
	ReplayPerS    int `json:"replay_per_s,omitempty"`
	ReplayBurst   int `json:"replay_burst,omitempty"`
	EventWindow   int `json:"event_window,omitempty"`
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
	// Epoch is the session's epoch (every report; control answers a stale one with written: false). Storage is the
	// device's latest storage health block (seen reports; nil when the device sent none), section 5.7.
	Epoch   int64
	Storage json.RawMessage
}

// Outbox record kinds (EdgeEvent.Kind).
const (
	EdgeKindEvent   = "event"   // an event frame
	EdgeKindState   = "state"   // a history state frame (state with history: true)
	EdgeKindDropped = "dropped" // an events_dropped frame
)

// Sources of EdgeEvent.OccurredAt (section 5.4).
const (
	EdgeOccurredDeviceClock  = "device_clock"
	EdgeOccurredDeviceUptime = "device_uptime"
	EdgeOccurredReceived     = "received"
)

// EdgeEventsDropped is the body of a drop report: the dropped records' hseq ranges, how many, and why (overflow,
// expired or sleep).
type EdgeEventsDropped struct {
	Ranges [][2]int64 `json:"ranges"`
	Count  int64      `json:"count"`
	Reason string     `json:"reason"`
}

// EdgeEvent is an outbox record the relay checked (section 5.3): an event, a history state or a drop report. Its
// resource (and event) are accepted, it is within the rate limits, and its payload passes the schema. ID is the
// record id "<generation>.<boot>.<hseq>" as the device sent it; Generation, Boot and HSeq are its parts (generation
// 0: the generation this session's announce assigned). Payload is the event's payload ({} when none) or the
// history state. Dropped is set for a drop report.
type EdgeEvent struct {
	ID         string
	Generation int64
	Boot       int64
	HSeq       int64
	Kind       string
	ResourceID string
	Resource   string // the resource key
	Event      string // empty for a history state
	// Key is the device's business idempotency key, empty when it sent none. EventKey is the trigger event key:
	// "<endpoint_id>:<key>" with a key, else "<endpoint_id>:<record id>" (section 5.1).
	Key              string
	EventKey         string
	Payload          json.RawMessage
	OccurredAt       time.Time
	OccurredAtSource string
	ReceivedAt       time.Time
	Replayed         bool
	Dropped          *EdgeEventsDropped
}

// Receipt statuses (EdgeEventReceipt.Status).
const (
	EdgeEventStored    = "stored"
	EdgeEventDuplicate = "duplicate"
	EdgeEventRefused   = "refused"
)

// EdgeEventReceipt is control's answer for one record of an Events call. Stored and duplicate are acked to the
// device; refused (with Code) is acked as refused. A record with no receipt is not acked: the device sends it again.
type EdgeEventReceipt struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Code   string `json:"code,omitempty"`
}

// EdgeState is a plain state report the relay accepted: its resource is accepted, it is within one update per
// second and it passes the resource's state_schema. Generation, Boot and SSeq order it (section 6.1): Generation is
// the session's, Boot the hello's device.boot, SSeq the frame's. History states go to Events instead.
type EdgeState struct {
	ResourceID string
	Resource   string
	State      json.RawMessage
	ReceivedAt time.Time
	Epoch      int64
	Generation int64
	Boot       int64
	SSeq       int64
	// OccurredAt and OccurredAtSource are worked out as for events (section 5.4).
	OccurredAt       time.Time
	OccurredAtSource string
}

// EdgeBackend is what the router implements on top of control-service. Every call gets a context with a timeout.
// Calls about a session carry its epoch; ErrEdgeStaleSession (or an *EdgeRefusal with code stale_session) from any
// of them closes the connection with reason replaced.
type EdgeBackend interface {
	// Verify checks a device key. ErrEdgeInvalidKey for a bad key (401); any other error is 503.
	Verify(ctx context.Context, key string) (EdgeIdentity, error)
	// Announce applies the Phase 1 rules to the capability document of a hello and returns the welcome content,
	// with the new session's epoch. *EdgeRefusal refuses the document (the device gets an error frame and no
	// welcome).
	Announce(ctx context.Context, ep EdgeEndpoint, a EdgeAnnouncement) (EdgeWelcome, error)
	// Connectivity reports online, offline and last-seen changes.
	Connectivity(ctx context.Context, ep EdgeEndpoint, c EdgeConnectivity) error
	// Events stores up to 32 checked outbox records in one transaction and answers a receipt per record. An error
	// means nothing was stored: the relay answers each record unavailable and the device keeps it.
	Events(ctx context.Context, ep EdgeEndpoint, epoch int64, events []EdgeEvent) ([]EdgeEventReceipt, error)
	// State stores an accepted plain state report.
	State(ctx context.Context, ep EdgeEndpoint, st EdgeState) error
	// CommandReport records a report the relay makes itself (stages, refusals, recheck outcomes, acks nobody waits
	// for).
	CommandReport(ctx context.Context, ep EdgeEndpoint, epoch int64, r EdgeCommandReport) (EdgeReportAnswer, error)
	// RecheckNext reports the last recheck frame of the session and returns the next batch (at most 32 items) and
	// whether more wait. No items: reconciliation is done for now.
	RecheckNext(ctx context.Context, ep EdgeEndpoint, epoch int64, frame EdgeRecheckFrame) ([]EdgeRecheck, bool, error)
	// Health stores a storage health block (a health frame's storage).
	Health(ctx context.Context, ep EdgeEndpoint, epoch int64, storage json.RawMessage) error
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

// Command stages (EdgeCommandResult.Stage), from the device's stage frames (journal-tracked commands only).
const (
	EdgeStageReceived  = "received"
	EdgeStageExecuting = "executing"
)

// Unknown reasons the relay sets on an unknown result (EdgeCommandResult.UnknownReason, section 4.1).
const (
	EdgeUnknownNoAck          = "no_ack"
	EdgeUnknownConnectionLost = "connection_lost"
	EdgeUnknownRouterShutdown = "router_shutdown"
	// EdgeUnknownNotConfirmable: an adapted device's command whose mapping has confirm_by none (reliability spec
	// 14.3, 14.5). Final: nothing will ever confirm it.
	EdgeUnknownNotConfirmable = "not_confirmable"
)

// EdgeCodeRouterDraining is the Code of a not_connected answer while the router drains (section 7.1).
const EdgeCodeRouterDraining = "router_draining"

// EdgeCodeStaleSession is the Code of a not_connected answer to a command for another session's epoch, and the error
// code of a device refusal about one.
const EdgeCodeStaleSession = "stale_session"

// Delivery ordering of a command frame (EdgeCommand.Order).
const EdgeOrderLatest = "latest"

// edgeDeviceRefusals are the device error codes that refuse a command before it ran (section 2.3): the command was
// definitely not executed.
var edgeDeviceRefusals = map[string]bool{
	"stale_session": true, "expired": true, "stale_command": true, "superseded": true,
	"journal_full": true, "journal_busy": true, "storage_failed": true,
}

// EdgeCommand is one command to deliver. Name the resource by ID (res_…) or Key.
type EdgeCommand struct {
	// ID is the command's lifecycle id; a retry with the same id is answered by the device from its dedup memory.
	// Empty: the relay makes one.
	ID         string
	ResourceID string
	Resource   string // resource key, when ResourceID is empty
	Command    string
	Args       json.RawMessage // {} when empty
	// Timeout is the response timeout, how long to wait for the ack: 0 means 10 s, more than 60 s means 60 s.
	Timeout time.Duration
	// Seq is the attempt's seq and Epoch the session the command was authorized for (control's command record). A
	// command whose Epoch is not the connection's is not sent: not_connected with code stale_session. Journal and
	// Order ("latest" or empty) go in the frame. TTL is the admission deadline (the frame's ttl_ms): 0 means the
	// response timeout; a TTL under 500 ms is not sent (failed, code expired, not executed; reported expired).
	Seq     int64  `json:",omitempty"`
	Epoch   int64  `json:",omitempty"`
	Journal bool   `json:",omitempty"`
	Order   string `json:",omitempty"`
	TTL     time.Duration
	// Sig is the command's signature when it was authorized (control's command_sig, 16 hex characters; compact
	// protocol spec 2.6). When the session's signature for the command differs, the device's firmware changed what
	// the command means: it is not sent (failed, code incompatible_profile, not executed). Empty: not checked.
	Sig string `json:",omitempty"`
}

// EdgeCommandResult is the device's answer, or why there is none.
type EdgeCommandResult struct {
	ID     string
	Status string          // done | failed | unknown | not_connected
	Result json.RawMessage // with done (and failed, when the device sent one)
	// Error is the device's error text with failed, or the relay's reason with unknown and not_connected.
	Error string
	// Code is set when the refusal came from an error frame or from the relay's own checks: unknown_resource,
	// unknown_command, frame_too_large, expired, or the device's error code; with not_connected, router_draining or
	// stale_session.
	Code string
	// Stage is the last stage frame of the command (received or executing), kept when the wait ends without an ack.
	// UnknownReason says why a result is unknown: no_ack, connection_lost or router_shutdown.
	Stage         string `json:",omitempty"`
	UnknownReason string `json:",omitempty"`
	// Replayed: the device answered from its record without running the command again. Recorded is the ack's
	// recorded flag (journal-tracked commands; false: the outcome write failed), nil when the ack had none.
	Replayed bool  `json:",omitempty"`
	Recorded *bool `json:",omitempty"`
	// NotExecuted: the device refused the command before it ran (Code says why). The relay has already reported the
	// refusal to the backend (CommandReport, report refused).
	NotExecuted bool `json:",omitempty"`
}

// SendEdgeCommand delivers cmd to the endpoint's live connection and waits for the ack. It never queues: an
// endpoint with no ready connection, or whose session is not cmd.Epoch, gets not_connected at once. The resource and
// command must be in the connection's accepted capabilities; otherwise the answer is failed and nothing is sent. Run
// the authorize check before calling this. While the router drains it answers not_connected, code router_draining.
func (s *Server) SendEdgeCommand(ctx context.Context, endpointID string, cmd EdgeCommand) EdgeCommandResult {
	if strings.TrimSpace(cmd.ID) == "" {
		cmd.ID = "cmd_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	}
	if s.Draining() {
		log.Printf("relay: edge command %s to endpoint %s: not_connected (router draining)", cmd.ID, endpointID)
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandNotConnected, Code: EdgeCodeRouterDraining, Error: "the router is shutting down"}
	}
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgeCommand(ctx, endpointID, cmd) // another router task may hold it (edge_registry.go)
	}
	if !ec.isReady() {
		log.Printf("relay: edge command %s to endpoint %s: not_connected", cmd.ID, endpointID)
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandNotConnected, Error: "the endpoint is not connected"}
	}
	edgeFault(EdgeFaultDispatch, ec, cmd.ID) // boundary 2: the router received the dispatch (build tag edgefault)
	res := ec.sendCommand(ctx, cmd)
	log.Printf("relay: edge command %s to endpoint %s resource %s %s: %s %s", cmd.ID, endpointID, cmd.Resource+cmd.ResourceID, cmd.Command, res.Status, res.Code)
	return res
}

// EdgeConnected reports whether the endpoint has a connection that finished hello and welcome.
func (s *Server) EdgeConnected(endpointID string) bool {
	return s.EdgeEpoch(endpointID) > 0
}

// EdgeEpoch returns the epoch of the endpoint's ready connection (on this task or, with a shared registry, another),
// 0 when it has none. The router passes it to authorize and puts it in EdgeCommand.Epoch.
func (s *Server) EdgeEpoch(endpointID string) int64 {
	if s.Draining() {
		return 0
	}
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgeEpoch(endpointID)
	}
	if !ec.isReady() {
		return 0
	}
	return ec.sessionEpoch()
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

// closeAllEdge closes every edge connection of conns with reason, in parallel; with a reconnect hint (server
// shutdown) the close frame carries reconnect_after_ms drawn by hint for each connection.
func closeAllEdge(conns []*edgeConn, reason string, hint func() time.Duration) {
	var wg sync.WaitGroup
	for _, ec := range conns {
		wg.Add(1)
		go func(ec *edgeConn) {
			defer wg.Done()
			var after time.Duration
			if hint != nil {
				after = hint()
			}
			ec.closeWithHint(reason, after)
		}(ec)
	}
	wg.Wait()
}

// PushEdgeWelcome replaces the endpoint's accepted set and sends it a new welcome, for example after an admin
// approved pending commands (spec section 3.3). It reports whether a ready connection got it. The connection keeps
// its epoch and generation.
func (s *Server) PushEdgeWelcome(endpointID string, w EdgeWelcome) bool {
	if s.Draining() {
		return false
	}
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgePushWelcome(endpointID, w)
	}
	if !ec.isReady() {
		return false
	}
	return ec.applyWelcome(w, false) == nil
}

// SendEdgeRecheck sends a recheck frame with items (at most 32; more are cut) on the endpoint's ready connection, for
// a mid-session recheck (section 4.5: an unknown no_ack row, 30 s later, on the same session). The relay reports the
// frame to RecheckNext once its attempt completes, as for the welcome's batch. It reports whether the frame was sent:
// false when the endpoint has no ready connection (on this task or the one holding it), the router drains, or a
// recheck frame of the session is still waiting for answers. In the last case the running batches already cover
// every unknown command of the endpoint (RecheckNext answers them oldest first), so nothing is lost.
func (s *Server) SendEdgeRecheck(endpointID string, items []EdgeRecheck) bool {
	if s.Draining() || len(items) == 0 {
		return false
	}
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgeRecheck(endpointID, items)
	}
	if !ec.isReady() {
		return false
	}
	return ec.sendRecheck(items, false) == nil
}

// SendEdgeJournalAck sends a journal_ack frame with seqs (journal-tracked commands whose final outcome control has
// committed) to the endpoint's ready connection, on this task or the one holding it. The router calls it when its
// own report of a waited command answers retire; the relay sends one itself after its own reports. It reports
// whether the frame was sent. Not sent while draining (the welcome of the next session carries the list).
func (s *Server) SendEdgeJournalAck(endpointID string, seqs []int64) bool {
	if s.Draining() || len(seqs) == 0 {
		return false
	}
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgeJournalAck(endpointID, seqs)
	}
	if !ec.isReady() {
		return false
	}
	return ec.sendJournalAck(seqs) == nil
}

// SendEdgeDesired sends a desired frame for one resource (by id) to the endpoint's ready connection. It reports
// whether the frame was sent: false when the endpoint is not connected, the connection does not have the resource
// among its accepted ones, the frame would be over 64 KB, or the router drains.
func (s *Server) SendEdgeDesired(endpointID, resourceID string, state json.RawMessage) bool {
	if s.Draining() {
		return false
	}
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

	// replay is the server-wide replay bucket (ServerConfig.EdgeReplayPerSecond).
	replayMu sync.Mutex
	replay   edgeBucket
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
// old one's event budget, so reconnecting does not refill it. The replaced connection stops taking commands and
// pushes while the table lock is held (reliability spec section 8.3), before its close runs.
func (t *edgeTable) register(ec *edgeConn) *edgeConn {
	t.mu.Lock()
	defer t.mu.Unlock()
	old := t.conns[ec.ep.EndpointID]
	if old != nil {
		old.mu.Lock()
		old.ready = false
		old.mu.Unlock()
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
	switch id.Protocol {
	case "", EdgeProtocolNative:
		id.Protocol, id.Adapter = EdgeProtocolNative, nil
	case EdgeProtocolAdapted:
		if absentJSON(id.Adapter) {
			return EdgeIdentity{}, errors.New("verify answer: an adapted endpoint without its adapter mapping")
		}
	default:
		return EdgeIdentity{}, fmt.Errorf("verify answer: unknown protocol %q", truncate(id.Protocol, 32))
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
	if s.Draining() {
		// Section 7.1: no new sessions while the router drains; come back after the reconnect spread.
		w.Header().Set("Retry-After", strconv.Itoa(s.drainRetryAfterSeconds()))
		http.Error(w, "server_shutdown", http.StatusServiceUnavailable)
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
	if id.Adapted() {
		// Reliability spec 14.2: an adapted endpoint is a third-party MQTT device; the relay speaks for it. Its key
		// never opens a native session.
		log.Printf("relay: edge connect refused from %s: endpoint %s is adapted (MQTT only)", r.RemoteAddr, id.EndpointID)
		http.Error(w, "adapted_endpoint: this endpoint is a third-party MQTT device; connect over MQTT", http.StatusForbidden)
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
//	POST /relay/edge/endpoints/{id}/close    {"reason":"revoked"|"rotated"|"reconfigured"}  on revoke, rotate, adapter save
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
	if reason != EdgeCloseRevoked && reason != EdgeCloseRotated && reason != EdgeCloseReconfigured {
		http.Error(w, "reason must be revoked, rotated or reconfigured", http.StatusBadRequest)
		return
	}
	if reason == EdgeCloseReconfigured {
		// The mapping travels in the verify answer: every task must verify again so the reconnect gets the new one.
		s.forgetEdgeEverywhere(parts[0])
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
	if s.Draining() {
		// Section 7.1: no new MCP calls while the router drains (calls in flight finish in the window).
		w.Header().Set("Retry-After", strconv.Itoa(s.drainRetryAfterSeconds()))
		http.Error(w, "the router is shutting down", http.StatusServiceUnavailable)
		return true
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
