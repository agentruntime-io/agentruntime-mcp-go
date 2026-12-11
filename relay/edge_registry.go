package relay

// Edge Phase 3 step C (monorepo docs/architecture/EDGE_PHASE3_SPEC.md section 6, decisions D6 and D7): the router
// can run as more than one task. Each task keeps the device sockets it accepted in its own edgeTable; an
// EdgeRegistry records which task holds each endpoint's connection and carries calls to that task.
//
// The default registry is in-process (localEdgeRegistry): no other task exists, so every lookup misses and the relay
// behaves exactly as before. The Redis registry (package relay/edgeredis) keeps the owner of each endpoint under
// edge:conn:{endpoint_id} with a 30 s TTL and forwards calls over Redis pub/sub.
//
// What crosses tasks, with the same timeouts and outcomes as a local call:
//   - SendEdgeCommand (not_connected when no task holds the endpoint; unknown when the holder does not answer in time)
//   - the MCP forward for an mcp_server resource (resource id -> endpoint id is kept in the registry too)
//   - the close route (revoke, rotate), PushEdgeWelcome (the welcome route), SendEdgeDesired (the desired route),
//     EdgeConnected
//   - replace: a device that reconnects to another task closes its old socket on the first task (reason replaced)
//   - fencing (EDGE_RELIABILITY_SPEC.md section 8.4): a connection is claimed only after its welcome, with its
//     session epoch; the owner value is "{task} {conn} {epoch}" and a claim never goes below the endpoint's highest
//     epoch. Forwarded calls carry the epoch they are meant for, and the holder answers Held: false when its
//     connection's epoch differs.
//   - forgetting cached verify answers on revoke and rotate, on every task, so a revoked key cannot reconnect to
//     another task inside the cache window.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Forwarded operations.
const (
	EdgeOpCommand   = "command"   // Command; reply Command
	EdgeOpMCP       = "mcp"       // ResourceID, Body, Async; reply Status, ContentType, RetryAfter, Body
	EdgeOpClose     = "close"     // Reason; reply Done = a connection was closed
	EdgeOpWelcome   = "welcome"   // Welcome; reply Done = a ready connection got it
	EdgeOpReplace   = "replace"   // ConnID; the holder closes that connection with reason replaced
	EdgeOpConnected = "connected" // reply Done = a ready connection
	EdgeOpDesired   = "desired"   // ResourceID, Payload (the state), TenantID; reply Done = the frame was sent
	EdgeOpOTA       = "ota"       // Payload (the ota or ota_cancel frame), TenantID; reply Done = the frame was sent

	// The classic relay (classic_registry.go): self-hosted MCP instances and harness workers.
	EdgeOpInstanceMCP    = "instance_mcp"    // EndpointID = instance id, Raw, Async, Authorization; reply Status, ContentType, Body
	EdgeOpHarnessRun     = "harness_run"     // EndpointID = worker id, Raw (the job); reply Status, ContentType, Body
	EdgeOpHarnessPick    = "harness_pick"    // TenantID, Provider, Tier; reply Done = found, Body = the candidate
	EdgeOpClassicReplace = "classic_replace" // Kind, EndpointID, ConnID; the holder closes that session
	EdgeOpForget         = "forget"          // broadcast: drop cached verify answers of EndpointID
	EdgeOpRekey          = "rekey"           // Payload (an EdgeRekey); reply Done = a rekey frame was sent (Phase 5 part D)
	EdgeOpJournalAck     = "journal_ack"     // Payload (the seqs); reply Done = a journal_ack frame was sent
	EdgeOpRecheck        = "recheck"         // Payload (the items); reply Done = a recheck frame was sent
)

// ErrEdgeStaleClaim is what EdgeRegistry.Claim returns when the endpoint was already claimed with a higher epoch: a
// newer session holds it (on another task). The relay closes the claiming connection (replaced).
var ErrEdgeStaleClaim = errors.New("relay: a newer session of the endpoint holds the registry claim")

// ErrEdgeTaskGone is what EdgeRegistry.Forward returns when no task listens on the target's channel: the task that
// last held the connection has stopped and its owner key has not expired yet. Nothing was delivered.
var ErrEdgeTaskGone = errors.New("relay: the router task that held the connection is gone")

// ErrEdgeNotDelivered wraps a Forward error that means the request never left this task (the registry could not
// publish it): nothing was sent, so a command answers not_connected rather than unknown.
var ErrEdgeNotDelivered = errors.New("relay: the request was not delivered to the router task holding the connection")

// edgeDelivered reports whether a Forward error may have come after the holder got the request.
func edgeDelivered(err error) bool {
	return err != nil && !errors.Is(err, ErrEdgeTaskGone) && !errors.Is(err, ErrEdgeNotDelivered)
}

// EdgeForwardRequest is one call carried to the task that holds an endpoint's connection.
type EdgeForwardRequest struct {
	Op         string `json:"op"`
	EndpointID string `json:"endpoint_id,omitempty"`
	// Epoch is the session the call is meant for: the command's epoch, or the owner value's epoch for pushes. The
	// holder answers Held: false when its connection's epoch differs (0: the holder does not check; classic ops).
	Epoch int64 `json:"epoch,omitempty"`
	// TenantID, when set, must be the connection's tenant (the desired route checks it).
	TenantID string `json:"tenant_id,omitempty"`
	// ConnID names the connection a replace is about (the owner value's connection id).
	ConnID     string          `json:"conn_id,omitempty"`
	Command    *EdgeCommand    `json:"command,omitempty"`
	ResourceID string          `json:"resource_id,omitempty"`
	Body       json.RawMessage `json:"body,omitempty"`
	Async      bool            `json:"async,omitempty"`
	Reason     string          `json:"reason,omitempty"`
	Welcome    *EdgeWelcome    `json:"welcome,omitempty"`
	// Payload is free for operations added later (for example the desired-state route).
	Payload json.RawMessage `json:"payload,omitempty"`
	// Classic relay fields: Kind (mcp | harness) for classic_replace, the caller's Authorization for an MCP
	// instance forward (the connector gets it, as on one task), Provider and Tier for a harness pick.
	Kind string `json:"kind,omitempty"`
	// Raw is a classic route's request body as it came (it need not be JSON).
	Raw           []byte `json:"raw,omitempty"`
	Authorization string `json:"authorization,omitempty"`
	Provider      string `json:"provider,omitempty"`
	Tier          string `json:"tier,omitempty"`
}

// EdgeForwardReply is the holder's answer.
type EdgeForwardReply struct {
	// Held is false when the task does not hold a connection the request can use; the caller answers as for an
	// endpoint that is not connected.
	Held        bool               `json:"held"`
	Command     *EdgeCommandResult `json:"command,omitempty"`
	Status      int                `json:"status,omitempty"`
	ContentType string             `json:"content_type,omitempty"`
	RetryAfter  string             `json:"retry_after,omitempty"`
	Body        []byte             `json:"body,omitempty"`
	Done        bool               `json:"done,omitempty"`
	Error       string             `json:"error,omitempty"`
	// Epoch answers EdgeOpConnected: the holder's connection epoch.
	Epoch int64 `json:"epoch,omitempty"`
}

// EdgeForwardHandler runs a forwarded request on the task that holds the connection.
type EdgeForwardHandler func(ctx context.Context, req EdgeForwardRequest) EdgeForwardReply

// EdgeRegistry records which router task holds each endpoint's connection and carries calls to that task. Every
// method is safe for concurrent use. Errors from Claim, Release and SetMCPResources are logged and the connection
// keeps working on its own task (spec section 9: with Redis down, each task still serves the connections it holds).
type EdgeRegistry interface {
	// TaskID names this task.
	TaskID() string
	// Start begins delivering requests addressed to this task (and broadcasts) to handle. Called once.
	Start(handle EdgeForwardHandler) error
	// Claim makes this task's connID, with session epoch, the holder of endpointID and returns the previous holder
	// (the zero EdgeOwner for none). With epoch > 0 it refuses with ErrEdgeStaleClaim when the endpoint was claimed
	// with a higher epoch, and raises the endpoint's epoch mark otherwise. Epoch 0 (the classic relay) claims without
	// a mark.
	Claim(ctx context.Context, endpointID, connID string, epoch int64) (EdgeOwner, error)
	// Release drops the claim if connID on this task still holds it (whatever its epoch), with its mcp_server index.
	Release(ctx context.Context, endpointID, connID string) error
	// Owner returns the holder of endpointID; the zero EdgeOwner when no task holds it.
	Owner(ctx context.Context, endpointID string) (EdgeOwner, error)
	// SetMCPResources records the endpoint's mcp_server resource ids, while connID holds the endpoint.
	SetMCPResources(ctx context.Context, endpointID, connID string, resourceIDs []string) error
	// MCPEndpoint returns the endpoint serving an mcp_server resource id, "" when none is recorded.
	MCPEndpoint(ctx context.Context, resourceID string) (string, error)
	// Forward sends req to taskID and waits for the reply until ctx ends. ErrEdgeTaskGone: nobody listens;
	// ErrEdgeNotDelivered (wrapped): the request was not sent. Any other error: it was sent, no reply came.
	Forward(ctx context.Context, taskID string, req EdgeForwardRequest) (EdgeForwardReply, error)
	// Broadcast sends req to every task, this one included, without waiting for replies.
	Broadcast(ctx context.Context, req EdgeForwardRequest) error
	// Tasks lists the live tasks (this one included): those whose heartbeat is younger than the owner-key TTL.
	Tasks(ctx context.Context) ([]string, error)
	// Close stops delivering requests. Claims are left to expire (or were released by their connections).
	Close() error
}

// EdgeOwner is the holder of an endpoint's connection, with the connection's session epoch (0 for the classic
// relay's sessions).
type EdgeOwner struct {
	TaskID string
	ConnID string
	Epoch  int64
}

// Empty reports whether no task holds the endpoint.
func (o EdgeOwner) Empty() bool { return o.TaskID == "" }

// String is the owner key's value: "{task_id} {conn_id} {epoch}", or "{task_id} {conn_id}" with epoch 0.
func (o EdgeOwner) String() string {
	if o.Empty() {
		return ""
	}
	if o.Epoch > 0 {
		return o.TaskID + " " + o.ConnID + " " + strconv.FormatInt(o.Epoch, 10)
	}
	return o.TaskID + " " + o.ConnID
}

// ParseEdgeOwner reads an owner key's value.
func ParseEdgeOwner(v string) EdgeOwner {
	v = strings.TrimSpace(v)
	if v == "" {
		return EdgeOwner{}
	}
	task, rest, _ := strings.Cut(v, " ")
	conn, epoch, _ := strings.Cut(rest, " ")
	o := EdgeOwner{TaskID: task, ConnID: conn}
	o.Epoch, _ = strconv.ParseInt(epoch, 10, 64)
	return o
}

// localEdgeRegistry is the in-process registry: this task is the only one, every lookup misses.
type localEdgeRegistry struct{}

// NewLocalEdgeRegistry returns the in-process registry, the default: one task, today's behaviour.
func NewLocalEdgeRegistry() EdgeRegistry { return localEdgeRegistry{} }

func (localEdgeRegistry) TaskID() string                 { return "local" }
func (localEdgeRegistry) Start(EdgeForwardHandler) error { return nil }
func (localEdgeRegistry) Claim(context.Context, string, string, int64) (EdgeOwner, error) {
	return EdgeOwner{}, nil
}
func (localEdgeRegistry) Release(context.Context, string, string) error { return nil }
func (localEdgeRegistry) Owner(context.Context, string) (EdgeOwner, error) {
	return EdgeOwner{}, nil
}
func (localEdgeRegistry) SetMCPResources(context.Context, string, string, []string) error {
	return nil
}
func (localEdgeRegistry) MCPEndpoint(context.Context, string) (string, error) { return "", nil }
func (localEdgeRegistry) Forward(context.Context, string, EdgeForwardRequest) (EdgeForwardReply, error) {
	return EdgeForwardReply{}, ErrEdgeTaskGone
}
func (localEdgeRegistry) Broadcast(context.Context, EdgeForwardRequest) error { return nil }
func (localEdgeRegistry) Close() error                                        { return nil }
func (localEdgeRegistry) Tasks(context.Context) ([]string, error)             { return nil, nil }

const (
	// edgeRegistryTimeout bounds one registry lookup or write.
	edgeRegistryTimeout = 2 * time.Second
	// edgeForwardGrace is added to a forwarded call's own timeout for the hop to the holder and back.
	edgeForwardGrace = 3 * time.Second
	// edgeForwardShortTimeout bounds close, welcome, replace and connected calls (close waits up to 1 s itself).
	edgeForwardShortTimeout = 5 * time.Second
	// edgeRemoteMCPMaxBody is what the forwarding task reads of an MCP body; the holder applies the connection's
	// real frame limit and answers 413 above it.
	edgeRemoteMCPMaxBody = EdgeMaxMCPFrameBytes
)

var edgeRegistries sync.Map // *edgeTable -> EdgeRegistry

// SetEdgeRegistry makes reg this server's connection registry and starts serving requests forwarded to this task.
// Call it once, before the relay serves device connections (the router does it from an OnRelayServer hook).
// Without it the in-process registry is used.
func (s *Server) SetEdgeRegistry(reg EdgeRegistry) error {
	if reg == nil {
		return nil
	}
	if err := reg.Start(s.handleEdgeForward); err != nil {
		return err
	}
	edgeRegistries.Store(s.edgeTable(), reg)
	log.Printf("relay: edge connection registry on (task %s)", reg.TaskID())
	return nil
}

// edgeRegistry returns the registry, and whether it is a shared one (more than one task may exist).
func (s *Server) edgeRegistry() (EdgeRegistry, bool) {
	if v, ok := edgeRegistries.Load(s.edgeTable()); ok {
		reg := v.(EdgeRegistry)
		_, local := reg.(localEdgeRegistry)
		return reg, !local
	}
	return localEdgeRegistry{}, false
}

func edgeRegistryCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), edgeRegistryTimeout)
}

// ---------------------------------------------------------------------------------------------------------------
// Connection lifecycle hooks (called from runEdgeSession and applyWelcome).

// edgeClaim records ec, with its session epoch, as the endpoint's connection (after the welcome, section 8.4) and
// closes a connection the endpoint had on another task. It reports false when a newer session of the endpoint holds
// the claim: ec is then closed (replaced). A registry that cannot answer leaves ec serving on this task.
func (s *Server) edgeClaim(ec *edgeConn, epoch int64) bool {
	reg, shared := s.edgeRegistry()
	if !shared {
		return true
	}
	ctx, cancel := edgeRegistryCtx()
	defer cancel()
	prev, err := reg.Claim(ctx, ec.ep.EndpointID, ec.base.ID, epoch)
	if errors.Is(err, ErrEdgeStaleClaim) {
		log.Printf("relay: edge endpoint %s: session %d is older than the one holding the registry claim; closing it (replaced)", ec.ep.EndpointID, epoch)
		go ec.closeWithReason(EdgeCloseReplaced)
		return false
	}
	if err != nil {
		log.Printf("relay: edge endpoint %s: registry claim failed; serving it on this task only: %v", ec.ep.EndpointID, err)
		return true
	}
	if prev.Empty() || prev.TaskID == reg.TaskID() {
		return true // nobody, this connection's earlier claim, or a connection the local table already replaced
	}
	log.Printf("relay: edge endpoint %s reconnected here; closing its session on task %s (replaced)", ec.ep.EndpointID, prev.TaskID)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), edgeForwardShortTimeout)
		defer cancel()
		if _, err := reg.Forward(ctx, prev.TaskID, EdgeForwardRequest{Op: EdgeOpReplace, EndpointID: ec.ep.EndpointID, ConnID: prev.ConnID}); err != nil && !errors.Is(err, ErrEdgeTaskGone) {
			log.Printf("relay: edge endpoint %s: replace on task %s: %v", ec.ep.EndpointID, prev.TaskID, err)
		}
	}()
	return true
}

// edgeRelease drops ec's claim (only while ec still holds it).
func (s *Server) edgeRelease(ec *edgeConn) {
	reg, shared := s.edgeRegistry()
	if !shared {
		return
	}
	ctx, cancel := edgeRegistryCtx()
	defer cancel()
	if err := reg.Release(ctx, ec.ep.EndpointID, ec.base.ID); err != nil {
		log.Printf("relay: edge endpoint %s: registry release failed (the key expires by itself): %v", ec.ep.EndpointID, err)
	}
}

// edgePublishMCP records the mcp_server resources of a welcome, so other tasks can route MCP calls here.
func (s *Server) edgePublishMCP(ec *edgeConn, resources []EdgeResource) {
	reg, shared := s.edgeRegistry()
	if !shared {
		return
	}
	var ids []string
	for _, r := range resources {
		if r.ResourceType == EdgeResourceMCPServer && r.ID != "" {
			ids = append(ids, r.ID)
		}
	}
	ctx, cancel := edgeRegistryCtx()
	defer cancel()
	if err := reg.SetMCPResources(ctx, ec.ep.EndpointID, ec.base.ID, ids); err != nil {
		log.Printf("relay: edge endpoint %s: registry mcp index failed: %v", ec.ep.EndpointID, err)
	}
}

// ---------------------------------------------------------------------------------------------------------------
// Calling the holder.

// edgeRemote sends req to the task holding endpointID. ok is false when no other task holds it, the holder is
// gone, or the registry cannot answer; err says why for the log.
func (s *Server) edgeRemote(ctx context.Context, endpointID string, req EdgeForwardRequest) (reply EdgeForwardReply, ok bool, err error) {
	reg, shared := s.edgeRegistry()
	if !shared {
		return reply, false, nil
	}
	lctx, cancel := edgeRegistryCtx()
	owner, err := reg.Owner(lctx, endpointID)
	cancel()
	if err != nil {
		return reply, false, err
	}
	if owner.Empty() || owner.TaskID == reg.TaskID() {
		return reply, false, nil // nobody, or a stale claim of this task: not connected here
	}
	req.EndpointID = endpointID
	if req.Epoch == 0 {
		req.Epoch = owner.Epoch
	}
	reply, err = reg.Forward(ctx, owner.TaskID, req)
	if err != nil {
		return reply, false, err
	}
	return reply, reply.Held, nil
}

// remoteEdgeCommand is SendEdgeCommand for an endpoint this task does not hold.
func (s *Server) remoteEdgeCommand(ctx context.Context, endpointID string, cmd EdgeCommand) EdgeCommandResult {
	notConnected := EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandNotConnected, Error: "the endpoint is not connected"}
	fctx, cancel := context.WithTimeout(ctx, clampEdgeTimeout(cmd.Timeout)+edgeForwardGrace)
	defer cancel()
	reply, ok, err := s.edgeRemote(fctx, endpointID, EdgeForwardRequest{Op: EdgeOpCommand, Command: &cmd, Epoch: cmd.Epoch})
	switch {
	case ok && reply.Command != nil:
		res := *reply.Command
		log.Printf("relay: edge command %s to endpoint %s (via another task) resource %s %s: %s %s", cmd.ID, endpointID, cmd.Resource+cmd.ResourceID, cmd.Command, res.Status, res.Code)
		return res
	case edgeDelivered(err):
		// The request reached the holder (publish succeeded) but no answer came back: it may have run.
		log.Printf("relay: edge command %s to endpoint %s: no answer from the task holding the connection: %v", cmd.ID, endpointID, err)
		return EdgeCommandResult{ID: cmd.ID, Status: EdgeCommandUnknown, UnknownReason: EdgeUnknownConnectionLost, Error: "no answer from the router task holding the connection: " + err.Error()}
	case err != nil:
		log.Printf("relay: edge command %s to endpoint %s: not_connected (%v)", cmd.ID, endpointID, err)
	default:
		log.Printf("relay: edge command %s to endpoint %s: not_connected", cmd.ID, endpointID)
	}
	return notConnected
}

func (s *Server) remoteEdgeEpoch(endpointID string) int64 {
	ctx, cancel := context.WithTimeout(context.Background(), edgeForwardShortTimeout)
	defer cancel()
	reply, ok, _ := s.edgeRemote(ctx, endpointID, EdgeForwardRequest{Op: EdgeOpConnected})
	if !ok || !reply.Done {
		return 0
	}
	return reply.Epoch
}

func (s *Server) remoteEdgeJournalAck(endpointID string, seqs []int64) bool {
	ctx, cancel := context.WithTimeout(context.Background(), edgeForwardShortTimeout)
	defer cancel()
	payload, _ := json.Marshal(seqs)
	reply, ok, err := s.edgeRemote(ctx, endpointID, EdgeForwardRequest{Op: EdgeOpJournalAck, Payload: payload})
	if err != nil {
		log.Printf("relay: edge endpoint %s: journal_ack on the holding task: %v", endpointID, err)
	}
	return ok && reply.Done
}

func (s *Server) remoteEdgeRecheck(endpointID string, items []EdgeRecheck) bool {
	ctx, cancel := context.WithTimeout(context.Background(), edgeForwardShortTimeout)
	defer cancel()
	payload, _ := json.Marshal(items)
	reply, ok, err := s.edgeRemote(ctx, endpointID, EdgeForwardRequest{Op: EdgeOpRecheck, Payload: payload})
	if err != nil {
		log.Printf("relay: edge endpoint %s: recheck on the holding task: %v", endpointID, err)
	}
	return ok && reply.Done
}

func (s *Server) remoteEdgeClose(endpointID, reason string) bool {
	reg, shared := s.edgeRegistry()
	if !shared {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), edgeForwardShortTimeout)
	defer cancel()
	// Every task forgets the endpoint's cached verify answers, so the old key cannot reconnect anywhere.
	if err := reg.Broadcast(ctx, EdgeForwardRequest{Op: EdgeOpForget, EndpointID: endpointID}); err != nil {
		log.Printf("relay: edge endpoint %s: broadcasting the verify-cache drop failed: %v", endpointID, err)
	}
	reply, ok, err := s.edgeRemote(ctx, endpointID, EdgeForwardRequest{Op: EdgeOpClose, Reason: reason})
	if err != nil {
		log.Printf("relay: edge endpoint %s: close on the holding task: %v", endpointID, err)
	}
	if ok && reply.Done {
		log.Printf("relay: edge endpoint %s closed by the platform on another task (%s)", endpointID, reason)
	}
	return ok && reply.Done
}

func (s *Server) remoteEdgePushWelcome(endpointID string, w EdgeWelcome) bool {
	ctx, cancel := context.WithTimeout(context.Background(), edgeForwardShortTimeout)
	defer cancel()
	reply, ok, err := s.edgeRemote(ctx, endpointID, EdgeForwardRequest{Op: EdgeOpWelcome, Welcome: &w})
	if err != nil {
		log.Printf("relay: edge endpoint %s: welcome push on the holding task: %v", endpointID, err)
	}
	return ok && reply.Done
}

func (s *Server) remoteEdgeDesired(endpointID, tenantID, resourceID string, state json.RawMessage) bool {
	ctx, cancel := context.WithTimeout(context.Background(), edgeForwardShortTimeout)
	defer cancel()
	reply, ok, err := s.edgeRemote(ctx, endpointID, EdgeForwardRequest{Op: EdgeOpDesired, TenantID: tenantID, ResourceID: resourceID, Payload: state})
	if err != nil {
		log.Printf("relay: edge endpoint %s resource %s: desired state on the holding task: %v", endpointID, resourceID, err)
	}
	return ok && reply.Done
}

type edgeForwardedKey struct{}

// forwardEdgeMCPRemote serves the MCP forward for an mcp_server resource whose endpoint another task holds. It
// reports false when no task holds such a resource (the caller answers 503 as before).
func (s *Server) forwardEdgeMCPRemote(w http.ResponseWriter, r *http.Request, resourceID string) bool {
	if r.Context().Value(edgeForwardedKey{}) != nil {
		return false // already forwarded once: never forward again
	}
	reg, shared := s.edgeRegistry()
	if !shared {
		return false
	}
	lctx, cancel := edgeRegistryCtx()
	endpointID, err := reg.MCPEndpoint(lctx, resourceID)
	cancel()
	if err != nil {
		log.Printf("relay: edge mcp resource %s: registry lookup failed: %v", resourceID, err)
		return false
	}
	if endpointID == "" {
		return false
	}
	body, err := readLimited(r, edgeRemoteMCPMaxBody)
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return true
	}
	if int64(len(body)) > edgeRemoteMCPMaxBody {
		http.Error(w, "request too large for an edge frame", http.StatusRequestEntityTooLarge)
		return true
	}
	if !json.Valid(body) {
		http.Error(w, "body must be JSON", http.StatusBadRequest)
		return true
	}
	async := false
	if v := strings.TrimSpace(r.Header.Get("X-Relay-Async")); v == "1" || strings.EqualFold(v, "true") {
		async = true
	}
	ctx, cancel := context.WithTimeout(r.Context(), edgeMCPForwardTimeout()+edgeForwardGrace)
	defer cancel()
	reply, ok, err := s.edgeRemote(ctx, endpointID, EdgeForwardRequest{Op: EdgeOpMCP, ResourceID: resourceID, Body: body, Async: async})
	switch {
	case ok:
		if reply.RetryAfter != "" {
			w.Header().Set("Retry-After", reply.RetryAfter)
		}
		if reply.ContentType != "" {
			w.Header().Set("Content-Type", reply.ContentType)
		}
		status := reply.Status
		if status == 0 {
			status = http.StatusBadGateway
		}
		w.WriteHeader(status)
		_, _ = w.Write(reply.Body)
	case edgeDelivered(err):
		http.Error(w, "relay response timeout", http.StatusGatewayTimeout)
	default:
		if err != nil {
			log.Printf("relay: edge mcp resource %s: forward to the holding task: %v", resourceID, err)
		}
		return false
	}
	return true
}

func readLimited(r *http.Request, max int64) ([]byte, error) {
	return io.ReadAll(io.LimitReader(r.Body, max+1))
}

// edgeMCPForwardTimeout is how long the holder waits for an mcp_response (the connection multiplexer's default).
func edgeMCPForwardTimeout() time.Duration { return 120 * time.Second }

// ---------------------------------------------------------------------------------------------------------------
// Serving forwarded requests on the holding task.

func (s *Server) handleEdgeForward(ctx context.Context, req EdgeForwardRequest) EdgeForwardReply {
	if reply, ok := s.handleClassicForward(ctx, req); ok {
		return reply
	}
	t := s.edgeTable()
	if req.Op == EdgeOpForget {
		t.forgetEndpoint(req.EndpointID)
		return EdgeForwardReply{Held: true, Done: true}
	}
	ec := t.get(req.EndpointID)
	if ec == nil {
		return EdgeForwardReply{}
	}
	switch req.Op {
	case EdgeOpClose, EdgeOpReplace, EdgeOpMCP:
	default:
		// Dispatch and pushes: not while draining (the caller answers not connected), and only to the session they
		// are meant for (section 8.4).
		if s.Draining() || req.Epoch != ec.sessionEpoch() {
			return EdgeForwardReply{}
		}
	}
	switch req.Op {
	case EdgeOpCommand:
		if req.Command == nil || !ec.isReady() {
			return EdgeForwardReply{}
		}
		edgeFault(EdgeFaultDispatch, ec, req.Command.ID)
		res := ec.sendCommand(ctx, *req.Command)
		return EdgeForwardReply{Held: true, Command: &res}
	case EdgeOpConnected:
		return EdgeForwardReply{Held: true, Done: ec.isReady(), Epoch: ec.sessionEpoch()}
	case EdgeOpJournalAck:
		var seqs []int64
		if json.Unmarshal(req.Payload, &seqs) != nil || len(seqs) == 0 {
			return EdgeForwardReply{Held: true}
		}
		return EdgeForwardReply{Held: true, Done: ec.sendJournalAck(seqs) == nil}
	case EdgeOpRecheck:
		var items []EdgeRecheck
		if json.Unmarshal(req.Payload, &items) != nil || !ec.isReady() {
			return EdgeForwardReply{Held: true}
		}
		return EdgeForwardReply{Held: true, Done: ec.sendRecheck(items, false) == nil}
	case EdgeOpClose:
		t.forgetEndpoint(req.EndpointID)
		log.Printf("relay: edge endpoint %s closed by the platform via another task (%s)", req.EndpointID, req.Reason)
		ec.closeWithReason(req.Reason)
		return EdgeForwardReply{Held: true, Done: true}
	case EdgeOpReplace:
		if req.ConnID != "" && req.ConnID != ec.base.ID {
			return EdgeForwardReply{Held: true} // that connection is already gone here
		}
		log.Printf("relay: edge endpoint %s reconnected on another task; closing the session here (replaced)", req.EndpointID)
		// Out of the table at once, as a local replace does: calls on this task now go to the new holder, and the
		// ending session neither releases the new holder's key nor reports the endpoint offline.
		t.unregister(ec)
		ec.mu.Lock()
		ec.ready = false // no command or push reaches the replaced session from now on
		ec.mu.Unlock()
		go ec.closeWithReason(EdgeCloseReplaced)
		return EdgeForwardReply{Held: true, Done: true}
	case EdgeOpWelcome:
		if req.Welcome == nil || !ec.isReady() {
			return EdgeForwardReply{}
		}
		return EdgeForwardReply{Held: true, Done: ec.applyWelcome(*req.Welcome, false) == nil}
	case EdgeOpDesired:
		if !ec.isReady() {
			return EdgeForwardReply{}
		}
		if req.TenantID != "" && req.TenantID != ec.ep.TenantID {
			return EdgeForwardReply{Held: true} // not this tenant's endpoint: not sent, as on one task
		}
		return EdgeForwardReply{Held: true, Done: s.SendEdgeDesired(req.EndpointID, req.ResourceID, req.Payload)}
	case EdgeOpRekey:
		var rk EdgeRekey
		if json.Unmarshal(req.Payload, &rk) != nil {
			return EdgeForwardReply{Held: true}
		}
		return EdgeForwardReply{Held: true, Done: ec.sendRekey(strings.TrimSpace(rk.Key)) == nil}
	case EdgeOpOTA:
		if !ec.isReady() {
			return EdgeForwardReply{}
		}
		if req.TenantID != "" && req.TenantID != ec.ep.TenantID {
			return EdgeForwardReply{Held: true}
		}
		return EdgeForwardReply{Held: true, Done: ec.sendOTA(req.Payload) == nil}
	case EdgeOpMCP:
		hreq, err := http.NewRequestWithContext(context.WithValue(ctx, edgeForwardedKey{}, true), http.MethodPost, MCPInstancePrefix+req.ResourceID, bytes.NewReader(req.Body))
		if err != nil {
			return EdgeForwardReply{Error: err.Error()}
		}
		if req.Async {
			hreq.Header.Set("X-Relay-Async", "1")
		}
		rec := &edgeRecorder{header: http.Header{}}
		if !s.forwardEdgeMCP(rec, hreq, req.ResourceID) {
			return EdgeForwardReply{}
		}
		return EdgeForwardReply{Held: true, Status: rec.statusCode(), ContentType: rec.header.Get("Content-Type"), RetryAfter: rec.header.Get("Retry-After"), Body: rec.body.Bytes()}
	default:
		return EdgeForwardReply{Error: "unknown op " + strconv.Quote(truncate(req.Op, 32))}
	}
}

// edgeRecorder captures what forwardEdgeMCP writes, to send it back to the forwarding task.
type edgeRecorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *edgeRecorder) Header() http.Header { return r.header }
func (r *edgeRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
}
func (r *edgeRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.body.Write(b)
}
func (r *edgeRecorder) statusCode() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}
