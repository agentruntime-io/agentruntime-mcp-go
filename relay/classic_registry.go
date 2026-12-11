package relay

// The classic relay across router tasks: self-hosted MCP instances on /v1/connect and harness workers on
// /v1/harness/connect, through the same EdgeRegistry as Edge devices (edge_registry.go). With the in-process
// registry (the default) nothing here does anything and every route behaves as on one task.
//
// With a shared registry each task claims the sessions it accepts, under owner ids "mcp:{instance_id}" and
// "harness:{worker_id}" (Redis: edge:conn:mcp:{instance_id}, edge:conn:harness:{worker_id}; same value, TTL, refresh
// and release rules as Edge endpoints). A route call that reaches a task without the session is carried to the
// holder, which runs the same code it runs for a local call:
//
//   - POST /relay/mcp/instances/{id}: the forward (and X-Relay-Async), with the caller's Authorization as the
//     connector would get it on one task. Nobody holds the instance: 503 "connector not connected", as before.
//   - POST /relay/harness/workers/{id}/...: the run dispatch. Nobody holds the worker: 503, as before.
//   - GET /relay/harness/pick: every live task offers its least-loaded matching worker; the least loaded of all wins.
//   - A session that reconnects on another task closes its old one here (as a reconnect on one task does).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Classic session kinds, the owner-id prefixes.
const (
	ClassicKindMCP     = "mcp"
	ClassicKindHarness = "harness"
)

const (
	// classicShortTimeout bounds a harness dispatch, a pick answer and a replace on another task.
	classicShortTimeout = 5 * time.Second
	// classicMaxBody is what the forwarding task reads of a body it carries to another task.
	classicMaxBody = 64 << 20
)

func classicOwnerID(kind, id string) string { return kind + ":" + id }

// classicClaim records c as the session for id and closes a session of the same id on another task.
func (s *Server) classicClaim(kind, id string, c *Conn) {
	reg, shared := s.edgeRegistry()
	if !shared || c == nil {
		return
	}
	ctx, cancel := edgeRegistryCtx()
	defer cancel()
	prev, err := reg.Claim(ctx, classicOwnerID(kind, id), c.ID, 0)
	if err != nil {
		log.Printf("relay: %s %s: registry claim failed; serving it on this task only: %v", kind, id, err)
		return
	}
	if prev.Empty() || prev.TaskID == reg.TaskID() {
		return // nobody, or a session of this task: the hub already replaced it
	}
	log.Printf("relay: %s %s reconnected here; closing its session on task %s", kind, id, prev.TaskID)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), classicShortTimeout)
		defer cancel()
		if _, err := reg.Forward(ctx, prev.TaskID, EdgeForwardRequest{Op: EdgeOpClassicReplace, Kind: kind, EndpointID: id, ConnID: prev.ConnID}); edgeDelivered(err) {
			log.Printf("relay: %s %s: replace on task %s: %v", kind, id, prev.TaskID, err)
		}
	}()
}

// classicRelease drops c's claim, only while c still holds it.
func (s *Server) classicRelease(kind, id string, c *Conn) {
	reg, shared := s.edgeRegistry()
	if !shared || c == nil {
		return
	}
	ctx, cancel := edgeRegistryCtx()
	defer cancel()
	if err := reg.Release(ctx, classicOwnerID(kind, id), c.ID); err != nil {
		log.Printf("relay: %s %s: registry release failed (the key expires by itself): %v", kind, id, err)
	}
}

// classicRemote sends req to the task holding the classic session. ok is false when no other task holds it or the
// request was not delivered; err says why for the log (a delivered request without a reply has err and !ok).
func (s *Server) classicRemote(ctx context.Context, kind, id string, req EdgeForwardRequest) (reply EdgeForwardReply, ok bool, err error) {
	reg, shared := s.edgeRegistry()
	if !shared {
		return reply, false, nil
	}
	lctx, cancel := edgeRegistryCtx()
	owner, err := reg.Owner(lctx, classicOwnerID(kind, id))
	cancel()
	if err != nil {
		return reply, false, err
	}
	if owner.Empty() || owner.TaskID == reg.TaskID() {
		return reply, false, nil
	}
	req.EndpointID = id
	reply, err = reg.Forward(ctx, owner.TaskID, req)
	if err != nil {
		return reply, false, err
	}
	return reply, reply.Held, nil
}

// writeForwardReply writes a holder's HTTP answer.
func writeForwardReply(w http.ResponseWriter, reply EdgeForwardReply) {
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
}

// forwardInstanceMCPRemote serves the MCP forward for a self-hosted instance another task holds. It reports false
// when no task holds it (the caller goes on as before: an Edge resource, else 503).
func (s *Server) forwardInstanceMCPRemote(w http.ResponseWriter, r *http.Request, instanceID string) bool {
	if _, shared := s.edgeRegistry(); !shared || r.Context().Value(edgeForwardedKey{}) != nil {
		return false
	}
	reg, _ := s.edgeRegistry()
	lctx, cancel := edgeRegistryCtx()
	owner, err := reg.Owner(lctx, classicOwnerID(ClassicKindMCP, instanceID))
	cancel()
	if err != nil || owner.Empty() || owner.TaskID == reg.TaskID() {
		if err != nil {
			log.Printf("relay: MCP instance %s: registry lookup failed: %v", instanceID, err)
		}
		return false
	}
	body, err := readLimited(r, classicMaxBody)
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return true
	}
	if int64(len(body)) > classicMaxBody {
		http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		return true
	}
	async := false
	if v := strings.TrimSpace(r.Header.Get("X-Relay-Async")); v == "1" || strings.EqualFold(v, "true") {
		async = true
	}
	ctx, cancel := context.WithTimeout(r.Context(), edgeMCPForwardTimeout()+edgeForwardGrace)
	defer cancel()
	reply, ok, err := s.classicRemote(ctx, ClassicKindMCP, instanceID, EdgeForwardRequest{Op: EdgeOpInstanceMCP, Raw: body, Async: async, Authorization: s.downstreamAuthorization(r)})
	switch {
	case ok:
		writeForwardReply(w, reply)
	case edgeDelivered(err):
		http.Error(w, "relay response timeout", http.StatusGatewayTimeout)
	default:
		// The registry named another holder; it no longer has the instance, or the request did not get out.
		if err != nil {
			log.Printf("relay: MCP instance %s: forward to the holding task: %v", instanceID, err)
		}
		http.Error(w, "connector not connected", http.StatusServiceUnavailable)
	}
	return true
}

// dispatchHarnessRunRemote serves a run dispatch for a worker another task holds; false when no task holds it.
func (s *Server) dispatchHarnessRunRemote(w http.ResponseWriter, r *http.Request, workerID string) bool {
	if _, shared := s.edgeRegistry(); !shared || r.Context().Value(edgeForwardedKey{}) != nil {
		return false
	}
	reg, _ := s.edgeRegistry()
	lctx, lcancel := edgeRegistryCtx()
	owner, err := reg.Owner(lctx, classicOwnerID(ClassicKindHarness, workerID))
	lcancel()
	if err != nil || owner.Empty() || owner.TaskID == reg.TaskID() {
		if err != nil {
			log.Printf("relay: harness worker %s: registry lookup failed: %v", workerID, err)
		}
		return false
	}
	body, err := readLimited(r, classicMaxBody)
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return true
	}
	if int64(len(body)) > classicMaxBody {
		http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		return true
	}
	ctx, cancel := context.WithTimeout(r.Context(), classicShortTimeout)
	defer cancel()
	reply, ok, err := s.classicRemote(ctx, ClassicKindHarness, workerID, EdgeForwardRequest{Op: EdgeOpHarnessRun, Raw: body})
	switch {
	case ok:
		writeForwardReply(w, reply)
	case edgeDelivered(err):
		http.Error(w, "relay response timeout", http.StatusGatewayTimeout)
	default:
		if err != nil {
			log.Printf("relay: harness worker %s: dispatch on the holding task: %v", workerID, err)
		}
		http.Error(w, "harness worker not connected", http.StatusServiceUnavailable)
	}
	return true
}

// harnessPick is a pick answer.
type harnessPick struct {
	WorkerID      string `json:"worker_id"`
	Tier          string `json:"tier"`
	ActiveJobs    int    `json:"active_jobs"`
	MaxConcurrent int    `json:"max_concurrent"`
}

func (s *Server) localHarnessPick(tenantID, provider, tier string) (harnessPick, bool) {
	c, ok := s.Hub.PickSharedWorker(tenantID, provider, tier)
	if !ok {
		return harnessPick{}, false
	}
	s.Hub.mu.RLock()
	p := harnessPick{WorkerID: c.WorkerID, Tier: c.Tier, ActiveJobs: c.ActiveJobs, MaxConcurrent: c.MaxConcurrent}
	s.Hub.mu.RUnlock()
	return p, true
}

// pickHarnessWorker picks the least-loaded matching worker on this task and, with a shared registry, on every
// other live task. Ties keep this task's worker.
func (s *Server) pickHarnessWorker(ctx context.Context, tenantID, provider, tier string) (harnessPick, bool) {
	best, found := s.localHarnessPick(tenantID, provider, tier)
	reg, shared := s.edgeRegistry()
	if !shared || ctx.Value(edgeForwardedKey{}) != nil {
		return best, found
	}
	lctx, cancel := edgeRegistryCtx()
	tasks, err := reg.Tasks(lctx)
	cancel()
	if err != nil {
		log.Printf("relay: harness pick: listing router tasks failed; picking on this task only: %v", err)
		return best, found
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, task := range tasks {
		if task == reg.TaskID() {
			continue
		}
		wg.Add(1)
		go func(task string) {
			defer wg.Done()
			fctx, cancel := context.WithTimeout(ctx, classicShortTimeout)
			defer cancel()
			reply, err := reg.Forward(fctx, task, EdgeForwardRequest{Op: EdgeOpHarnessPick, TenantID: tenantID, Provider: provider, Tier: tier})
			if err != nil || !reply.Done {
				if err != nil && !errors.Is(err, ErrEdgeTaskGone) {
					log.Printf("relay: harness pick on task %s: %v", task, err)
				}
				return
			}
			var p harnessPick
			if json.Unmarshal(reply.Body, &p) != nil || p.WorkerID == "" {
				return
			}
			mu.Lock()
			if !found || p.ActiveJobs < best.ActiveJobs {
				best, found = p, true
			}
			mu.Unlock()
		}(task)
	}
	wg.Wait()
	return best, found
}

// handleClassicForward runs a classic-relay request on this task; ok is false for any other op.
func (s *Server) handleClassicForward(ctx context.Context, req EdgeForwardRequest) (EdgeForwardReply, bool) {
	fctx := context.WithValue(ctx, edgeForwardedKey{}, true)
	switch req.Op {
	case EdgeOpInstanceMCP:
		conn, ok := s.Hub.GetMCP(req.EndpointID)
		if !ok {
			return EdgeForwardReply{}, true
		}
		hreq, err := http.NewRequestWithContext(fctx, http.MethodPost, MCPInstancePrefix+req.EndpointID, bytes.NewReader(req.Raw))
		if err != nil {
			return EdgeForwardReply{Error: err.Error()}, true
		}
		if req.Authorization != "" {
			hreq.Header.Set("Authorization", req.Authorization)
		}
		if req.Async {
			hreq.Header.Set("X-Relay-Async", "1")
		}
		rec := &edgeRecorder{header: http.Header{}}
		s.forwardMCPInstance(rec, hreq, req.EndpointID, conn)
		return recordedReply(rec), true
	case EdgeOpHarnessRun:
		conn, ok := s.Hub.GetHarness(req.EndpointID)
		if !ok {
			return EdgeForwardReply{}, true
		}
		rec := &edgeRecorder{header: http.Header{}}
		s.dispatchHarnessRun(rec, req.EndpointID, conn, req.Raw)
		return recordedReply(rec), true
	case EdgeOpHarnessPick:
		p, ok := s.localHarnessPick(req.TenantID, req.Provider, req.Tier)
		if !ok {
			return EdgeForwardReply{Held: true}, true
		}
		return EdgeForwardReply{Held: true, Done: true, Body: mustJSON(p)}, true
	case EdgeOpClassicReplace:
		var conn *Conn
		var ok bool
		switch req.Kind {
		case ClassicKindMCP:
			conn, ok = s.Hub.GetMCP(req.EndpointID)
			if ok && (req.ConnID == "" || conn.ID == req.ConnID) {
				// Out of the hub first: its session ends without reporting the instance offline.
				s.Hub.UnregisterMCPConn(req.EndpointID, conn)
			}
		case ClassicKindHarness:
			conn, ok = s.Hub.GetHarness(req.EndpointID)
			if ok && (req.ConnID == "" || conn.ID == req.ConnID) {
				s.Hub.UnregisterHarnessConn(req.EndpointID, conn)
			}
		}
		if !ok || (req.ConnID != "" && conn.ID != req.ConnID) {
			return EdgeForwardReply{Held: true}, true
		}
		log.Printf("relay: %s %s reconnected on another task; closing the session here", req.Kind, req.EndpointID)
		conn.Close()
		return EdgeForwardReply{Held: true, Done: true}, true
	}
	return EdgeForwardReply{}, false
}

func recordedReply(rec *edgeRecorder) EdgeForwardReply {
	return EdgeForwardReply{Held: true, Status: rec.statusCode(), ContentType: rec.header.Get("Content-Type"), RetryAfter: rec.header.Get("Retry-After"), Body: rec.body.Bytes()}
}
