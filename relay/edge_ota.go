package relay

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

// Signed over-the-air firmware updates (Edge Phase 5 part C; monorepo docs/architecture/EDGE_PHASE5_SPEC.md
// section 4 and EDGE_PHASE1_CONTROL_API.md section 13). The relay carries frames only; it never sees firmware bytes
// (the router's download route streams them) and never decides what to offer (control does).
//
//   - hello's "device" block carries ota:{target, product, key_ids, security_version, slot_bytes} (passed on with the
//     announcement, edge_rekey.go reads it); after a reboot into a new image hello also carries
//     "ota": {"id","result":"booted"|"rolled_back"} (EdgeAnnouncement.OTAResult).
//   - cloud -> device: {"v":2,"type":"ota","id","url","manifest","sig","ttl_ms"} and {"v":2,"type":"ota_cancel","id"}.
//     An offer comes in the announce answer (EdgeWelcome.OTA, sent after the welcome) or from control through
//     POST /relay/edge/endpoints/{id}/ota.
//   - device -> cloud: {"v":2,"type":"ota_status","id","status",...}, handed to EdgeOTABackend.OTAStatus; an answer
//     with cancel sends ota_cancel.

const (
	// edgeMaxOTAManifestBytes and edgeMaxOTASigBytes bound an offer (a valid manifest is under 400 bytes, a P-256
	// signature under 100 in base64).
	edgeMaxOTAManifestBytes = 1024
	edgeMaxOTASigBytes      = 128
	edgeMaxOTAIDBytes       = 64
	edgeMaxOTAErrorBytes    = 64
	edgeOTAURLPrefix        = "/v1/edge/firmware/"
	// edgeOTAStatusPerSecond bounds ota_status frames per connection (progress comes every 10%).
	edgeOTAStatusPerSecond = 5
)

// EdgeOTAResult is the hello's ota object: how the update that rebooted the device went.
type EdgeOTAResult struct {
	ID     string `json:"id"`
	Result string `json:"result"` // booted | rolled_back
}

// EdgeOTAStatus is one ota_status frame from the device.
type EdgeOTAStatus struct {
	ID          string `json:"id"`
	Status      string `json:"status"`
	Pct         *int   `json:"pct,omitempty"`
	Error       string `json:"error,omitempty"`
	RetryAfterS *int   `json:"retry_after_s,omitempty"`
}

// EdgeOTABackend is an optional EdgeBackend extension (Phase 5 part C). OTAStatus gets every ota_status frame;
// cancel=true makes the relay send ota_cancel for that id (the update was cancelled or its rollout aborted).
// Without it, ota_status frames are refused with an error frame.
type EdgeOTABackend interface {
	OTAStatus(ctx context.Context, ep EdgeEndpoint, st EdgeOTAStatus) (cancel bool, err error)
}

// edgeOTAFrame is the ota and ota_cancel frame.
type edgeOTAFrame struct {
	V        int    `json:"v"`
	Type     string `json:"type"`
	ID       string `json:"id"`
	URL      string `json:"url,omitempty"`
	Manifest string `json:"manifest,omitempty"`
	Sig      string `json:"sig,omitempty"`
	TTLMs    int64  `json:"ttl_ms,omitempty"`
}

var errEdgeBadOTAFrame = errors.New("not a valid ota or ota_cancel frame")

// parseOTAFrame checks a frame the platform wants sent (from control, never from a device).
func parseOTAFrame(raw json.RawMessage) (edgeOTAFrame, error) {
	var f edgeOTAFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return f, errEdgeBadOTAFrame
	}
	f.V = EdgeProtocolVersion
	if f.ID == "" || len(f.ID) > edgeMaxOTAIDBytes {
		return f, errEdgeBadOTAFrame
	}
	switch f.Type {
	case "ota_cancel":
		return edgeOTAFrame{V: EdgeProtocolVersion, Type: "ota_cancel", ID: f.ID}, nil
	case "ota":
		if !strings.HasPrefix(f.URL, edgeOTAURLPrefix) || len(f.URL) > len(edgeOTAURLPrefix)+edgeMaxOTAIDBytes ||
			f.Manifest == "" || len(f.Manifest) > edgeMaxOTAManifestBytes || f.Sig == "" || len(f.Sig) > edgeMaxOTASigBytes ||
			f.TTLMs <= 0 || f.TTLMs > int64(time.Hour/time.Millisecond) {
			return f, errEdgeBadOTAFrame
		}
		return f, nil
	}
	return f, errEdgeBadOTAFrame
}

// sendOTA sends an ota or ota_cancel frame on this connection.
func (ec *edgeConn) sendOTA(raw json.RawMessage) error {
	f, err := parseOTAFrame(raw)
	if err != nil {
		return err
	}
	if !ec.pushable() {
		return errors.New("the connection is not ready")
	}
	log.Printf("relay: edge endpoint %s: %s %s", ec.ep.EndpointID, f.Type, f.ID)
	return ec.base.Send(mustJSON(f))
}

// helloOTAResult reads the hello's optional ota object. It reports a message for an invalid one.
func helloOTAResult(raw json.RawMessage) (*EdgeOTAResult, string) {
	if absentJSON(raw) {
		return nil, ""
	}
	var r EdgeOTAResult
	if !isJSONObject(raw) || json.Unmarshal(raw, &r) != nil || r.ID == "" || len(r.ID) > edgeMaxOTAIDBytes ||
		(r.Result != "booted" && r.Result != "rolled_back") {
		return nil, `ota must be {"id","result":"booted"|"rolled_back"}`
	}
	return &r, ""
}

// onOTAStatus hands an ota_status frame to the backend; an answer with cancel sends ota_cancel.
func (ec *edgeConn) onOTAStatus(m map[string]json.RawMessage, id string, at time.Time) {
	ob, ok := ec.s.Config.EdgeBackend.(EdgeOTABackend)
	if !ok {
		ec.sendError("unsupported", "over-the-air updates are not enabled", id, "ota_status")
		return
	}
	var st EdgeOTAStatus
	raw, _ := json.Marshal(m)
	if err := json.Unmarshal(raw, &st); err != nil || st.ID == "" || len(st.ID) > edgeMaxOTAIDBytes || st.Status == "" ||
		len(st.Status) > 32 || len(st.Error) > edgeMaxOTAErrorBytes {
		ec.sendError("invalid_ota_status", `ota_status needs "id" and "status" (error at most 64 bytes)`, id, "ota_status")
		return
	}
	if !ec.lim.takeOTAStatus(at) {
		return // progress is advisory; a flood is dropped
	}
	if !ec.enqueue(func(ctx context.Context) {
		cancel, err := ob.OTAStatus(ctx, ec.ep, st)
		if err != nil {
			log.Printf("relay: edge endpoint %s: ota_status %s %s not recorded: %v", ec.ep.EndpointID, st.ID, st.Status, err)
			return
		}
		if cancel {
			_ = ec.sendOTA(mustJSON(edgeOTAFrame{Type: "ota_cancel", ID: st.ID}))
		}
	}) {
		log.Printf("relay: edge endpoint %s: ota_status %s dropped (job queue full)", ec.ep.EndpointID, st.ID)
	}
}

// SendEdgeOTA sends an ota or ota_cancel frame (control's JSON, without "v") to the endpoint's ready connection,
// here or on the router task that holds it. tenantID, when set, must be the connection's workspace.
func (s *Server) SendEdgeOTA(endpointID, tenantID string, frame json.RawMessage) bool {
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgeOTA(endpointID, tenantID, frame)
	}
	if tenantID != "" && tenantID != ec.ep.TenantID {
		return false
	}
	return ec.sendOTA(frame) == nil
}

func (s *Server) remoteEdgeOTA(endpointID, tenantID string, frame json.RawMessage) bool {
	ctx, cancel := context.WithTimeout(context.Background(), edgeForwardShortTimeout)
	defer cancel()
	reply, ok, err := s.edgeRemote(ctx, endpointID, EdgeForwardRequest{Op: EdgeOpOTA, TenantID: tenantID, Payload: frame})
	if err != nil {
		log.Printf("relay: edge endpoint %s: ota frame on the holding task: %v", endpointID, err)
	}
	return ok && reply.Done
}

// handleEdgeOTAPush serves POST /relay/edge/endpoints/{id}/ota (relay token, control): the body is the ota or
// ota_cancel frame without "v", plus an optional tenant_id. 200 {"endpoint_id","pushed"}: pushed is false when the
// endpoint has no ready connection (the offer comes again on its next connect). 400 for an invalid frame.
func (s *Server) handleEdgeOTAPush(w http.ResponseWriter, r *http.Request, endpointID string) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4096+1))
	if err != nil || len(raw) > 4096 {
		http.Error(w, "body over 4 KB", http.StatusRequestEntityTooLarge)
		return
	}
	var probe struct {
		TenantID string `json:"tenant_id"`
	}
	if json.Unmarshal(raw, &probe) != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	f, err := parseOTAFrame(raw)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	pushed := s.SendEdgeOTA(endpointID, strings.TrimSpace(probe.TenantID), mustJSON(f))
	log.Printf("relay: edge endpoint %s: %s %s from the platform (pushed=%v)", endpointID, f.Type, f.ID, pushed)
	writeJSON(w, http.StatusOK, map[string]any{"endpoint_id": endpointID, "pushed": pushed})
}
