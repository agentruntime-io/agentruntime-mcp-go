package relay

// Edge Phase 5 (monorepo docs/architecture/EDGE_PHASE5_SPEC.md sections 5 and 6): the hello.device block and
// automated key rotation.
//
// A hello may carry "device": {hardware_id, lib, features, ota}. The relay checks its shape, keeps its features
// (which say whether the client takes rekey frames) and hands the block to the backend's Announce as it came.
//
// Rotation. Control makes a new key and the relay delivers it on the live, authenticated socket, after the welcome:
//
//	cloud -> device  {"v":2,"type":"rekey","id":"rk_…","key":"are_…"}
//	device -> cloud  {"v":2,"type":"rekey_ack","id":"rk_…"}
//
// On the ack the relay closes the socket with reason rekey and the device reconnects at once with the new key. The
// key arrives in the announce answer (EdgeWelcome.Rekey, on connect) or on POST /relay/edge/endpoints/{id}/rekey
// (relay token; on schedule or an admin's "Rotate with overlap"). Frames carrying a key are never logged.
//
// Verify answers say which key a connection used (EdgeIdentity.KeySlot) and whether that verify promoted a new key
// (Promoted): the relay then drops every cached answer for the endpoint, on every router task, so the old key stops
// at once. The announce passes KeySlot and the connection's start time, so control can tell a device that came back
// with its old key (it did not store the new one) and issue another.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	// EdgeCloseRekey closes a socket after the device acked a rekey frame: reconnect at once with the new key.
	EdgeCloseRekey = "rekey"
	// EdgeFeatureRekey is the hello.device feature of a client that stores keys sent in rekey frames.
	EdgeFeatureRekey = "rekey"
	// EdgeKeySlotCurrent and EdgeKeySlotNext are EdgeIdentity.KeySlot values.
	EdgeKeySlotCurrent = "current"
	EdgeKeySlotNext    = "next"

	edgeMaxDeviceBytes   = 8 * 1024
	edgeMaxDeviceFeature = 32
)

// ErrEdgeEnrollmentPending is what EdgeBackend.Verify returns for a right key whose endpoint waits for an admin's
// approval (Phase 5 D10). The device gets 403 with the body enrollment_pending (MQTT: not authorized) and retries
// slowly.
var ErrEdgeEnrollmentPending = errors.New("relay: edge endpoint waits for enrolment approval")

// EdgeRekey is a new key for the device (EdgeWelcome.Rekey, from the announce answer).
type EdgeRekey struct {
	Key string `json:"key"`
}

type edgeRekeyFrame struct {
	V    int    `json:"v"`
	Type string `json:"type"`
	ID   string `json:"id"`
	Key  string `json:"key"`
}

var edgeFeaturePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

// parseEdgeDevice checks a hello's device block: absent or null is no block; otherwise an object of at most 8 KB
// whose features, when present, is an array of at most 32 feature names. It returns the block as sent and the
// features in lower case.
func parseEdgeDevice(raw json.RawMessage) (json.RawMessage, []string, error) {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return nil, nil, nil
	}
	if len(t) > edgeMaxDeviceBytes {
		return nil, nil, fmt.Errorf("device is at most %d bytes", edgeMaxDeviceBytes)
	}
	var d struct {
		Features []string `json:"features"`
	}
	if t[0] != '{' || json.Unmarshal(t, &d) != nil {
		return nil, nil, errors.New("device must be an object; device.features an array of names")
	}
	if len(d.Features) > edgeMaxDeviceFeature {
		return nil, nil, fmt.Errorf("device.features has at most %d entries", edgeMaxDeviceFeature)
	}
	feats := make([]string, 0, len(d.Features))
	for _, f := range d.Features {
		f = strings.ToLower(strings.TrimSpace(f))
		if !edgeFeaturePattern.MatchString(f) {
			return nil, nil, errors.New("device.features holds a name that is not [a-z][a-z0-9_]")
		}
		feats = append(feats, f)
	}
	return json.RawMessage(t), feats, nil
}

// validRekeyKey: an endpoint key of this endpoint (are_<endpoint id>_<random>).
func validRekeyKey(endpointID, key string) bool {
	p := edgeKeyPrefix + endpointID + "_"
	return endpointID != "" && strings.HasPrefix(key, p) && len(key) > len(p) && len(key) <= edgeMaxKeyBytes &&
		!strings.ContainsAny(key, " \t\r\n\"\\")
}

// supportsRekey reports whether the connection's hello announced the rekey feature.
func (ec *edgeConn) supportsRekey() bool {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	for _, f := range ec.features {
		if f == EdgeFeatureRekey {
			return true
		}
	}
	return false
}

// sendRekey sends a rekey frame with key on a ready connection whose client announced rekey. A later rekey frame
// replaces the one the connection waits an ack for.
func (ec *edgeConn) sendRekey(key string) error {
	if !validRekeyKey(ec.ep.EndpointID, key) {
		return errors.New("the key is not one of this endpoint's keys")
	}
	if !ec.pushable() || !ec.supportsRekey() {
		return errors.New("no ready connection that takes rekey frames")
	}
	id := "rk_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	ec.mu.Lock()
	ec.rekeyID = id
	ec.mu.Unlock()
	if err := ec.base.Send(mustJSON(edgeRekeyFrame{V: EdgeProtocolVersion, Type: "rekey", ID: id, Key: key})); err != nil {
		return err
	}
	log.Printf("relay: edge endpoint %s: rekey %s sent", ec.ep.EndpointID, id) // never the key
	return nil
}

// onRekeyAck: the device stored the key of the rekey frame id. The socket closes with reason rekey, so the device
// reconnects with the new key at once.
func (ec *edgeConn) onRekeyAck(id string) {
	ec.mu.Lock()
	want := ec.rekeyID
	if id != "" && id == want {
		ec.rekeyID = ""
	}
	ec.mu.Unlock()
	if id == "" || id != want {
		ec.sendError("unknown_rekey", "rekey_ack names no rekey this connection waits for", id, "rekey_ack")
		return
	}
	log.Printf("relay: edge endpoint %s: rekey %s acked; closing for the reconnect with the new key", ec.ep.EndpointID, truncate(id, 64))
	go ec.closeWithReason(EdgeCloseRekey)
}

// SendEdgeRekey delivers a new key to the endpoint's ready connection (on this task or, with a shared registry,
// the task that holds it). It reports whether a rekey frame was sent; false when the endpoint is not connected, its
// client did not announce rekey, or the key is not one of the endpoint's.
func (s *Server) SendEdgeRekey(endpointID, key string) bool {
	if !validRekeyKey(endpointID, key) {
		return false
	}
	ec := s.edgeTable().get(endpointID)
	if ec == nil {
		return s.remoteEdgeRekey(endpointID, key)
	}
	return ec.sendRekey(key) == nil
}

func (s *Server) remoteEdgeRekey(endpointID, key string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), edgeForwardShortTimeout)
	defer cancel()
	payload, _ := json.Marshal(EdgeRekey{Key: key})
	reply, ok, err := s.edgeRemote(ctx, endpointID, EdgeForwardRequest{Op: EdgeOpRekey, Payload: payload})
	if err != nil {
		log.Printf("relay: edge endpoint %s: rekey on the holding task: %v", endpointID, err)
	}
	return ok && reply.Done
}

// forgetEdgeEverywhere drops the endpoint's cached verify answers on this task and, with a shared registry, on
// every task (after a promotion the old key must not live on in any cache).
func (s *Server) forgetEdgeEverywhere(endpointID string) {
	s.edgeTable().forgetEndpoint(endpointID)
	reg, shared := s.edgeRegistry()
	if !shared {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), edgeForwardShortTimeout)
	defer cancel()
	if err := reg.Broadcast(ctx, EdgeForwardRequest{Op: EdgeOpForget, EndpointID: endpointID}); err != nil {
		log.Printf("relay: edge endpoint %s: broadcasting the verify-cache drop after a key rotation failed: %v", endpointID, err)
	}
}

// handleEdgeRekey serves POST /relay/edge/endpoints/{id}/rekey {"key":"are_…"} (relay token, control-service):
// 200 {"endpoint_id","sent"}; 400 for a body without a key of this endpoint.
func (s *Server) handleEdgeRekey(w http.ResponseWriter, r *http.Request, endpointID string) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4096))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	var body EdgeRekey
	if json.Unmarshal(raw, &body) != nil || !validRekeyKey(endpointID, strings.TrimSpace(body.Key)) {
		http.Error(w, "key must be an endpoint key of this endpoint", http.StatusBadRequest)
		return
	}
	sent := s.SendEdgeRekey(endpointID, strings.TrimSpace(body.Key))
	log.Printf("relay: edge endpoint %s: rekey asked by the platform (sent=%v)", endpointID, sent)
	writeJSON(w, http.StatusOK, map[string]any{"endpoint_id": endpointID, "sent": sent})
}

// edgeConnectedAt is when the session started (EdgeAnnouncement.ConnectedAt).
func (ec *edgeConn) edgeConnectedAt() time.Time {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	return ec.connectedAt
}
