package relay

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// Adapted endpoints (reliability spec 14): the verify answer's protocol and adapter, the reconfigured close
// reason, and the unknown hook an adapter wire uses.

func TestEdgeVerifyProtocol(t *testing.T) {
	b := newFakeEdgeBackend()
	s := NewServer(ServerConfig{AuthToken: edgeTestRelayTok, EdgeBackend: b})
	add := func(key string, id EdgeIdentity) {
		b.mu.Lock()
		b.keys[key] = id
		b.mu.Unlock()
	}
	add("are_native_empty", EdgeIdentity{EndpointID: "ep_n", TenantID: "t1"})
	add("are_native_mapping", EdgeIdentity{EndpointID: "ep_m", TenantID: "t1", Protocol: EdgeProtocolNative, Adapter: json.RawMessage(`{"v":1}`)})
	add("are_adapted_ok", EdgeIdentity{EndpointID: "ep_a", TenantID: "t1", Protocol: EdgeProtocolAdapted, Adapter: json.RawMessage(`{"v":1}`)})
	add("are_adapted_none", EdgeIdentity{EndpointID: "ep_b", TenantID: "t1", Protocol: EdgeProtocolAdapted})
	add("are_weird", EdgeIdentity{EndpointID: "ep_w", TenantID: "t1", Protocol: "zigbee"})

	ctx := context.Background()
	for _, key := range []string{"are_native_empty", "are_native_mapping"} {
		id, err := s.VerifyEdgeKey(ctx, key)
		if err != nil || id.Protocol != EdgeProtocolNative || id.Adapter != nil || id.Adapted() {
			t.Fatalf("%s: %+v %v", key, id, err)
		}
	}
	if id, err := s.VerifyEdgeKey(ctx, "are_adapted_ok"); err != nil || !id.Adapted() || string(id.Adapter) != `{"v":1}` {
		t.Fatalf("adapted: %+v %v", id, err)
	}
	// A verify answer the relay cannot serve fails closed as "unavailable", never as a bad key.
	for _, key := range []string{"are_adapted_none", "are_weird"} {
		if _, err := s.VerifyEdgeKey(ctx, key); err == nil || errors.Is(err, ErrEdgeInvalidKey) {
			t.Fatalf("%s: %v", key, err)
		}
	}
	// The identity decodes from control's JSON with these names.
	var id EdgeIdentity
	if err := json.Unmarshal([]byte(`{"endpoint_id":"ep_a","tenant_id":"t1","protocol":"adapted","adapter":{"v":1,"resources":{}}}`), &id); err != nil ||
		!id.Adapted() || string(id.Adapter) != `{"v":1,"resources":{}}` {
		t.Fatalf("decode %+v %v", id, err)
	}
}

func TestEdgeAdaptedRefusedOnWebSocketAndReconfiguredClose(t *testing.T) {
	b := newFakeEdgeBackend()
	b.mu.Lock()
	b.keys["are_adapted_ok"] = EdgeIdentity{EndpointID: "ep_a", TenantID: "t1", Protocol: EdgeProtocolAdapted, Adapter: json.RawMessage(`{"v":1}`)}
	b.mu.Unlock()
	_, ts := newEdgeServer(t, b)

	req, _ := http.NewRequest(http.MethodGet, ts.URL+EdgeConnectPath, nil)
	req.Header.Set("Authorization", "Bearer are_adapted_ok")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("adapted key on the WebSocket route: %d", resp.StatusCode)
	}

	ws, _ := connectReady(t, ts)
	edgeWaitFor(t, "online", func() bool { c, _, _, _ := b.snapshot(); return len(c) == 1 })
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/relay/edge/endpoints/ep_1/close", strings.NewReader(`{"reason":"reconfigured"}`))
	req.Header.Set(RelayTokenHeader, edgeTestRelayTok)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("close reconfigured: %d", resp.StatusCode)
	}
	if f := readFrame(t, ws); f["type"] != "close" || f["reason"] != EdgeCloseReconfigured {
		t.Fatalf("device got %v", f)
	}
}

func TestEdgeSessionHandleCommandUnknown(t *testing.T) {
	b := newFakeEdgeBackend()
	s := NewServer(ServerConfig{AuthToken: edgeTestRelayTok, EdgeBackend: b})
	ec := newEdgeConn(s, &wsEdgeWire{}, EdgeIdentity{EndpointID: "ep_1", TenantID: "t1"})
	go ec.runJobs()
	defer ec.closeJobs()
	h := EdgeSessionHandle{ec: ec}

	// A waiter gets the unknown with its reason; nothing is reported (the router reports a waited command).
	ch := make(chan EdgeCommandResult, 1)
	ec.mu.Lock()
	ec.waiters["c1"] = []chan EdgeCommandResult{ch}
	ec.rememberSentLocked("c1", 4)
	ec.mu.Unlock()
	h.CommandUnknown("c1", 0, EdgeUnknownNotConfirmable, "x")
	if r := <-ch; r.Status != EdgeCommandUnknown || r.UnknownReason != EdgeUnknownNotConfirmable {
		t.Fatalf("waiter got %+v", r)
	}
	// Nobody waits: the relay reports no_answer with the reason and the seq it sent.
	h.CommandUnknown("c1", 0, EdgeUnknownNoAck, "late")
	edgeWaitFor(t, "report", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.reports) == 1
	})
	b.mu.Lock()
	r := b.reports[0]
	b.mu.Unlock()
	if r.ID != "c1" || r.Seq != 4 || r.Report != EdgeReportNoAnswer || r.UnknownReason != EdgeUnknownNoAck {
		t.Fatalf("report %+v", r)
	}
	time.Sleep(50 * time.Millisecond)
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.reports) != 1 {
		t.Fatalf("reports %+v", b.reports)
	}
}
