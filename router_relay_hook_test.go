package agentruntimemcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/gorilla/websocket"
)

// countingEdgeBackend refuses every key and counts Verify calls.
type countingEdgeBackend struct{ verifies atomic.Int32 }

func (b *countingEdgeBackend) Verify(context.Context, string) (relay.EdgeIdentity, error) {
	b.verifies.Add(1)
	return relay.EdgeIdentity{}, relay.ErrEdgeInvalidKey
}
func (*countingEdgeBackend) Announce(context.Context, relay.EdgeEndpoint, relay.EdgeAnnouncement) (relay.EdgeWelcome, error) {
	return relay.EdgeWelcome{}, nil
}
func (*countingEdgeBackend) Connectivity(context.Context, relay.EdgeEndpoint, relay.EdgeConnectivity) error {
	return nil
}
func (*countingEdgeBackend) Events(context.Context, relay.EdgeEndpoint, int64, []relay.EdgeEvent) ([]relay.EdgeEventReceipt, error) {
	return nil, nil
}
func (*countingEdgeBackend) CommandReport(context.Context, relay.EdgeEndpoint, int64, relay.EdgeCommandReport) (relay.EdgeReportAnswer, error) {
	return relay.EdgeReportAnswer{}, nil
}
func (*countingEdgeBackend) RecheckNext(context.Context, relay.EdgeEndpoint, int64, relay.EdgeRecheckFrame) ([]relay.EdgeRecheck, bool, error) {
	return nil, false, nil
}
func (*countingEdgeBackend) Health(context.Context, relay.EdgeEndpoint, int64, json.RawMessage) error {
	return nil
}
func (*countingEdgeBackend) State(context.Context, relay.EdgeEndpoint, relay.EdgeState) error {
	return nil
}

// resetRelayHooks gives a test an empty, unsealed hook list and restores the real one afterwards.
func resetRelayHooks(t *testing.T) {
	t.Helper()
	relayHooksMu.Lock()
	savedHooks, savedBuilt := relayHooks, relayBuilt
	relayHooks, relayBuilt = nil, false
	relayHooksMu.Unlock()
	t.Cleanup(func() {
		relayHooksMu.Lock()
		relayHooks, relayBuilt = savedHooks, savedBuilt
		relayHooksMu.Unlock()
	})
	t.Setenv("RELAY_AUTH_TOKEN", "tok")
}

// edgeConnectStatus dials the Edge connect route with a device key and returns the HTTP status.
func edgeConnectStatus(t *testing.T, mux *http.ServeMux) int {
	t.Helper()
	ts := httptest.NewServer(mux)
	defer ts.Close()
	h := http.Header{}
	h.Set("Authorization", "Bearer are_ep_x_secret")
	ws, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http")+relay.EdgeConnectPath, h)
	if ws != nil {
		_ = ws.Close()
	}
	if resp == nil {
		t.Fatalf("no HTTP answer: %v", err)
	}
	return resp.StatusCode
}

func TestOnRelayServer_hooksRunInOrderBeforeAnyRouteIsMounted(t *testing.T) {
	resetRelayHooks(t)
	mux := http.NewServeMux()
	backend := &countingEdgeBackend{}
	var order []string
	var seen *relay.Server
	if err := OnRelayServer(nil); err != nil { // ignored
		t.Fatal(err)
	}
	if err := OnRelayServer(func(s *relay.Server) {
		order = append(order, "first")
		seen = s
		// no relay route may be reachable yet
		for _, path := range []string{relay.EdgeConnectPath, relay.MCPConnectPath, relay.MCPInstancePrefix + "x", relay.EdgeEndpointPrefix + "x/close"} {
			if _, pattern := mux.Handler(httptest.NewRequest(http.MethodGet, path, nil)); pattern != "" {
				t.Errorf("relay route %s mounted before the hooks ran", pattern)
			}
		}
		s.Config.EdgeBackend = backend
	}); err != nil {
		t.Fatal(err)
	}
	if err := OnRelayServer(func(s *relay.Server) {
		order = append(order, "second")
		if s.Config.EdgeBackend != backend {
			t.Errorf("the second hook must see the first hook's change")
		}
	}); err != nil {
		t.Fatal(err)
	}

	srv := mountRouterRelay(mux)
	if seen != srv || strings.Join(order, ",") != "first,second" {
		t.Fatalf("hooks: order %v, same server %v", order, seen == srv)
	}
	if srv.Config.AuthToken != "tok" {
		t.Fatalf("env config lost: %+v", srv.Config)
	}
	// the routes are mounted after the hooks, with the hook's backend in place
	if status := edgeConnectStatus(t, mux); status != http.StatusUnauthorized || backend.verifies.Load() != 1 {
		t.Fatalf("edge connect with the hook's backend: status %d, verify calls %d", status, backend.verifies.Load())
	}
}

func TestOnRelayServer_refusedOnceTheRelayIsBuilt(t *testing.T) {
	resetRelayHooks(t)
	ran := 0
	if err := OnRelayServer(func(*relay.Server) { ran++ }); err != nil {
		t.Fatal(err)
	}
	mountRouterRelay(http.NewServeMux())
	late := false
	if err := OnRelayServer(func(*relay.Server) { late = true }); !errors.Is(err, ErrRelayServerBuilt) {
		t.Fatalf("registering after the build: %v, want ErrRelayServerBuilt", err)
	}
	if ran != 1 || late {
		t.Fatalf("hook runs: registered in time %d (want 1), late one ran %v", ran, late)
	}
	relayHooksMu.Lock()
	n := len(relayHooks)
	relayHooksMu.Unlock()
	if n != 1 {
		t.Fatalf("the refused hook was kept: %d hooks", n)
	}
}

func TestOnRelayServer_noHookLeavesTheRelayAsBefore(t *testing.T) {
	resetRelayHooks(t)
	mux := http.NewServeMux()
	srv := mountRouterRelay(mux)
	if srv.Config.EdgeBackend != nil {
		t.Fatal("no hook, but an Edge backend is set")
	}
	if status := edgeConnectStatus(t, mux); status != http.StatusServiceUnavailable {
		t.Fatalf("edge connect without a backend: %d, want 503", status)
	}
	// the relay-token routes still refuse a caller without the token
	ts := httptest.NewServer(mux)
	defer ts.Close()
	resp, err := http.Post(ts.URL+relay.MCPInstancePrefix+"inst-1", "application/json", strings.NewReader(`{}`))
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("forward without relay token: %v %v", resp, err)
	}
}
