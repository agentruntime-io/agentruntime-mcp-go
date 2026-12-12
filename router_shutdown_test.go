package agentruntimemcp

// RunWithRouter's graceful stop (monorepo docs/architecture/EDGE_RELIABILITY_SPEC.md section 7): on a signal the
// relay drains, the OnShutdown hooks run after it, and serving ends with nil.

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/gorilla/websocket"
)

const shutdownTestKey = "are_ep_1_secret"

// shutdownBackend accepts one key and every announce, with a new epoch each time.
type shutdownBackend struct {
	mu      sync.Mutex
	epoch   int64
	offline []relay.EdgeConnectivity
}

func (*shutdownBackend) Verify(_ context.Context, key string) (relay.EdgeIdentity, error) {
	if key != shutdownTestKey {
		return relay.EdgeIdentity{}, relay.ErrEdgeInvalidKey
	}
	return relay.EdgeIdentity{EndpointID: "ep_1", TenantID: "t1", Status: "active"}, nil
}
func (b *shutdownBackend) Announce(context.Context, relay.EdgeEndpoint, relay.EdgeAnnouncement) (relay.EdgeWelcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.epoch++
	return relay.EdgeWelcome{Epoch: b.epoch, Generation: 1, Resources: []relay.EdgeResource{{ID: "res_r", Key: "r", ResourceType: "device"}}}, nil
}
func (b *shutdownBackend) Connectivity(_ context.Context, _ relay.EdgeEndpoint, c relay.EdgeConnectivity) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if c.Status == relay.EdgeOffline {
		b.offline = append(b.offline, c)
	}
	return nil
}
func (*shutdownBackend) Events(context.Context, relay.EdgeEndpoint, int64, []relay.EdgeEvent) ([]relay.EdgeEventReceipt, error) {
	return nil, nil
}
func (*shutdownBackend) State(context.Context, relay.EdgeEndpoint, relay.EdgeState) error { return nil }
func (*shutdownBackend) CommandReport(context.Context, relay.EdgeEndpoint, int64, relay.EdgeCommandReport) (relay.EdgeReportAnswer, error) {
	return relay.EdgeReportAnswer{}, nil
}
func (*shutdownBackend) RecheckNext(context.Context, relay.EdgeEndpoint, int64, relay.EdgeRecheckFrame) ([]relay.EdgeRecheck, bool, error) {
	return nil, false, nil
}
func (*shutdownBackend) Health(context.Context, relay.EdgeEndpoint, int64, json.RawMessage) error {
	return nil
}

func (b *shutdownBackend) offlineReasons() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for _, c := range b.offline {
		out = append(out, c.Reason)
	}
	return out
}

func resetShutdownHooks(t *testing.T) {
	t.Helper()
	shutdownHooksMu.Lock()
	saved := shutdownHooks
	shutdownHooks = nil
	shutdownHooksMu.Unlock()
	t.Cleanup(func() {
		shutdownHooksMu.Lock()
		shutdownHooks = saved
		shutdownHooksMu.Unlock()
	})
}

type routerUnderTest struct {
	rs     *relay.Server
	be     *shutdownBackend
	ln     net.Listener
	base   string
	served chan error
}

// startRouter serves a relay with the shutdown backend and the health route on a local port until stop fires (nil:
// real SIGTERM and SIGINT).
func startRouter(t *testing.T, stop <-chan os.Signal) *routerUnderTest {
	t.Helper()
	be := &shutdownBackend{}
	rs := relay.NewServer(relay.ServerConfig{AuthToken: "tok", EdgeBackend: be, EdgeDrainWindow: 300 * time.Millisecond, EdgeReconnectSpread: 2 * time.Second})
	mux := http.NewServeMux()
	rs.RegisterRoutes(mux)
	mux.HandleFunc(RouterHealthPath, routerHealth(rs))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &routerUnderTest{rs: rs, be: be, ln: ln, base: "http://" + ln.Addr().String(), served: make(chan error, 1)}
	go func() { r.served <- serveRouter(&http.Server{Handler: mux}, ln, rs, nil, stop) }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		resp, err := http.Get(r.base + RouterHealthPath)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("health before the stop: %d", resp.StatusCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("router not serving: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return r
}

// device connects and says hello; frames arrive on the returned channel until the socket ends.
func (r *routerUnderTest) device(t *testing.T) <-chan map[string]any {
	t.Helper()
	h := http.Header{}
	h.Set("Authorization", "Bearer "+shutdownTestKey)
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(r.base, "http")+relay.EdgeConnectPath, h)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"v":2,"type":"hello","fw":"t","capabilities":{"resources":[{"key":"r","resource_type":"device"}]}}`)); err != nil {
		t.Fatal(err)
	}
	frames := make(chan map[string]any, 16)
	go func() {
		defer close(frames)
		for {
			_, data, err := ws.ReadMessage()
			if err != nil {
				return
			}
			var m map[string]any
			_ = json.Unmarshal(data, &m)
			frames <- m
		}
	}()
	if f := <-frames; f["type"] != "welcome" {
		t.Fatalf("welcome %v", f)
	}
	return frames
}

func (r *routerUnderTest) expectGracefulStop(t *testing.T, frames <-chan map[string]any, hookRan *atomic.Bool) {
	t.Helper()
	var closeFrame map[string]any
	for f := range frames {
		if f["type"] == "close" {
			closeFrame = f
		}
	}
	if closeFrame == nil || closeFrame["reason"] != relay.EdgeCloseServerShutdown || closeFrame["reconnect_after_ms"].(float64) < 1000 {
		t.Fatalf("close frame %v", closeFrame)
	}
	select {
	case err := <-r.served:
		if err != nil {
			t.Fatalf("serveRouter: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the router did not stop")
	}
	if !hookRan.Load() {
		t.Fatal("the OnShutdown hook did not run")
	}
	if got := r.be.offlineReasons(); len(got) != 1 || got[0] != relay.EdgeCloseServerShutdown {
		t.Fatalf("offline reports %v", got)
	}
	if _, err := http.Get(r.base + RouterHealthPath); err == nil {
		t.Fatal("still serving after the stop")
	}
}

func TestServeRouterGracefulStopOnSignal(t *testing.T) {
	resetShutdownHooks(t)
	stop := make(chan os.Signal, 1)
	r := startRouter(t, stop)
	var hookRan atomic.Bool
	OnShutdown(nil) // ignored
	OnShutdown(func(ctx context.Context) {
		// After the drain: no device connection is left, the health route says 503, and the context is bounded.
		if !r.rs.Draining() || r.rs.EdgeConnected("ep_1") {
			t.Errorf("hook ran before the drain ended")
		}
		if resp, err := http.Get(r.base + RouterHealthPath); err != nil || resp.StatusCode != http.StatusServiceUnavailable {
			t.Errorf("health while stopping: %v %v", resp, err)
		}
		if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > routerHookTimeout {
			t.Errorf("hook context deadline %v %v", dl, ok)
		}
		hookRan.Store(true)
	})
	frames := r.device(t)
	stop <- os.Interrupt
	r.expectGracefulStop(t, frames, &hookRan)
}
