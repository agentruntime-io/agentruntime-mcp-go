package relay

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func newEdgeServerWith(t *testing.T, b EdgeBackend, cfg ServerConfig) (*Server, *httptest.Server) {
	t.Helper()
	cfg.AuthToken, cfg.EdgeBackend = edgeTestRelayTok, b
	srv := &Server{Hub: NewHub(), Config: cfg}
	srv.edgePing = time.Hour
	m := http.NewServeMux()
	srv.RegisterRoutes(m)
	ts := httptest.NewServer(m)
	t.Cleanup(ts.Close)
	return srv, ts
}

// helloWith dials, sends hello with the given capabilities and limits (limits "" for none) and reads welcome.
func helloWith(t *testing.T, ts *httptest.Server, caps, limits string) (*websocket.Conn, map[string]any) {
	t.Helper()
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	hello := `{"v":2,"type":"hello","fw":"test-1.0","capabilities":` + caps
	if limits != "" {
		hello += `,"limits":` + limits
	}
	sendJSON(t, ws, hello+`}`)
	w := readFrame(t, ws)
	if w["type"] != "welcome" {
		t.Fatalf("want welcome, got %v", w)
	}
	return ws, w
}

func welcomeMCPLimit(t *testing.T, w map[string]any) int {
	t.Helper()
	l, ok := w["limits"].(map[string]any)
	if !ok {
		t.Fatalf("welcome without limits: %v", w)
	}
	return int(l["mcp_frame_bytes"].(float64))
}

func forwardMCP(t *testing.T, ts *httptest.Server, resourceID, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, ts.URL+MCPInstancePrefix+resourceID, strings.NewReader(body))
	req.Header.Set(RelayTokenHeader, edgeTestRelayTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(out))
}

// mcpResponder answers every mcp_request with a result of answerBytes bytes; with hold set, it waits for release
// before answering.
type mcpResponder struct {
	ws          *websocket.Conn
	mu          sync.Mutex
	wmu         sync.Mutex // one writer at a time on ws (the answering goroutines and the test)
	answerBytes int
	hold        chan struct{}
	requests    chan map[string]any
	frames      chan map[string]any // everything else the relay sends
}

func startResponder(ws *websocket.Conn, answerBytes int) *mcpResponder {
	r := &mcpResponder{ws: ws, answerBytes: answerBytes, requests: make(chan map[string]any, 16), frames: make(chan map[string]any, 16)}
	go func() {
		for {
			_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
			_, data, err := ws.ReadMessage()
			if err != nil {
				return
			}
			var m map[string]any
			_ = json.Unmarshal(data, &m)
			if m["type"] != "mcp_request" {
				if m["type"] != "ping" {
					r.frames <- m
				}
				continue
			}
			r.requests <- m
			r.mu.Lock()
			n, hold := r.answerBytes, r.hold
			r.mu.Unlock()
			go func() {
				if hold != nil {
					<-hold
				}
				resp, _ := json.Marshal(map[string]any{"v": 2, "type": "mcp_response", "id": m["id"], "status": 200,
					"body": map[string]any{"jsonrpc": "2.0", "id": 1, "result": map[string]any{"blob": strings.Repeat("y", n)}}})
				_ = r.write(resp)
			}()
		}
	}()
	return r
}

// write sends a frame on the responder's socket, never at the same time as an answer.
func (r *mcpResponder) write(data []byte) error {
	r.wmu.Lock()
	defer r.wmu.Unlock()
	return r.ws.WriteMessage(websocket.TextMessage, data)
}

func (r *mcpResponder) set(answerBytes int, hold chan struct{}) {
	r.mu.Lock()
	r.answerBytes, r.hold = answerBytes, hold
	r.mu.Unlock()
}

func TestEdgeMCPFrameLimitIsNegotiatedAndChecked(t *testing.T) {
	const limit = 256 * 1024
	_, ts := newEdgeServerWith(t, newFakeEdgeBackend(), ServerConfig{EdgeMCPFrameBytes: limit})

	// A client that says nothing about limits keeps 64 KB, MCP server or not.
	ws, w := helloWith(t, ts, testCaps, "")
	if got := welcomeMCPLimit(t, w); got != EdgeMaxFrameBytes {
		t.Fatalf("no limits in hello: welcome mcp_frame_bytes %d, want %d", got, EdgeMaxFrameBytes)
	}
	startResponder(ws, 10)
	if code, _ := forwardMCP(t, ts, "res_local", `{"x":"`+strings.Repeat("a", 100*1024)+`"}`); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("100 KB request to a 64 KB client: %d", code)
	}
	_ = ws.Close()

	// A client that asks for 1 MB gets the configured 256 KB, because it serves an mcp_server resource.
	ws, w = helloWith(t, ts, testCaps, `{"mcp_frame_bytes":1048576}`)
	if got := welcomeMCPLimit(t, w); got != limit {
		t.Fatalf("welcome mcp_frame_bytes %d, want %d", got, limit)
	}
	r := startResponder(ws, 200*1024)
	code, body := forwardMCP(t, ts, "res_local", `{"jsonrpc":"2.0","id":1,"method":"tools/list","pad":"`+strings.Repeat("a", 150*1024)+`"}`)
	if code != 200 || len(body) < 200*1024 {
		t.Fatalf("150 KB request, 200 KB answer: %d, %d bytes", code, len(body))
	}
	if req := <-r.requests; req["resource"] != "local" {
		t.Fatalf("request frame %v", req)
	}
	// An answer just over the limit fails the call with 502 at once and keeps the socket.
	r.set(limit, nil)
	start := time.Now()
	code, body = forwardMCP(t, ts, "res_local", `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
	if code != http.StatusBadGateway || !strings.Contains(body, "response_too_large") || time.Since(start) > 5*time.Second {
		t.Fatalf("answer over the limit: %d %s after %s", code, body, time.Since(start))
	}
	select {
	case f := <-r.frames:
		if f["type"] != "error" || f["code"] != "frame_too_large" {
			t.Fatalf("want frame_too_large, got %v", f)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no frame_too_large for the oversized mcp_response")
	}
	r.set(10, nil)
	if code, _ = forwardMCP(t, ts, "res_local", `{"jsonrpc":"2.0","id":3,"method":"ping"}`); code != 200 {
		t.Fatalf("the socket must survive an oversized answer: %d", code)
	}
	// Device frames stay at 64 KB on the same connection.
	big := fmt.Sprintf(`{"v":2,"type":"event","resource":"sensor","event":"tick","key":"k1","payload":{"pad":%q}}`, strings.Repeat("p", 70*1024))
	if err := r.write([]byte(big)); err != nil {
		t.Fatal(err)
	}
	select {
	case f := <-r.frames:
		if f["type"] != "error" || f["code"] != "frame_too_large" {
			t.Fatalf("70 KB event: want frame_too_large, got %v", f)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no frame_too_large for a 70 KB event")
	}
}

func TestEdgeMCPLimitStays64KBWithoutAnMCPServer(t *testing.T) {
	_, ts := newEdgeServerWith(t, newFakeEdgeBackend(), ServerConfig{})
	caps := `{"resources":[{"key":"sensor","resource_type":"device","events":{"tick":{}}}]}`
	_, w := helloWith(t, ts, caps, `{"mcp_frame_bytes":4194304}`)
	if got := welcomeMCPLimit(t, w); got != EdgeMaxFrameBytes {
		t.Fatalf("device-only endpoint: mcp_frame_bytes %d, want %d", got, EdgeMaxFrameBytes)
	}
	_, ts2 := newEdgeServerWith(t, newFakeEdgeBackend(), ServerConfig{})
	_, w = helloWith(t, ts2, testCaps, `{"mcp_frame_bytes":67108864}`)
	if got := welcomeMCPLimit(t, w); got != EdgeDefaultMCPFrameBytes {
		t.Fatalf("default limit: %d, want %d", got, EdgeDefaultMCPFrameBytes)
	}
}

func TestEdgeMCPConcurrencyCap(t *testing.T) {
	_, ts := newEdgeServerWith(t, newFakeEdgeBackend(), ServerConfig{EdgeMCPConcurrency: 2})
	ws, _ := helloWith(t, ts, testCaps, "")
	release := make(chan struct{})
	r := startResponder(ws, 10)
	r.set(10, release)

	type result struct{ code int }
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func(i int) {
			code, _ := forwardMCP(t, ts, "res_local", fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/list"}`, i))
			results <- result{code}
		}(i)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-r.requests:
		case <-time.After(3 * time.Second):
			t.Fatal("the first two calls did not reach the device")
		}
	}
	req, _ := http.NewRequest(http.MethodPost, ts.URL+MCPInstancePrefix+"res_local", strings.NewReader(`{"jsonrpc":"2.0","id":9,"method":"tools/list"}`))
	req.Header.Set(RelayTokenHeader, edgeTestRelayTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("third call in flight: %d (Retry-After %q), want 429", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	close(release)
	for i := 0; i < 2; i++ {
		if res := <-results; res.code != 200 {
			t.Fatalf("held call: %d", res.code)
		}
	}
	r.set(10, nil)
	if code, _ := forwardMCP(t, ts, "res_local", `{"jsonrpc":"2.0","id":10,"method":"tools/list"}`); code != 200 {
		t.Fatalf("slots must be released: %d", code)
	}
}

func TestEdgeWelcomePushRoute(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServerWith(t, b, ServerConfig{})
	post := func(path, token, body string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+path, strings.NewReader(body))
		if token != "" {
			req.Header.Set(RelayTokenHeader, token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, strings.TrimSpace(string(out))
	}
	welcome := `{"resources":[{"id":"res_relay1","key":"relay1","resource_type":"device","capabilities":{"commands":{"set_relay":{},"reboot":{"class":"final"}}}},
		{"id":"res_local","key":"local","resource_type":"mcp_server","capabilities":{"mcp_url":"http://127.0.0.1:8000/mcp"}}],
		"pending":{"relay1":["self_destruct"]},"limits":{"mcp_frame_bytes":999}}`

	if code, _ := post("/relay/edge/endpoints/ep_1/welcome", "", welcome); code != 401 {
		t.Fatalf("no relay token: %d", code)
	}
	if code, _ := post("/relay/edge/endpoints/ep_1/welcome", edgeTestKey, welcome); code != 401 {
		t.Fatalf("a device key is not the relay token: %d", code)
	}
	for name, body := range map[string]string{
		"not json":         `{"resources":`,
		"not an object":    `[1]`,
		"no resources":     `{"pending":{}}`,
		"resources object": `{"resources":{}}`,
		"resource no key":  `{"resources":[{"id":"res_x"}]}`,
		"wrong types":      `{"resources":[{"key":"a","capabilities":{"commands":[1]}}]}`,
	} {
		if code, _ := post("/relay/edge/endpoints/ep_1/welcome", edgeTestRelayTok, body); code != 400 {
			t.Errorf("%s: %d, want 400", name, code)
		}
	}
	if code, _ := post("/relay/edge/endpoints/ep_1/welcome", edgeTestRelayTok, `{"resources":[]}`+strings.Repeat(" ", EdgeMaxWelcomeBodyBytes)); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: %d", code)
	}
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/relay/edge/endpoints/ep_1/welcome", nil)
	req.Header.Set(RelayTokenHeader, edgeTestRelayTok)
	if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET: %v %v", resp, err)
	}

	// Not connected: 200, pushed false.
	code, body := post("/relay/edge/endpoints/ep_1/welcome", edgeTestRelayTok, welcome)
	if code != 200 || body != `{"endpoint_id":"ep_1","pushed":false}` {
		t.Fatalf("offline push: %d %s", code, body)
	}

	ws, _ := helloWith(t, ts, testCaps, `{"mcp_frame_bytes":1048576}`)
	code, body = post("/relay/edge/endpoints/ep_1/welcome", edgeTestRelayTok, welcome)
	if code != 200 || body != `{"endpoint_id":"ep_1","pushed":true}` {
		t.Fatalf("push: %d %s", code, body)
	}
	f := readFrame(t, ws)
	got, _ := json.Marshal(f)
	want := `{"accepted":{"local":[],"relay1":["reboot","set_relay"]},"endpoint_id":"ep_1","epoch":1,"generation":1,"limits":{"event_burst":50,"event_window":8,"events_per_s":10,"mcp_frame_bytes":1048576,"replay_burst":50,"replay_per_s":20},"pending":{"relay1":["self_destruct"]},"queued":0,"type":"welcome","v":2}`
	if string(got) != want {
		t.Fatalf("pushed welcome\n got %s\nwant %s (the body's limits are ignored; the hello's negotiated limit stays)", got, want)
	}
	// The pushed set is in force: reboot is now a command the relay sends; sensor is gone.
	res := make(chan EdgeCommandResult, 1)
	go func() {
		res <- srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{Epoch: srv.EdgeEpoch("ep_1"), ID: "c1", Resource: "relay1", Command: "reboot", Timeout: time.Second})
	}()
	if cmd := readFrame(t, ws); cmd["type"] != "command" || cmd["command"] != "reboot" {
		t.Fatalf("command frame %v", cmd)
	}
	sendJSON(t, ws, `{"v":2,"type":"ack","id":"c1","status":"done"}`)
	if r := <-res; r.Status != EdgeCommandDone {
		t.Fatalf("reboot after the push: %+v", r)
	}
	if r := srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{Epoch: srv.EdgeEpoch("ep_1"), Resource: "sensor", Command: "x"}); r.Code != "unknown_resource" {
		t.Fatalf("a resource the push removed: %+v", r)
	}
}

func TestServerConfigFromEnvReadsEdgeMCPLimits(t *testing.T) {
	t.Setenv("RELAY_EDGE_MCP_FRAME_BYTES", "1048576")
	t.Setenv("RELAY_EDGE_MCP_CONCURRENCY", "8")
	cfg := ServerConfigFromEnv()
	if cfg.EdgeMCPFrameBytes != 1048576 || cfg.EdgeMCPConcurrency != 8 {
		t.Fatalf("from env: %d %d", cfg.EdgeMCPFrameBytes, cfg.EdgeMCPConcurrency)
	}
	t.Setenv("RELAY_EDGE_MCP_FRAME_BYTES", "lots")
	t.Setenv("RELAY_EDGE_MCP_CONCURRENCY", "-1")
	cfg = ServerConfigFromEnv()
	if cfg.EdgeMCPFrameBytes != 0 || cfg.EdgeMCPConcurrency != 0 {
		t.Fatalf("invalid values must fall back to the defaults: %d %d", cfg.EdgeMCPFrameBytes, cfg.EdgeMCPConcurrency)
	}
	s := &Server{Config: ServerConfig{EdgeMCPFrameBytes: 10}}
	if s.edgeMCPFrameBytes() != EdgeMaxFrameBytes || s.edgeMCPConcurrency() != EdgeDefaultMCPConcurrency {
		t.Fatalf("clamping: %d %d", s.edgeMCPFrameBytes(), s.edgeMCPConcurrency())
	}
	s.Config.EdgeMCPFrameBytes = 1 << 30
	if s.edgeMCPFrameBytes() != EdgeMaxMCPFrameBytes {
		t.Fatalf("upper clamp: %d", s.edgeMCPFrameBytes())
	}
}
