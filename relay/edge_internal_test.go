package relay

// Tests of the Edge device route (edge.go, edge_conn.go): authentication, replace, every frame type, the limits,
// command outcomes, the close route and the MCP forward for an edge resource. They sit in package relay so they
// can shorten the ping, eviction and hello timings.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const (
	edgeTestKey      = "are_ep_1_secretsecret"
	edgeTestRelayTok = "edge-relay-token"
)

// fakeEdgeBackend accepts every announced resource, as control does for a first announcement.
type fakeEdgeBackend struct {
	mu           sync.Mutex
	keys         map[string]EdgeIdentity
	verifyErr    error
	verifyCalls  int
	announceErr  error
	pending      map[string][]string
	queued       int
	announced    []EdgeAnnouncement
	connectivity []EdgeConnectivity
	events       []EdgeEvent
	states       []EdgeState
	eventErr     error
}

func newFakeEdgeBackend() *fakeEdgeBackend {
	return &fakeEdgeBackend{keys: map[string]EdgeIdentity{
		edgeTestKey: {EndpointID: "ep_1", TenantID: "t1", ProjectID: "p1", Status: "active", CacheTTLSeconds: 60},
	}}
}

func (f *fakeEdgeBackend) Verify(ctx context.Context, key string) (EdgeIdentity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.verifyCalls++
	if f.verifyErr != nil {
		return EdgeIdentity{}, f.verifyErr
	}
	id, ok := f.keys[key]
	if !ok {
		return EdgeIdentity{}, ErrEdgeInvalidKey
	}
	return id, nil
}

type fakeDocResource struct {
	Key          string `json:"key"`
	ResourceType string `json:"resource_type"`
	Name         string `json:"name"`
	EdgeCapabilities
}

func (f *fakeEdgeBackend) Announce(ctx context.Context, ep EdgeEndpoint, a EdgeAnnouncement) (EdgeWelcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.announced = append(f.announced, a)
	if f.announceErr != nil {
		return EdgeWelcome{}, f.announceErr
	}
	var doc struct {
		Resources []fakeDocResource `json:"resources"`
	}
	if err := json.Unmarshal(a.Capabilities, &doc); err != nil {
		return EdgeWelcome{}, &EdgeRefusal{Code: "invalid_capabilities", Message: err.Error()}
	}
	w := EdgeWelcome{Pending: f.pending, Queued: f.queued}
	for _, r := range doc.Resources {
		w.Resources = append(w.Resources, EdgeResource{ID: "res_" + r.Key, Key: r.Key, ResourceType: r.ResourceType, Name: r.Name, Capabilities: r.EdgeCapabilities})
	}
	return w, nil
}

func (f *fakeEdgeBackend) Connectivity(ctx context.Context, ep EdgeEndpoint, c EdgeConnectivity) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connectivity = append(f.connectivity, c)
	return nil
}

func (f *fakeEdgeBackend) Event(ctx context.Context, ep EdgeEndpoint, ev EdgeEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.eventErr != nil {
		return f.eventErr
	}
	f.events = append(f.events, ev)
	return nil
}

func (f *fakeEdgeBackend) State(ctx context.Context, ep EdgeEndpoint, st EdgeState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.states = append(f.states, st)
	return nil
}

func (f *fakeEdgeBackend) snapshot() (conn []EdgeConnectivity, events []EdgeEvent, states []EdgeState, verifies int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]EdgeConnectivity(nil), f.connectivity...), append([]EdgeEvent(nil), f.events...), append([]EdgeState(nil), f.states...), f.verifyCalls
}

func newEdgeServer(t *testing.T, b EdgeBackend) (*Server, *httptest.Server) {
	t.Helper()
	srv := &Server{Hub: NewHub(), Config: ServerConfig{AuthToken: edgeTestRelayTok, EdgeBackend: b}}
	srv.edgePing = time.Hour
	m := http.NewServeMux()
	srv.RegisterRoutes(m)
	ts := httptest.NewServer(m)
	t.Cleanup(ts.Close)
	return srv, ts
}

func edgeURL(ts *httptest.Server, query string) string {
	return "ws" + strings.TrimPrefix(ts.URL, "http") + EdgeConnectPath + query
}

func dialEdge(t *testing.T, ts *httptest.Server, key string) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	h := http.Header{}
	if key != "" {
		h.Set("Authorization", "Bearer "+key)
	}
	ws, resp, err := websocket.DefaultDialer.Dial(edgeURL(ts, ""), h)
	if ws != nil {
		t.Cleanup(func() { _ = ws.Close() })
	}
	return ws, resp, err
}

const testCaps = `{"resources":[
 {"key":"relay1","resource_type":"device","name":"Switch",
  "commands":{"set_relay":{"class":"undoable","input_schema":{"type":"object","properties":{"on":{"type":"boolean"}},"required":["on"]}}},
  "events":{"button_pressed":{"payload_schema":{"type":"object","properties":{"count":{"type":"integer"}}}},"any_event":{}},
  "state_schema":{"type":"object","properties":{"relay":{"type":"boolean"}},"required":["relay"]}},
 {"key":"sensor","resource_type":"device","events":{"tick":{}}},
 {"key":"local","resource_type":"mcp_server","mcp_url":"http://127.0.0.1:8000/mcp"}]}`

func sendJSON(t *testing.T, ws *websocket.Conn, v any) {
	t.Helper()
	var b []byte
	switch x := v.(type) {
	case string:
		b = []byte(x)
	default:
		var err error
		if b, err = json.Marshal(v); err != nil {
			t.Fatal(err)
		}
	}
	if err := ws.WriteMessage(websocket.TextMessage, b); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// readFrame reads the next frame that is not a ping.
func readFrame(t *testing.T, ws *websocket.Conn) map[string]any {
	t.Helper()
	for {
		_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, data, err := ws.ReadMessage()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(data, &m); err != nil {
			t.Fatalf("frame %s: %v", data, err)
		}
		if m["type"] == "ping" {
			continue
		}
		return m
	}
}

func expectError(t *testing.T, ws *websocket.Conn, code string) map[string]any {
	t.Helper()
	f := readFrame(t, ws)
	if f["type"] != "error" || f["code"] != code || f["v"] != float64(1) {
		t.Fatalf("want error %s, got %v", code, f)
	}
	return f
}

// connectReady dials, sends hello and reads welcome.
func connectReady(t *testing.T, ts *httptest.Server) (*websocket.Conn, map[string]any) {
	t.Helper()
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	sendJSON(t, ws, `{"v":1,"type":"hello","fw":"test-1.0","capabilities":`+testCaps+`}`)
	w := readFrame(t, ws)
	if w["type"] != "welcome" {
		t.Fatalf("want welcome, got %v", w)
	}
	return ws, w
}

func edgeWaitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func expectClosed(t *testing.T, ws *websocket.Conn) {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, _, err := ws.ReadMessage()
		if err != nil {
			var ne interface{ Timeout() bool }
			if errors.As(err, &ne) && ne.Timeout() {
				t.Fatalf("socket still open")
			}
			return
		}
	}
}

// ---------------------------------------------------------------------------------------------------------------

func TestEdgeConnectAuth(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)

	cases := []struct {
		name   string
		header string
		query  string
		want   int
	}{
		{"no credential", "", "", 401},
		{"key in the query string only", "", "?key=" + edgeTestKey + "&token=" + edgeTestKey + "&access_token=" + edgeTestKey, 401},
		{"relay token is not a device key", "Bearer " + edgeTestRelayTok, "", 401},
		{"unknown key", "Bearer are_ep_1_wrong", "", 401},
		{"not a bearer", "Basic " + edgeTestKey, "", 401},
	}
	for _, c := range cases {
		h := http.Header{}
		if c.header != "" {
			h.Set("Authorization", c.header)
		}
		_, resp, err := websocket.DefaultDialer.Dial(edgeURL(ts, c.query), h)
		if err == nil || resp == nil || resp.StatusCode != c.want {
			t.Errorf("%s: want %d, got resp=%v err=%v", c.name, c.want, resp, err)
		}
	}
	if _, _, _, n := b.snapshot(); n != 1 {
		t.Fatalf("only the unknown are_ key reaches Verify; Verify called %d times", n)
	}

	ws, resp, err := dialEdge(t, ts, edgeTestKey)
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("valid key: %v %v", resp, err)
	}
	_ = ws.Close()
}

func TestEdgeConnectBackendDownFailsClosed(t *testing.T) {
	b := newFakeEdgeBackend()
	b.verifyErr = errors.New("control unreachable")
	_, ts := newEdgeServer(t, b)
	_, resp, err := dialEdge(t, ts, edgeTestKey)
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("want 503, got %v %v", resp, err)
	}

	// No backend at all: 503 as well.
	_, ts2 := newEdgeServer(t, nil)
	_, resp, err = dialEdge(t, ts2, edgeTestKey)
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("no backend: want 503, got %v %v", resp, err)
	}
}

func TestEdgeVerifyCacheBoundAndRevoke(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)

	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	_ = ws.Close()
	ws, _, err = dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	_ = ws.Close()
	if _, _, _, n := b.snapshot(); n != 1 {
		t.Fatalf("second connect within the cache window should not verify again; Verify called %d times", n)
	}

	// The cache never trusts a yes for longer than 60 s, whatever the backend says.
	tbl := srv.edgeTable()
	now := time.Now()
	tbl.remember("are_long", EdgeIdentity{EndpointID: "ep_x", TenantID: "t", CacheTTLSeconds: 3600}, now)
	tbl.cacheMu.Lock()
	exp := tbl.cache[edgeKeyHash("are_long")].expires
	tbl.cacheMu.Unlock()
	if exp.Sub(now) > EdgeVerifyCacheMaxTTL {
		t.Fatalf("cache entry lives %s, more than 60 s", exp.Sub(now))
	}
	if _, ok := tbl.cached("are_long", now.Add(61*time.Second)); ok {
		t.Fatal("cache answered after 61 s")
	}
	// A shorter TTL from the backend wins.
	tbl.remember("are_short", EdgeIdentity{EndpointID: "ep_y", TenantID: "t", CacheTTLSeconds: 5}, now)
	if _, ok := tbl.cached("are_short", now.Add(6*time.Second)); ok {
		t.Fatal("cache ignored the backend's shorter TTL")
	}

	// Revoked: the backend now refuses the key; the close route forgets the cached yes at once.
	b.mu.Lock()
	delete(b.keys, edgeTestKey)
	b.mu.Unlock()
	if ws, _, err := dialEdge(t, ts, edgeTestKey); err != nil {
		t.Fatalf("within the cache window the old yes still holds (bounded at 60 s): %v", err)
	} else {
		_ = ws.Close()
	}
	srv.CloseEdgeEndpoint("ep_1", EdgeCloseRevoked)
	_, resp, err := dialEdge(t, ts, edgeTestKey)
	if err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked key after close: want 401, got %v %v", resp, err)
	}
}

func TestEdgeHelloWelcomeAndConnectivity(t *testing.T) {
	b := newFakeEdgeBackend()
	b.pending = map[string][]string{"relay1": {"reboot"}}
	srv, ts := newEdgeServer(t, b)
	ws, w := connectReady(t, ts)

	got, _ := json.Marshal(w)
	want := `{"accepted":{"local":[],"relay1":["set_relay"],"sensor":[]},"endpoint_id":"ep_1","limits":{"mcp_frame_bytes":65536},"pending":{"relay1":["reboot"]},"queued":0,"type":"welcome","v":1}`
	if string(got) != want {
		t.Fatalf("welcome\n got %s\nwant %s", got, want)
	}
	b.mu.Lock()
	a := b.announced[0]
	b.mu.Unlock()
	if a.FirmwareVersion != "test-1.0" || !bytes.Contains(a.Capabilities, []byte(`"set_relay"`)) {
		t.Fatalf("announce got %+v", a)
	}
	edgeWaitFor(t, "online", func() bool { c, _, _, _ := b.snapshot(); return len(c) == 1 })
	c, _, _, _ := b.snapshot()
	if c[0].Status != EdgeOnline || c[0].FirmwareVersion != "test-1.0" {
		t.Fatalf("connectivity %+v", c[0])
	}
	if !srv.EdgeConnected("ep_1") {
		t.Fatal("EdgeConnected false after welcome")
	}

	_ = ws.Close()
	edgeWaitFor(t, "offline", func() bool { c, _, _, _ := b.snapshot(); return len(c) == 2 })
	c, _, _, _ = b.snapshot()
	if c[1].Status != EdgeOffline || c[1].Reason != "disconnect" {
		t.Fatalf("connectivity %+v", c[1])
	}
	if srv.EdgeConnected("ep_1") {
		t.Fatal("still connected after close")
	}
}

func TestEdgeHelloRefusedAndBackendDown(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)

	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	sendJSON(t, ws, `{"v":1,"type":"hello","fw":"x","capabilities":"nope"}`)
	expectError(t, ws, "invalid_hello")
	sendJSON(t, ws, `{"v":1,"type":"hello","fw":"x","capabilities":{"resources":[{"key":"a","bogus":1}]}}`)
	b.mu.Lock()
	b.announceErr = &EdgeRefusal{Code: "invalid_capabilities", Message: "resources[0].bogus: unknown field"}
	b.mu.Unlock()
	expectError(t, ws, "invalid_capabilities")

	b.mu.Lock()
	b.announceErr = errors.New("control down")
	b.mu.Unlock()
	sendJSON(t, ws, `{"v":1,"type":"hello","fw":"x","capabilities":`+testCaps+`}`)
	expectError(t, ws, "unavailable")
	expectClosed(t, ws)
	if c, _, _, _ := b.snapshot(); len(c) != 0 {
		t.Fatalf("no welcome, so no connectivity: %+v", c)
	}
}

func TestEdgeHelloTimeout(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	srv.edgeHelloWait = 200 * time.Millisecond
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	expectError(t, ws, "hello_timeout")
	expectClosed(t, ws)
}

func TestEdgePingPongAndEviction(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	srv.edgePing = 100 * time.Millisecond
	srv.edgeStale = 600 * time.Millisecond
	ws, _ := connectReady(t, ts)

	_ = ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, data, err := ws.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != `{"v":1,"type":"ping","id":"p1"}` {
		t.Fatalf("ping frame %s", data)
	}
	// The device may ping too; it gets a pong with the same id.
	sendJSON(t, ws, `{"v":1,"type":"ping","id":"d1"}`)
	for {
		_ = ws.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, data, err := ws.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), `"pong"`) {
			if string(data) != `{"v":1,"type":"pong","id":"d1"}` {
				t.Fatalf("pong frame %s", data)
			}
			break
		}
	}
	// Silence: evicted after the stale window, reported offline with heartbeat_timeout.
	edgeWaitFor(t, "eviction", func() bool {
		c, _, _, _ := b.snapshot()
		return len(c) == 2 && c[1].Status == EdgeOffline && c[1].Reason == "heartbeat_timeout"
	})
}

func TestEdgeRefusedFrames(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	// before welcome
	sendJSON(t, ws, `{"v":1,"type":"event","resource":"relay1","event":"any_event","key":"k"}`)
	expectError(t, ws, "not_ready")
	sendJSON(t, ws, `{"v":1,"type":"state","resource":"relay1","state":{"relay":true}}`)
	expectError(t, ws, "not_ready")

	sendJSON(t, ws, `{"v":1,"type":"hello","fw":"t","capabilities":`+testCaps+`}`)
	if f := readFrame(t, ws); f["type"] != "welcome" {
		t.Fatalf("want welcome, got %v", f)
	}

	sendJSON(t, ws, `{"v":1,"type":"reboot_now","id":"x1"}`)
	if f := expectError(t, ws, "unknown_type"); f["id"] != "x1" {
		t.Fatalf("error should carry the frame's id: %v", f)
	}
	sendJSON(t, ws, `{"v":2,"type":"event"}`)
	expectError(t, ws, "unsupported_version")
	sendJSON(t, ws, `{"type":"event"}`)
	expectError(t, ws, "unsupported_version")
	sendJSON(t, ws, `not json`)
	expectError(t, ws, "invalid_json")
	sendJSON(t, ws, `[1,2,3]`)
	expectError(t, ws, "invalid_json")
	sendJSON(t, ws, `{"v":1,"type":"event","resource":"relay1","event":"any_event","key":"deep","payload":`+strings.Repeat(`{"a":`, 40)+`1`+strings.Repeat(`}`, 40)+`}`)
	expectError(t, ws, "json_too_deep")
	// exactly 32 levels is fine (the frame object is level 1)
	sendJSON(t, ws, `{"v":1,"type":"event","resource":"relay1","event":"any_event","key":"ok32","payload":`+strings.Repeat(`{"a":`, 30)+`1`+strings.Repeat(`}`, 30)+`}`)
	big := `{"v":1,"type":"event","resource":"relay1","event":"any_event","key":"big","payload":{"x":"` + strings.Repeat("a", EdgeMaxFrameBytes) + `"}}`
	sendJSON(t, ws, big)
	expectError(t, ws, "frame_too_large")
	if err := ws.WriteMessage(websocket.BinaryMessage, []byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	expectError(t, ws, "unsupported_frame")
	sendJSON(t, ws, `{"v":1,"type":"ack","status":"done"}`)
	expectError(t, ws, "invalid_ack")
	sendJSON(t, ws, `{"v":1,"type":"ack","id":"c","status":"maybe"}`)
	expectError(t, ws, "invalid_ack")
	sendJSON(t, ws, `{"v":1,"type":"hello","fw":7,"capabilities":{}}`)
	expectError(t, ws, "invalid_hello")
	// the socket survived all of that
	sendJSON(t, ws, `{"v":1,"type":"ping","id":"alive"}`)
	if f := readFrame(t, ws); f["type"] != "pong" {
		t.Fatalf("socket should still work: %v", f)
	}
	edgeWaitFor(t, "the 32-level event", func() bool { _, e, _, _ := b.snapshot(); return len(e) == 1 && e[0].Key == "ok32" })
}

func TestEdgeEvents(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts)

	sendJSON(t, ws, `{"v":1,"type":"event","resource":"relay1","event":"button_pressed","key":"press-42","payload":{"count":3}}`)
	sendJSON(t, ws, `{"v":1,"type":"event","resource":"sensor","event":"tick"}`)
	edgeWaitFor(t, "two events", func() bool { _, e, _, _ := b.snapshot(); return len(e) == 2 })
	_, ev, _, _ := b.snapshot()
	if ev[0].EventKey != "ep_1:press-42" || ev[0].Key != "press-42" || ev[0].ResourceID != "res_relay1" || ev[0].Event != "button_pressed" || string(ev[0].Payload) != `{"count":3}` {
		t.Fatalf("event %+v", ev[0])
	}
	if !strings.HasPrefix(ev[1].EventKey, "ep_1:relay-") || ev[1].Key != "" || string(ev[1].Payload) != `{}` {
		t.Fatalf("keyless event %+v", ev[1])
	}

	sendJSON(t, ws, `{"v":1,"type":"event","resource":"other","event":"tick","key":"a"}`)
	expectError(t, ws, "unknown_resource")
	sendJSON(t, ws, `{"v":1,"type":"event","resource":"relay1","event":"exploded","key":"b"}`)
	expectError(t, ws, "unknown_event")
	sendJSON(t, ws, `{"v":1,"type":"event","resource":"relay1","event":"button_pressed","key":"c","payload":{"count":"three"}}`)
	expectError(t, ws, "invalid_payload")
	sendJSON(t, ws, `{"v":1,"type":"event","resource":"relay1","event":"button_pressed","key":5}`)
	expectError(t, ws, "invalid_event")

	// The backend refuses or fails: the device hears about it.
	b.mu.Lock()
	b.eventErr = &EdgeRefusal{Code: "duplicate", Message: "seen"}
	b.mu.Unlock()
	sendJSON(t, ws, `{"v":1,"type":"event","resource":"sensor","event":"tick","key":"d"}`)
	expectError(t, ws, "duplicate")
	b.mu.Lock()
	b.eventErr = errors.New("control down")
	b.mu.Unlock()
	sendJSON(t, ws, `{"v":1,"type":"event","resource":"sensor","event":"tick","key":"e"}`)
	expectError(t, ws, "unavailable")
}

func TestEdgeEventRateLimit(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts)

	// 60 events at once: the burst of 50 passes, the rest are refused.
	for i := 0; i < 60; i++ {
		sendJSON(t, ws, map[string]any{"v": 1, "type": "event", "resource": "sensor", "event": "tick", "key": "k" + string(rune('A'+i))})
	}
	refused := 0
	for refused < 9 {
		f := readFrame(t, ws)
		if f["type"] == "error" && f["code"] == "rate_limited" {
			refused++
		}
	}
	edgeWaitFor(t, "accepted events", func() bool { _, e, _, _ := b.snapshot(); return len(e) >= 50 })
	_, e, _, _ := b.snapshot()
	if len(e) > 51 {
		t.Fatalf("%d events accepted from a burst of 60; the burst is 50", len(e))
	}
}

func TestEdgeState(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts)

	sendJSON(t, ws, `{"v":1,"type":"state","resource":"relay1","state":{"relay":true}}`)
	edgeWaitFor(t, "state", func() bool { _, _, s, _ := b.snapshot(); return len(s) == 1 })
	_, _, st, _ := b.snapshot()
	if st[0].ResourceID != "res_relay1" || string(st[0].State) != `{"relay":true}` {
		t.Fatalf("state %+v", st[0])
	}
	sendJSON(t, ws, `{"v":1,"type":"state","resource":"relay1","state":{"relay":false}}`)
	expectError(t, ws, "rate_limited")
	sendJSON(t, ws, `{"v":1,"type":"state","resource":"sensor","state":{"x":1}}`)
	expectError(t, ws, "invalid_state") // sensor declares no state_schema
	sendJSON(t, ws, `{"v":1,"type":"state","resource":"ghost","state":{}}`)
	expectError(t, ws, "unknown_resource")
	time.Sleep(EdgeStateInterval)
	sendJSON(t, ws, `{"v":1,"type":"state","resource":"relay1","state":{"relay":"yes"}}`)
	expectError(t, ws, "invalid_state")
}

// deviceLoop answers commands the way the test says, on its own goroutine.
func deviceLoop(ws *websocket.Conn, answer func(cmd map[string]any) any, frames chan<- map[string]any) {
	go func() {
		for {
			_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
			_, data, err := ws.ReadMessage()
			if err != nil {
				if frames != nil {
					close(frames)
				}
				return
			}
			var m map[string]any
			_ = json.Unmarshal(data, &m)
			if frames != nil {
				select {
				case frames <- m:
				default:
				}
			}
			if m["type"] == "command" {
				if a := answer(m); a != nil {
					b, _ := json.Marshal(a)
					_ = ws.WriteMessage(websocket.TextMessage, b)
				}
			}
		}
	}()
}

func TestEdgeCommands(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)

	if r := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay"}); r.Status != EdgeCommandNotConnected {
		t.Fatalf("no connection: %+v", r)
	}
	// connected but no welcome yet: not_connected too
	pre, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	if r := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay"}); r.Status != EdgeCommandNotConnected {
		t.Fatalf("before welcome: %+v", r)
	}
	_ = pre.Close()

	ws, _ := connectReady(t, ts)
	frames := make(chan map[string]any, 64)
	deviceLoop(ws, func(cmd map[string]any) any {
		args, _ := cmd["args"].(map[string]any)
		switch {
		case args["mode"] == "fail":
			return map[string]any{"v": 1, "type": "ack", "id": cmd["id"], "status": "failed", "error": "relay stuck"}
		case args["mode"] == "silent":
			return nil
		case args["mode"] == "errorframe":
			return map[string]any{"v": 1, "type": "error", "id": cmd["id"], "code": "unknown_command", "message": "no such command"}
		case args["mode"] == "drop":
			_ = ws.Close()
			return nil
		}
		return map[string]any{"v": 1, "type": "ack", "id": cmd["id"], "status": "done", "result": map[string]any{"relay": args["on"]}}
	}, frames)

	r := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{ID: "cmd_1", ResourceID: "res_relay1", Command: "set_relay", Args: json.RawMessage(`{"on":true}`)})
	if r.Status != EdgeCommandDone || string(r.Result) != `{"relay":true}` || r.ID != "cmd_1" {
		t.Fatalf("done: %+v", r)
	}
	var cmdFrame map[string]any
	for f := range frames {
		if f["type"] == "command" {
			cmdFrame = f
			break
		}
	}
	got, _ := json.Marshal(cmdFrame)
	if string(got) != `{"args":{"on":true},"command":"set_relay","id":"cmd_1","resource":"relay1","ttl_ms":10000,"type":"command","v":1}` {
		t.Fatalf("command frame %s", got)
	}

	r = srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"mode":"fail"}`), Timeout: 2 * time.Minute})
	if r.Status != EdgeCommandFailed || r.Error != "relay stuck" || !strings.HasPrefix(r.ID, "cmd_") {
		t.Fatalf("failed: %+v", r)
	}
	for f := range frames {
		if f["type"] == "command" {
			if f["ttl_ms"] != float64(60000) {
				t.Fatalf("a 2 minute timeout is capped at 60 s: ttl_ms %v", f["ttl_ms"])
			}
			break
		}
	}

	r = srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"mode":"errorframe"}`)})
	if r.Status != EdgeCommandFailed || r.Code != "unknown_command" {
		t.Fatalf("error frame: %+v", r)
	}

	start := time.Now()
	r = srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"mode":"silent"}`), Timeout: 200 * time.Millisecond})
	if r.Status != EdgeCommandUnknown || time.Since(start) > 2*time.Second {
		t.Fatalf("silent: %+v after %s", r, time.Since(start))
	}

	// checks before sending: nothing goes out
	if r := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Resource: "relay1", Command: "self_destruct"}); r.Status != EdgeCommandFailed || r.Code != "unknown_command" {
		t.Fatalf("unaccepted command: %+v", r)
	}
	if r := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{ResourceID: "res_other", Command: "set_relay"}); r.Status != EdgeCommandFailed || r.Code != "unknown_resource" {
		t.Fatalf("unknown resource: %+v", r)
	}
	if r := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"x":"` + strings.Repeat("a", EdgeMaxFrameBytes) + `"}`)}); r.Code != "frame_too_large" {
		t.Fatalf("oversized command: %+v", r)
	}

	// the socket drops after the command went out: unknown, at once
	start = time.Now()
	r = srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"mode":"drop"}`), Timeout: 30 * time.Second})
	if r.Status != EdgeCommandUnknown || time.Since(start) > 3*time.Second {
		t.Fatalf("dropped: %+v after %s", r, time.Since(start))
	}
	edgeWaitFor(t, "disconnect", func() bool { return !srv.EdgeConnected("ep_1") })
	if r := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay"}); r.Status != EdgeCommandNotConnected {
		t.Fatalf("after drop: %+v", r)
	}
}

func TestEdgeReplace(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	first, _ := connectReady(t, ts)
	edgeWaitFor(t, "online", func() bool { c, _, _, _ := b.snapshot(); return len(c) == 1 })

	second, _ := connectReady(t, ts)
	f := readFrame(t, first)
	if got, _ := json.Marshal(f); string(got) != `{"reason":"replaced","type":"close","v":1}` {
		t.Fatalf("first session got %s", got)
	}
	expectClosed(t, first)

	deviceLoop(second, func(cmd map[string]any) any {
		return map[string]any{"v": 1, "type": "ack", "id": cmd["id"], "status": "done"}
	}, nil)
	if r := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"on":false}`)}); r.Status != EdgeCommandDone {
		t.Fatalf("command after replace: %+v", r)
	}
	time.Sleep(100 * time.Millisecond)
	c, _, _, _ := b.snapshot()
	for _, x := range c {
		if x.Status == EdgeOffline {
			t.Fatalf("a replaced session must not report offline: %+v", c)
		}
	}
	if len(c) != 2 || c[1].Status != EdgeOnline {
		t.Fatalf("the new session reports online (with its firmware) and nothing else: %+v", c)
	}
}

func TestEdgeCloseRoute(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts)
	edgeWaitFor(t, "online", func() bool { c, _, _, _ := b.snapshot(); return len(c) == 1 })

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
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, strings.TrimSpace(string(b))
	}
	if code, _ := post("/relay/edge/endpoints/ep_1/close", "", `{"reason":"revoked"}`); code != 401 {
		t.Fatalf("no relay token: %d", code)
	}
	if code, _ := post("/relay/edge/endpoints/ep_1/close", "wrong", `{"reason":"revoked"}`); code != 401 {
		t.Fatalf("wrong relay token: %d", code)
	}
	// a device key is not the relay token
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/relay/edge/endpoints/ep_1/close", strings.NewReader(`{"reason":"revoked"}`))
	req.Header.Set("Authorization", "Bearer "+edgeTestKey)
	if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != 401 {
		t.Fatalf("device key on the close route: %v %v", resp, err)
	}
	if code, _ := post("/relay/edge/endpoints/ep_1/close", edgeTestRelayTok, `{"reason":"replaced"}`); code != 400 {
		t.Fatalf("bad reason: %d", code)
	}
	if code, _ := post("/relay/edge/endpoints/ep_1/explode", edgeTestRelayTok, `{}`); code != 404 {
		t.Fatalf("unknown action: %d", code)
	}
	code, body := post("/relay/edge/endpoints/ep_1/close", edgeTestRelayTok, `{"reason":"revoked"}`)
	if code != 200 || body != `{"closed":true,"endpoint_id":"ep_1"}` {
		t.Fatalf("close: %d %s", code, body)
	}
	f := readFrame(t, ws)
	if got, _ := json.Marshal(f); string(got) != `{"reason":"revoked","type":"close","v":1}` {
		t.Fatalf("device got %s", got)
	}
	_ = ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err := ws.ReadMessage()
	var ce *websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != websocket.CloseNormalClosure || ce.Text != "revoked" {
		t.Fatalf("want a WebSocket close 1000 revoked, got %v", err)
	}
	edgeWaitFor(t, "offline revoked", func() bool {
		c, _, _, _ := b.snapshot()
		return len(c) == 2 && c[1].Status == EdgeOffline && c[1].Reason == "revoked"
	})
	code, body = post("/relay/edge/endpoints/ep_1/close", edgeTestRelayTok, `{"reason":"rotated"}`)
	if code != 200 || body != `{"closed":false,"endpoint_id":"ep_1"}` {
		t.Fatalf("close when not connected: %d %s", code, body)
	}
}

func TestEdgeMCPForward(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)

	forward := func(id, body string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+MCPInstancePrefix+id, strings.NewReader(body))
		req.Header.Set(RelayTokenHeader, edgeTestRelayTok)
		req.Header.Set("Authorization", "Bearer user-run-token")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, strings.TrimSpace(string(out))
	}
	if code, _ := forward("res_local", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); code != 503 {
		t.Fatalf("offline endpoint: want 503, got %d", code)
	}

	ws, _ := connectReady(t, ts)
	got := make(chan map[string]any, 1)
	go func() {
		for {
			_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, data, err := ws.ReadMessage()
			if err != nil {
				return
			}
			var m map[string]any
			_ = json.Unmarshal(data, &m)
			if m["type"] != "mcp_request" {
				continue
			}
			got <- m
			resp, _ := json.Marshal(map[string]any{"v": 1, "type": "mcp_response", "id": m["id"], "status": 201, "body": map[string]any{"jsonrpc": "2.0", "id": 1, "result": map[string]any{"tools": []any{}}}})
			_ = ws.WriteMessage(websocket.TextMessage, resp)
		}
	}()
	code, body := forward("res_local", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if code != 201 || body != `{"id":1,"jsonrpc":"2.0","result":{"tools":[]}}` {
		t.Fatalf("forward: %d %s", code, body)
	}
	m := <-got
	if m["v"] != float64(1) || m["resource"] != "local" || m["headers"] != nil {
		t.Fatalf("mcp_request frame %v", m)
	}
	if bb, _ := json.Marshal(m["body"]); string(bb) != `{"id":1,"jsonrpc":"2.0","method":"tools/list"}` {
		t.Fatalf("body %s", bb)
	}
	// A device resource is not an MCP server.
	if code, _ := forward("res_relay1", `{}`); code != 503 {
		t.Fatalf("device resource: want 503, got %d", code)
	}
	if code, _ := forward("res_local", `not json`); code != 400 {
		t.Fatalf("non-JSON body: want 400, got %d", code)
	}
	if code, _ := forward("res_local", `{"x":"`+strings.Repeat("a", EdgeMaxFrameBytes)+`"}`); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: want 413, got %d", code)
	}
}

// A self-hosted instance on the same forward route behaves exactly as before: same frame (no v, no resource,
// headers with the caller's Authorization and the instance id), same answer.
func TestEdgeMCPForwardClassicInstanceUnchanged(t *testing.T) {
	_, ts := newEdgeServer(t, newFakeEdgeBackend())
	h := http.Header{}
	h.Set("Authorization", "Bearer "+edgeTestRelayTok)
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http")+MCPConnectPath+"?instance_id=inst-1&tenant_id=t1", h)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	if f := readFrame(t, ws); f["type"] != "mcp_connected" {
		t.Fatalf("first frame %v", f)
	}
	frames := make(chan map[string]any, 1)
	go func() {
		_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, data, err := ws.ReadMessage()
		if err != nil {
			return
		}
		var m map[string]any
		_ = json.Unmarshal(data, &m)
		frames <- m
		resp, _ := json.Marshal(map[string]any{"type": "mcp_response", "id": m["id"], "body": map[string]any{"ok": true}})
		_ = ws.WriteMessage(websocket.TextMessage, resp)
	}()
	req, _ := http.NewRequest(http.MethodPost, ts.URL+MCPInstancePrefix+"inst-1", strings.NewReader(`{"jsonrpc":"2.0","id":1}`))
	req.Header.Set(RelayTokenHeader, edgeTestRelayTok)
	req.Header.Set("Authorization", "Bearer caller-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	out, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || strings.TrimSpace(string(out)) != `{"ok":true}` {
		t.Fatalf("classic forward: %d %s", resp.StatusCode, out)
	}
	m := <-frames
	delete(m, "id")
	got, _ := json.Marshal(m)
	if string(got) != `{"body":{"id":1,"jsonrpc":"2.0"},"headers":{"authorization":"Bearer caller-token","x-mcp-instance-id":"inst-1"},"type":"mcp_request"}` {
		t.Fatalf("classic frame changed: %s", got)
	}

	// Without the relay token the forward route still refuses, edge resource or not.
	req, _ = http.NewRequest(http.MethodPost, ts.URL+MCPInstancePrefix+"res_local", strings.NewReader(`{}`))
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 401 {
		t.Fatalf("forward without relay token: %v %v", resp, err)
	}
}

func TestEdgePushWelcomeAndShutdown(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts)
	ok := srv.PushEdgeWelcome("ep_1", EdgeWelcome{Resources: []EdgeResource{{ID: "res_relay1", Key: "relay1", ResourceType: "device",
		Capabilities: EdgeCapabilities{Commands: map[string]EdgeCommandSpec{"set_relay": {}, "reboot": {}}}}}})
	if !ok {
		t.Fatal("push welcome failed")
	}
	f := readFrame(t, ws)
	if got, _ := json.Marshal(f); string(got) != `{"accepted":{"relay1":["reboot","set_relay"]},"endpoint_id":"ep_1","limits":{"mcp_frame_bytes":65536},"pending":{},"queued":0,"type":"welcome","v":1}` {
		t.Fatalf("pushed welcome %s", got)
	}
	srv.CloseAllEdge(EdgeCloseServerShutdown)
	f = readFrame(t, ws)
	if f["type"] != "close" || f["reason"] != "server_shutdown" {
		t.Fatalf("shutdown frame %v", f)
	}
	expectClosed(t, ws)
}
