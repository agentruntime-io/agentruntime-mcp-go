package relay

// Regression tests for the relay robustness fixes of 2026-12-10: reconnect race, serialised socket writes,
// heartbeat eviction closing the socket, connector status passthrough and fast failure of pending requests.
// They sit in package relay so they can drive the heartbeat (pingAll, sweepStale) directly.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const robustTok = "robustness-token"

type controlRecorder struct {
	mu           sync.Mutex
	connected    int
	disconnected []string // reasons
}

func (r *controlRecorder) counts() (int, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.connected, append([]string(nil), r.disconnected...)
}

func newControlRecorder(t *testing.T) (*controlRecorder, *ControlCallback) {
	t.Helper()
	rec := &controlRecorder{}
	m := http.NewServeMux()
	m.HandleFunc("/internal/mcp/relay/instance-connected", func(w http.ResponseWriter, r *http.Request) {
		rec.mu.Lock()
		rec.connected++
		rec.mu.Unlock()
	})
	m.HandleFunc("/internal/mcp/relay/instance-disconnected", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		rec.mu.Lock()
		rec.disconnected = append(rec.disconnected, body["reason"])
		rec.mu.Unlock()
	})
	ts := httptest.NewServer(m)
	t.Cleanup(ts.Close)
	return rec, NewControlCallback(ts.URL, "")
}

func newRobustServer(t *testing.T, cc *ControlCallback) (*Server, *httptest.Server) {
	t.Helper()
	srv := &Server{Hub: NewHub(), Config: ServerConfig{
		AuthToken:       robustTok,
		PublicBaseURL:   "https://relay.test",
		ControlCallback: cc,
	}}
	m := http.NewServeMux()
	srv.RegisterRoutes(m)
	ts := httptest.NewServer(m)
	t.Cleanup(ts.Close)
	return srv, ts
}

// dial opens a relay socket and reads the server's first frame, which it sends only after registering the session.
func dial(t *testing.T, ts *httptest.Server, pathAndQuery, wantFirst string) *websocket.Conn {
	t.Helper()
	header := http.Header{}
	header.Set("Authorization", "Bearer "+robustTok)
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http")+pathAndQuery, header)
	if err != nil {
		t.Fatalf("dial %s: %v", pathAndQuery, err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, msg, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("first frame: %v", err)
	}
	_ = ws.SetReadDeadline(time.Time{})
	if !strings.Contains(string(msg), wantFirst) {
		t.Fatalf("first frame %s, want %s", msg, wantFirst)
	}
	return ws
}

func dialMCP(t *testing.T, ts *httptest.Server, instanceID string) *websocket.Conn {
	return dial(t, ts, MCPConnectPath+"?instance_id="+instanceID+"&tenant_id=t1", "mcp_connected")
}

type mcpRequestFrame struct {
	Type string          `json:"type"`
	ID   string          `json:"id"`
	Body json.RawMessage `json:"body"`
}

// answerMCP plays the connector: it reads ws until it closes and sends reply's frame for each mcp_request (none
// when reply returns nil). All client-side writes happen on this one goroutine.
func answerMCP(ws *websocket.Conn, reply func(req mcpRequestFrame) map[string]any) {
	go func() {
		for {
			_, msg, err := ws.ReadMessage()
			if err != nil {
				return
			}
			var f mcpRequestFrame
			if json.Unmarshal(msg, &f) != nil || f.Type != "mcp_request" {
				continue
			}
			if out := reply(f); out != nil {
				if ws.WriteMessage(websocket.TextMessage, mustJSON(out)) != nil {
					return
				}
			}
		}
	}()
}

func okReply(req mcpRequestFrame) map[string]any {
	return map[string]any{"type": "mcp_response", "id": req.ID, "body": json.RawMessage(`{"jsonrpc":"2.0","id":1,"result":{}}`)}
}

func forward(t *testing.T, ts *httptest.Server, instanceID, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.URL+MCPInstancePrefix+instanceID, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+robustTok)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Errorf("forward: %v", err)
		return 0, ""
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// expectClosedByServer fails unless the server closes ws within a few seconds.
func expectClosedByServer(t *testing.T, ws *websocket.Conn) {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, _, err := ws.ReadMessage()
		if err == nil {
			continue // a frame sent before the close
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			t.Fatal("server did not close the socket")
		}
		return
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Defect 1: a reconnect with the same instance id must keep the new session live, close the old one, and not
// report the instance offline.
func TestRelayReconnectKeepsNewSession(t *testing.T) {
	rec, cc := newControlRecorder(t)
	srv, ts := newRobustServer(t, cc)

	ws1 := dialMCP(t, ts, "inst-r")
	first, _ := srv.Hub.GetMCP("inst-r")
	ws2 := dialMCP(t, ts, "inst-r")
	second, ok := srv.Hub.GetMCP("inst-r")
	if !ok || second == first {
		t.Fatal("expected the second session to replace the first")
	}

	expectClosedByServer(t, ws1)
	time.Sleep(200 * time.Millisecond) // let the first session's cleanup run

	cur, ok := srv.Hub.GetMCP("inst-r")
	if !ok || cur != second {
		t.Fatalf("the first session's cleanup removed the live one (online=%v)", ok)
	}
	answerMCP(ws2, okReply)
	if code, body := forward(t, ts, "inst-r", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); code != http.StatusOK {
		t.Fatalf("forward after reconnect: %d %s", code, body)
	}
	if _, disc := rec.counts(); len(disc) != 0 {
		t.Fatalf("a reconnect must not report the instance offline, got %v", disc)
	}
}

func TestRelayReconnectHarnessKeepsNewSession(t *testing.T) {
	srv, ts := newRobustServer(t, nil)
	q := HarnessConnectPath + "?worker_id=w-r&tenant_id=t1&user_id=u1&tier=heavy"
	ws1 := dial(t, ts, q, "harness_registered")
	ws2 := dial(t, ts, q, "harness_registered")
	second, _ := srv.Hub.GetHarness("w-r")

	expectClosedByServer(t, ws1)
	time.Sleep(200 * time.Millisecond)

	if cur, ok := srv.Hub.GetHarness("w-r"); !ok || cur != second {
		t.Fatalf("the first session's cleanup removed the live harness worker (online=%v)", ok)
	}
	if c, ok := srv.Hub.HarnessForUser("t1", "u1"); !ok || c != second {
		t.Fatal("the per-user entry must still name the live worker")
	}
	_ = ws2
}

// A request waiting on a session that a reconnect replaces fails at once instead of after the 120 s timeout.
func TestRelayReconnectFailsPendingOnOldSession(t *testing.T) {
	srv, ts := newRobustServer(t, nil)
	ws1 := dialMCP(t, ts, "inst-p")
	got := make(chan struct{}, 1)
	answerMCP(ws1, func(mcpRequestFrame) map[string]any { got <- struct{}{}; return nil })

	type result struct {
		code    int
		elapsed time.Duration
	}
	done := make(chan result, 1)
	start := time.Now()
	go func() {
		code, _ := forward(t, ts, "inst-p", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
		done <- result{code, time.Since(start)}
	}()
	<-got
	dialMCP(t, ts, "inst-p")
	r := <-done
	if r.code != http.StatusBadGateway || r.elapsed > 5*time.Second {
		t.Fatalf("pending request on the replaced session: status %d after %s, want 502 at once", r.code, r.elapsed)
	}
	_ = srv
}

// Defect 2: the heartbeat ping and many forwards write to one socket at the same time. Run with -race.
func TestRelayConcurrentWritesAreSerialised(t *testing.T) {
	srv, ts := newRobustServer(t, nil)
	ws := dialMCP(t, ts, "inst-w")
	answerMCP(ws, okReply)

	stop := make(chan struct{})
	pinger := make(chan struct{})
	go func() {
		defer close(pinger)
		for {
			select {
			case <-stop:
				return
			default:
				srv.Hub.pingAll()
			}
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if code, body := forward(t, ts, "inst-w", fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/list"}`, i)); code != http.StatusOK {
				t.Errorf("forward %d: %d %s", i, code, body)
			}
		}(i)
	}
	wg.Wait()
	close(stop)
	<-pinger
}

// Defect 3: heartbeat eviction closes the socket, and the instance is reported offline exactly once.
func TestRelayHeartbeatEvictionClosesSocket(t *testing.T) {
	rec, cc := newControlRecorder(t)
	srv, ts := newRobustServer(t, cc)
	ws := dialMCP(t, ts, "inst-e")
	hws := dial(t, ts, HarnessConnectPath+"?worker_id=w-e&tenant_id=t1&user_id=u1&tier=heavy", "harness_registered")

	srv.Hub.mu.Lock()
	for _, c := range srv.Hub.mcp {
		c.LastSeen = time.Now().Add(-2 * defaultStaleThreshold)
	}
	for _, c := range srv.Hub.harness {
		c.LastSeen = time.Now().Add(-2 * defaultStaleThreshold)
	}
	srv.Hub.mu.Unlock()
	srv.Hub.sweepStale(srv.onMCPOffline, srv.onHarnessOffline)

	expectClosedByServer(t, ws)
	expectClosedByServer(t, hws)
	if srv.Hub.MCPOnline("inst-e") || srv.Hub.HarnessOnline("w-e") {
		t.Fatal("evicted sessions must be gone from the hub")
	}
	if _, ok := srv.Hub.HarnessForUser("t1", "u1"); ok {
		t.Fatal("evicted heavy worker must be gone from the per-user index")
	}
	waitFor(t, "offline notice", func() bool { _, d := rec.counts(); return len(d) >= 1 })
	time.Sleep(300 * time.Millisecond) // a second notice from the session's own cleanup would arrive by now
	if _, d := rec.counts(); len(d) != 1 || d[0] != "heartbeat_timeout" {
		t.Fatalf("want exactly one heartbeat_timeout notice, got %v", d)
	}
}

// Defect 4a: the connector's HTTP status reaches the caller; 200 when it sends none.
func TestRelayForwardPassesConnectorStatus(t *testing.T) {
	_, ts := newRobustServer(t, nil)
	ws := dialMCP(t, ts, "inst-s")
	answerMCP(ws, func(req mcpRequestFrame) map[string]any {
		var in struct {
			WantStatus int `json:"want_status"`
		}
		_ = json.Unmarshal(req.Body, &in)
		out := map[string]any{"type": "mcp_response", "id": req.ID, "body": json.RawMessage(`{"echo":true}`)}
		if in.WantStatus != 0 {
			out["status"] = in.WantStatus
		}
		return out
	})

	for _, tc := range []struct{ want, code int }{
		{0, http.StatusOK},
		{http.StatusAccepted, http.StatusAccepted},
		{http.StatusNotFound, http.StatusNotFound},
		{http.StatusUnauthorized, http.StatusUnauthorized},
		{http.StatusInternalServerError, http.StatusInternalServerError},
		{99, http.StatusBadGateway},
		{700, http.StatusBadGateway},
	} {
		code, body := forward(t, ts, "inst-s", fmt.Sprintf(`{"want_status":%d}`, tc.want))
		if code != tc.code {
			t.Errorf("connector status %d: got %d, want %d", tc.want, code, tc.code)
		}
		if tc.want == 0 || tc.code == tc.want {
			if !strings.Contains(body, `"echo":true`) {
				t.Errorf("connector status %d: body %q, want the connector's body", tc.want, body)
			}
		}
	}
}

// Defect 4b: when the socket drops, a pending request fails at once with 502 instead of waiting 120 s.
func TestRelayForwardFailsFastWhenSocketDrops(t *testing.T) {
	srv, ts := newRobustServer(t, nil)
	ws := dialMCP(t, ts, "inst-d")
	answerMCP(ws, func(mcpRequestFrame) map[string]any {
		_ = ws.Close() // the connector goes away without answering
		return nil
	})
	start := time.Now()
	code, body := forward(t, ts, "inst-d", `{"jsonrpc":"2.0","id":1,"method":"tools/call"}`)
	if code != http.StatusBadGateway || time.Since(start) > 5*time.Second {
		t.Fatalf("got %d %q after %s, want 502 at once", code, body, time.Since(start))
	}
	waitFor(t, "session removed", func() bool { return !srv.Hub.MCPOnline("inst-d") })
}

func TestMultiplexerFailAll(t *testing.T) {
	m := NewRequestMultiplexer(5 * time.Second)
	raw := m.Register("a")
	resp := m.RegisterResponse("b")
	m.FailAll(nil)
	if _, ok := m.Wait(raw); ok {
		t.Fatal("legacy waiter must see a closed channel")
	}
	if r, timedOut := m.WaitResponse(resp); timedOut || !errors.Is(r.Err, ErrConnClosed) {
		t.Fatalf("waiter must get ErrConnClosed, got %+v timedOut=%v", r, timedOut)
	}
	// Registrations after the socket closed fail at once.
	if r, timedOut := m.WaitResponse(m.RegisterResponse("c")); timedOut || r.Err == nil {
		t.Fatal("registration after FailAll must fail at once")
	}
	if _, ok := m.Wait(m.Register("d")); ok {
		t.Fatal("legacy registration after FailAll must fail at once")
	}
	if m.CompleteWithStatus("b", 200, nil) {
		t.Fatal("a failed request cannot complete")
	}
}
