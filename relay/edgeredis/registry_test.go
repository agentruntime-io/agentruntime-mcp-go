package edgeredis_test

// Two relay servers ("router tasks") in one process against a real Redis (spec section 6.4). Set
// EDGE_TEST_REDIS_ADDR (host:port) to run them; without it they are skipped.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/agentruntime-io/agentruntime-mcp-go/relay/edgeredis"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

const (
	testKey      = "are_ep_1_secretsecret"
	testRelayTok = "edge-relay-token"
	testCaps     = `{"resources":[
 {"key":"relay1","resource_type":"device","commands":{"set_relay":{"class":"undoable"},"slow":{}}},
 {"key":"local","resource_type":"mcp_server","mcp_url":"http://127.0.0.1:8000/mcp"}]}`
)

type backend struct {
	mu           sync.Mutex
	revoked      bool
	connectivity []relay.EdgeConnectivity
}

func (b *backend) Verify(ctx context.Context, key string) (relay.EdgeIdentity, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if key != testKey || b.revoked {
		return relay.EdgeIdentity{}, relay.ErrEdgeInvalidKey
	}
	return relay.EdgeIdentity{EndpointID: "ep_1", TenantID: "t1", Status: "active", CacheTTLSeconds: 60}, nil
}

func (b *backend) Announce(ctx context.Context, ep relay.EdgeEndpoint, a relay.EdgeAnnouncement) (relay.EdgeWelcome, error) {
	var doc struct {
		Resources []struct {
			Key          string `json:"key"`
			ResourceType string `json:"resource_type"`
			relay.EdgeCapabilities
		} `json:"resources"`
	}
	if err := json.Unmarshal(a.Capabilities, &doc); err != nil {
		return relay.EdgeWelcome{}, &relay.EdgeRefusal{Code: "invalid_capabilities", Message: err.Error()}
	}
	w := relay.EdgeWelcome{Epoch: testEpochs.Add(1), Generation: 1}
	for _, r := range doc.Resources {
		w.Resources = append(w.Resources, relay.EdgeResource{ID: "res_" + r.Key, Key: r.Key, ResourceType: r.ResourceType, Capabilities: r.EdgeCapabilities})
	}
	return w, nil
}

func (b *backend) Connectivity(ctx context.Context, ep relay.EdgeEndpoint, c relay.EdgeConnectivity) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.connectivity = append(b.connectivity, c)
	return nil
}

// testEpochs gives every announce, on any task, a higher epoch than the one before: control's session_epoch.
var testEpochs atomic.Int64

func (b *backend) Events(_ context.Context, _ relay.EdgeEndpoint, _ int64, evs []relay.EdgeEvent) ([]relay.EdgeEventReceipt, error) {
	out := make([]relay.EdgeEventReceipt, 0, len(evs))
	for _, ev := range evs {
		out = append(out, relay.EdgeEventReceipt{ID: ev.ID, Status: relay.EdgeEventStored})
	}
	return out, nil
}
func (b *backend) CommandReport(context.Context, relay.EdgeEndpoint, int64, relay.EdgeCommandReport) (relay.EdgeReportAnswer, error) {
	return relay.EdgeReportAnswer{}, nil
}
func (b *backend) RecheckNext(context.Context, relay.EdgeEndpoint, int64, relay.EdgeRecheckFrame) ([]relay.EdgeRecheck, bool, error) {
	return nil, false, nil
}
func (b *backend) Health(context.Context, relay.EdgeEndpoint, int64, json.RawMessage) error {
	return nil
}
func (b *backend) State(context.Context, relay.EdgeEndpoint, relay.EdgeState) error { return nil }

func (b *backend) statuses() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for _, c := range b.connectivity {
		if c.Status != relay.EdgeSeen {
			out = append(out, c.Status+":"+c.Reason)
		}
	}
	return out
}

func redisClient(t *testing.T) redis.UniversalClient {
	t.Helper()
	addr := os.Getenv("EDGE_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("EDGE_TEST_REDIS_ADDR not set; the cross-task tests need a Redis")
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	if err := c.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("redis %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

type task struct {
	srv *relay.Server
	ts  *httptest.Server
	reg *edgeredis.Registry
}

func newTask(t *testing.T, c redis.UniversalClient, prefix, id string, ttl time.Duration, b relay.EdgeBackend) *task {
	t.Helper()
	reg, err := edgeredis.New(edgeredis.Options{Client: c, Prefix: prefix, TaskID: id, TTL: ttl, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	srv := &relay.Server{Hub: relay.NewHub(), Config: relay.ServerConfig{AuthToken: testRelayTok, EdgeBackend: b}}
	if err := srv.SetEdgeRegistry(reg); err != nil {
		t.Fatal(err)
	}
	m := http.NewServeMux()
	srv.RegisterRoutes(m)
	ts := httptest.NewServer(m)
	t.Cleanup(func() {
		ts.CloseClientConnections()
		ts.Close()
		_ = reg.Close()
	})
	return &task{srv: srv, ts: ts, reg: reg}
}

func (tk *task) post(t *testing.T, path, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, tk.ts.URL+path, strings.NewReader(body))
	req.Header.Set(relay.RelayTokenHeader, testRelayTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(out))
}

// device is a test device: it answers set_relay with done, never answers slow, answers MCP requests with 201.
type device struct {
	ws     *websocket.Conn
	name   string
	frames chan map[string]any
}

func dial(tk *task) (*websocket.Conn, *http.Response, error) {
	h := http.Header{}
	h.Set("Authorization", "Bearer "+testKey)
	return websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(tk.ts.URL, "http")+relay.EdgeConnectPath, h)
}

func connect(t *testing.T, tk *task, name string) *device {
	t.Helper()
	ws, _, err := dial(tk)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	d := &device{ws: ws, name: name, frames: make(chan map[string]any, 64)}
	var wmu sync.Mutex
	write := func(v any) {
		b, _ := json.Marshal(v)
		wmu.Lock()
		_ = ws.WriteMessage(websocket.TextMessage, b)
		wmu.Unlock()
	}
	write(json.RawMessage(`{"v":2,"type":"hello","fw":"t","capabilities":` + testCaps + `}`))
	go func() {
		defer close(d.frames)
		for {
			_, data, err := ws.ReadMessage()
			if err != nil {
				return
			}
			var m map[string]any
			_ = json.Unmarshal(data, &m)
			switch m["type"] {
			case "command":
				if m["command"] == "set_relay" {
					write(map[string]any{"v": 2, "type": "ack", "id": m["id"], "status": "done", "result": map[string]any{"by": name}})
				}
			case "mcp_request":
				write(map[string]any{"v": 2, "type": "mcp_response", "id": m["id"], "status": 201, "body": map[string]any{"jsonrpc": "2.0", "id": 1, "result": map[string]any{"by": name}}})
			}
			select {
			case d.frames <- m:
			default:
			}
		}
	}()
	d.expect(t, "welcome", "")
	return d
}

// expect waits for a frame of type typ (and reason, for close).
func (d *device) expect(t *testing.T, typ, reason string) map[string]any {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case m, ok := <-d.frames:
			if !ok {
				t.Fatalf("%s: socket ended while waiting for %s", d.name, typ)
			}
			if m["type"] == typ && (reason == "" || m["reason"] == reason) {
				return m
			}
		case <-timeout:
			t.Fatalf("%s: no %s frame", d.name, typ)
		}
	}
}

func waitFor(t *testing.T, what string, within time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func prefix() string { return "edgetest:" + uuid.NewString()[:8] + ":" }

func TestCrossTaskCommandMCPWelcomeReplaceClose(t *testing.T) {
	c := redisClient(t)
	p := prefix()
	b := &backend{}
	a := newTask(t, c, p, "task-a", 30*time.Second, b)
	bb := newTask(t, c, p, "task-b", 30*time.Second, b)
	ctx := context.Background()

	// Nobody holds the endpoint yet.
	if r := bb.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{Epoch: bb.srv.EdgeEpoch("ep_1"), Resource: "relay1", Command: "set_relay"}); r.Status != relay.EdgeCommandNotConnected {
		t.Fatalf("before connect: %+v", r)
	}
	if code, _ := bb.post(t, relay.MCPInstancePrefix+"res_local", `{}`); code != http.StatusServiceUnavailable {
		t.Fatalf("mcp before connect: %d", code)
	}

	d1 := connect(t, a, "d1")
	if o, _ := a.reg.Owner(ctx, "ep_1"); o.TaskID != "task-a" {
		t.Fatalf("owner %+v", o)
	}
	if !bb.srv.EdgeConnected("ep_1") {
		t.Fatal("task b: endpoint should read connected")
	}

	// Command from the task that does not hold the socket.
	r := bb.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{Epoch: bb.srv.EdgeEpoch("ep_1"), ID: "cmd_x", Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"on":true}`)})
	if r.Status != relay.EdgeCommandDone || r.ID != "cmd_x" || string(r.Result) != `{"by":"d1"}` {
		t.Fatalf("cross-task command: %+v", r)
	}
	if got := d1.expect(t, "command", ""); got["id"] != "cmd_x" {
		t.Fatalf("frame %v", got)
	}
	// Same outcomes as a local call: refused before sending, and unknown on timeout.
	if r := bb.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{Epoch: bb.srv.EdgeEpoch("ep_1"), ResourceID: "res_relay1", Command: "nope"}); r.Status != relay.EdgeCommandFailed || r.Code != "unknown_command" {
		t.Fatalf("unknown command: %+v", r)
	}
	start := time.Now()
	if r := bb.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{Epoch: bb.srv.EdgeEpoch("ep_1"), Resource: "relay1", Command: "slow", Timeout: 500 * time.Millisecond}); r.Status != relay.EdgeCommandUnknown || !strings.Contains(r.Error, "no ack") {
		t.Fatalf("slow command: %+v", r)
	}
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("slow command took %s", el)
	}

	// MCP call through task b's forward route.
	code, body := bb.post(t, relay.MCPInstancePrefix+"res_local", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if code != 201 || body != `{"id":1,"jsonrpc":"2.0","result":{"by":"d1"}}` {
		t.Fatalf("cross-task mcp: %d %s", code, body)
	}
	if code, _ := bb.post(t, relay.MCPInstancePrefix+"res_local", `not json`); code != http.StatusBadRequest {
		t.Fatalf("cross-task mcp bad body: %d", code)
	}
	if code, _ := bb.post(t, relay.MCPInstancePrefix+"res_relay1", `{}`); code != http.StatusServiceUnavailable {
		t.Fatalf("device resource is no MCP server: %d", code)
	}

	// Welcome push through task b.
	if !bb.srv.PushEdgeWelcome("ep_1", relay.EdgeWelcome{Resources: []relay.EdgeResource{{ID: "res_relay1", Key: "relay1", ResourceType: "device",
		Capabilities: relay.EdgeCapabilities{Commands: map[string]relay.EdgeCommandSpec{"set_relay": {}}}}}}) {
		t.Fatal("cross-task welcome push not delivered")
	}
	d1.expect(t, "welcome", "")
	// The same through task b's welcome route.
	code, body = bb.post(t, relay.EdgeEndpointPrefix+"ep_1/welcome", `{"resources":[{"id":"res_relay1","key":"relay1","resource_type":"device","capabilities":{"commands":{"set_relay":{}}}}]}`)
	if code != 200 || !strings.Contains(body, `"pushed":true`) {
		t.Fatalf("cross-task welcome route: %d %s", code, body)
	}
	d1.expect(t, "welcome", "")

	// Desired state through task b's desired route (the tenant must match, as on one task).
	code, body = bb.post(t, relay.EdgeResourcePrefix+"res_relay1/desired", `{"tenant_id":"t1","endpoint_id":"ep_1","resource_key":"relay1","state":{"on":true}}`)
	if code != 200 || !strings.Contains(body, `"sent":true`) {
		t.Fatalf("cross-task desired route: %d %s", code, body)
	}
	if f := d1.expect(t, "desired", ""); f["resource"] != "relay1" {
		t.Fatalf("desired frame %v", f)
	}
	code, body = bb.post(t, relay.EdgeResourcePrefix+"res_relay1/desired", `{"tenant_id":"t2","endpoint_id":"ep_1","resource_key":"relay1","state":{"on":true}}`)
	if code != 200 || !strings.Contains(body, `"sent":false`) {
		t.Fatalf("cross-task desired route, other tenant: %d %s", code, body)
	}
	if !bb.srv.SendEdgeDesired("ep_1", "res_relay1", json.RawMessage(`{"on":false}`)) {
		t.Fatal("cross-task SendEdgeDesired not sent")
	}
	d1.expect(t, "desired", "")

	// The device reconnects to task b: its socket on task a is closed with replaced, and it stays online.
	d2 := connect(t, bb, "d2")
	d1.expect(t, "close", relay.EdgeCloseReplaced)
	waitFor(t, "owner task-b", 3*time.Second, func() bool {
		o, _ := a.reg.Owner(ctx, "ep_1")
		return o.TaskID == "task-b"
	})
	time.Sleep(300 * time.Millisecond) // let task a's session end and run its offline check
	for _, s := range b.statuses() {
		if strings.HasPrefix(s, relay.EdgeOffline) {
			t.Fatalf("replaced connection reported offline: %v", b.statuses())
		}
	}
	if o, _ := a.reg.Owner(ctx, "ep_1"); o.TaskID != "task-b" {
		t.Fatalf("task a's release removed task b's claim: %+v", o)
	}
	r = a.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{Epoch: a.srv.EdgeEpoch("ep_1"), Resource: "relay1", Command: "set_relay"})
	if r.Status != relay.EdgeCommandDone || string(r.Result) != `{"by":"d2"}` {
		t.Fatalf("command after replace: %+v", r)
	}
	code, body = a.post(t, relay.MCPInstancePrefix+"res_local", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if code != 201 || !strings.Contains(body, `"by":"d2"`) {
		t.Fatalf("mcp after replace: %d %s", code, body)
	}

	// Revoke through task a's close route: task b closes the socket, and no task accepts the cached key again.
	b.mu.Lock()
	b.revoked = true
	b.mu.Unlock()
	code, body = a.post(t, relay.EdgeEndpointPrefix+"ep_1/close", `{"reason":"revoked"}`)
	if code != 200 || !strings.Contains(body, `"closed":true`) {
		t.Fatalf("cross-task close: %d %s", code, body)
	}
	d2.expect(t, "close", relay.EdgeCloseRevoked)
	waitFor(t, "owner key released", 3*time.Second, func() bool {
		o, _ := a.reg.Owner(ctx, "ep_1")
		return o.Empty()
	})
	waitFor(t, "task b drops the cached verify answer", 3*time.Second, func() bool {
		ws, resp, err := dial(bb)
		if ws != nil {
			_ = ws.Close()
		}
		return err != nil && resp != nil && resp.StatusCode == http.StatusUnauthorized
	})
	if r := a.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{Epoch: a.srv.EdgeEpoch("ep_1"), Resource: "relay1", Command: "set_relay"}); r.Status != relay.EdgeCommandNotConnected {
		t.Fatalf("after close: %+v", r)
	}
	if code, _ := a.post(t, relay.MCPInstancePrefix+"res_local", `{}`); code != http.StatusServiceUnavailable {
		t.Fatalf("mcp after close: %d", code)
	}
	if code, body := a.post(t, relay.EdgeEndpointPrefix+"ep_1/close", `{"reason":"revoked"}`); code != 200 || !strings.Contains(body, `"closed":false`) {
		t.Fatalf("close when nobody holds it: %d %s", code, body)
	}
}

func TestKilledTaskKeyExpires(t *testing.T) {
	c := redisClient(t)
	p := prefix()
	b := &backend{}
	ttl := time.Second
	a := newTask(t, c, p, "task-a", ttl, b)
	bb := newTask(t, c, p, "task-b", ttl, b)
	ctx := context.Background()

	connect(t, a, "d1")
	// The heartbeat keeps the key alive past its TTL while task a runs.
	time.Sleep(2 * ttl)
	if o, _ := bb.reg.Owner(ctx, "ep_1"); o.TaskID != "task-a" {
		t.Fatalf("owner after 2 TTLs: %+v", o)
	}
	if r := bb.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{Epoch: bb.srv.EdgeEpoch("ep_1"), Resource: "relay1", Command: "set_relay"}); r.Status != relay.EdgeCommandDone {
		t.Fatalf("before the kill: %+v", r)
	}

	// Kill task a: it stops listening and refreshing (its process is gone; the key is left behind). Redis drops a
	// dead process's subscriptions when its socket closes; wait for that.
	_ = a.reg.Close()
	waitFor(t, "task a's subscription gone", 5*time.Second, func() bool {
		n, err := c.PubSubNumSub(ctx, p+"task:task-a").Result()
		return err == nil && n[p+"task:task-a"] == 0
	})
	start := time.Now()
	if r := bb.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{Epoch: bb.srv.EdgeEpoch("ep_1"), Resource: "relay1", Command: "set_relay"}); r.Status != relay.EdgeCommandNotConnected {
		t.Fatalf("key still there, task gone: %+v", r)
	}
	if el := time.Since(start); el > time.Second {
		t.Fatalf("not_connected took %s; it should not wait for a timeout", el)
	}
	waitFor(t, "owner key expiry", 3*ttl, func() bool {
		o, err := bb.reg.Owner(ctx, "ep_1")
		return err == nil && o.Empty()
	})
	if bb.srv.EdgeConnected("ep_1") {
		t.Fatal("expired endpoint reads connected")
	}
	if r := bb.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{Epoch: bb.srv.EdgeEpoch("ep_1"), Resource: "relay1", Command: "set_relay"}); r.Status != relay.EdgeCommandNotConnected {
		t.Fatalf("after expiry: %+v", r)
	}
	if _, err := bb.reg.Forward(ctx, "task-a", relay.EdgeForwardRequest{Op: relay.EdgeOpConnected}); !errors.Is(err, relay.ErrEdgeTaskGone) {
		t.Fatalf("forward to a gone task: %v", err)
	}
}

// A device that reconnects to the same task keeps one claim; closing it releases the key.
func TestSameTaskReconnectAndRelease(t *testing.T) {
	c := redisClient(t)
	p := prefix()
	a := newTask(t, c, p, "task-a", 30*time.Second, &backend{})
	ctx := context.Background()
	d1 := connect(t, a, "d1")
	first, _ := a.reg.Owner(ctx, "ep_1")
	d2 := connect(t, a, "d2")
	d1.expect(t, "close", relay.EdgeCloseReplaced)
	second, _ := a.reg.Owner(ctx, "ep_1")
	if second.TaskID != "task-a" || second.ConnID == first.ConnID {
		t.Fatalf("owner after reconnect: %+v (was %+v)", second, first)
	}
	_ = d2.ws.Close()
	waitFor(t, "release of the owner key and the mcp index on disconnect", 3*time.Second, func() bool {
		o, _ := a.reg.Owner(ctx, "ep_1")
		v, _ := a.reg.MCPEndpoint(ctx, "res_local")
		return o.Empty() && v == ""
	})
}

// Without the setting the registry is not built.
func TestFromEnvOffByDefault(t *testing.T) {
	t.Setenv(edgeredis.EnvRegistry, "")
	if r, err := edgeredis.FromEnv(); r != nil || err != nil {
		t.Fatalf("unset: %v %v", r, err)
	}
	t.Setenv(edgeredis.EnvRegistry, "local")
	if r, err := edgeredis.FromEnv(); r != nil || err != nil {
		t.Fatalf("local: %v %v", r, err)
	}
	t.Setenv(edgeredis.EnvRegistry, "redis")
	t.Setenv(edgeredis.EnvRedisURL, "")
	if _, err := edgeredis.FromEnv(); err == nil {
		t.Fatal("redis without a URL must be an error")
	}
	t.Setenv(edgeredis.EnvRegistry, "zookeeper")
	if _, err := edgeredis.FromEnv(); err == nil {
		t.Fatal("unknown registry must be an error")
	}
}

// The shared window counter: two tasks add to one count; another name or window is separate.
func TestWindowCounterShared(t *testing.T) {
	c := redisClient(t)
	p := prefix()
	a := newTask(t, c, p, "task-a", 30*time.Second, &backend{})
	bb := newTask(t, c, p, "task-b", 30*time.Second, &backend{})
	ctx := context.Background()
	window := time.Hour // one window for the whole test
	for i := 1; i <= 3; i++ {
		tk := a
		if i%2 == 0 {
			tk = bb
		}
		if n, err := tk.reg.WindowIncr(ctx, "provision:203.0.113.7", window); err != nil || n != int64(i) {
			t.Fatalf("incr %d: %d %v", i, n, err)
		}
	}
	if n, err := bb.reg.WindowCount(ctx, "provision:203.0.113.7", window); err != nil || n != 3 {
		t.Fatalf("count: %d %v", n, err)
	}
	if n, _ := a.reg.WindowCount(ctx, "provision:198.51.100.1", window); n != 0 {
		t.Fatalf("other name: %d", n)
	}
	if _, err := a.reg.WindowIncr(ctx, "x", 0); err == nil {
		t.Fatal("zero window must be refused")
	}
}
