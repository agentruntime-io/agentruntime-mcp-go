package edgeredis_test

// The classic relay across two relay servers ("router tasks") against a real Redis: self-hosted MCP instances
// (/v1/connect, POST /relay/mcp/instances/{id}) and harness workers (/v1/harness/connect, the run and pick routes).

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/gorilla/websocket"
)

func (tk *task) call(t *testing.T, method, path, body string, header map[string]string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(method, tk.ts.URL+path, strings.NewReader(body))
	req.Header.Set(relay.RelayTokenHeader, testRelayTok)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(out))
}

// classicClient is a connected self-hosted MCP instance or harness worker.
type classicClient struct {
	ws     *websocket.Conn
	wmu    sync.Mutex
	frames chan map[string]any
	ended  chan struct{}
}

func (c *classicClient) write(t *testing.T, v any) {
	t.Helper()
	b, _ := json.Marshal(v)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if err := c.ws.WriteMessage(websocket.TextMessage, b); err != nil {
		t.Logf("write: %v", err)
	}
}

func (c *classicClient) expect(t *testing.T, typ string) map[string]any {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case m, ok := <-c.frames:
			if !ok {
				t.Fatalf("socket ended while waiting for %s", typ)
			}
			if m["type"] == typ {
				return m
			}
		case <-timeout:
			t.Fatalf("no %s frame", typ)
		}
	}
}

func (c *classicClient) expectEnded(t *testing.T) {
	t.Helper()
	select {
	case <-c.ended:
	case <-time.After(5 * time.Second):
		t.Fatal("socket still open")
	}
}

// dialClassic connects to path with the relay token; onFrame may answer frames.
func dialClassic(t *testing.T, tk *task, path string, onFrame func(c *classicClient, m map[string]any)) *classicClient {
	t.Helper()
	h := http.Header{}
	h.Set(relay.RelayTokenHeader, testRelayTok)
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(tk.ts.URL, "http")+path, h)
	if err != nil {
		t.Fatalf("dial %s: %v", path, err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	c := &classicClient{ws: ws, frames: make(chan map[string]any, 64), ended: make(chan struct{})}
	go func() {
		defer close(c.ended)
		defer close(c.frames)
		for {
			_, data, err := ws.ReadMessage()
			if err != nil {
				return
			}
			var m map[string]any
			_ = json.Unmarshal(data, &m)
			if onFrame != nil {
				onFrame(c, m)
			}
			select {
			case c.frames <- m:
			default:
			}
		}
	}()
	return c
}

// connectInstance connects a self-hosted MCP instance that answers every request with its name and the
// Authorization it was given.
func connectInstance(t *testing.T, tk *task, instanceID, name string) *classicClient {
	t.Helper()
	c := dialClassic(t, tk, relay.MCPConnectPath+"?instance_id="+instanceID+"&tenant_id=t1", func(c *classicClient, m map[string]any) {
		if m["type"] != "mcp_request" {
			return
		}
		hdr, _ := m["headers"].(map[string]any)
		c.write(t, map[string]any{"type": "mcp_response", "id": m["id"], "status": 200,
			"body": map[string]any{"by": name, "auth": hdr["authorization"], "instance": hdr["x-mcp-instance-id"], "got": m["body"]}})
	})
	c.expect(t, "mcp_connected")
	return c
}

func connectWorker(t *testing.T, tk *task, workerID, tenantID string) *classicClient {
	t.Helper()
	c := dialClassic(t, tk, relay.HarnessConnectPath+"?worker_id="+workerID+"&tenant_id="+tenantID+"&tier=lightweight&provider=anthropic", nil)
	c.expect(t, "harness_registered")
	c.write(t, map[string]any{"type": "harness_register", "worker_id": workerID,
		"capabilities": map[string]any{"tier": "lightweight", "providers": []string{"anthropic"}, "max_concurrent": 4}})
	return c
}

func TestCrossTaskMCPInstance(t *testing.T) {
	c := redisClient(t)
	p := prefix()
	a := newTask(t, c, p, "task-a", 30*time.Second, &backend{})
	bb := newTask(t, c, p, "task-b", 30*time.Second, &backend{})
	ctx := context.Background()
	path := relay.MCPInstancePrefix + "inst_1"
	user := map[string]string{"Authorization": "Bearer user-run-token"}

	if code, _ := bb.call(t, http.MethodPost, path, `{}`, user); code != http.StatusServiceUnavailable {
		t.Fatalf("before connect: %d", code)
	}
	i1 := connectInstance(t, a, "inst_1", "i1")
	waitFor(t, "instance claim", 3*time.Second, func() bool {
		o, _ := a.reg.Owner(ctx, "mcp:inst_1")
		return o.TaskID == "task-a"
	})

	// Forward through the task without the socket: the caller's token reaches the connector, as on one task.
	code, body := bb.call(t, http.MethodPost, path, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`, user)
	if code != 200 || !strings.Contains(body, `"by":"i1"`) || !strings.Contains(body, `"auth":"Bearer user-run-token"`) || !strings.Contains(body, `"instance":"inst_1"`) || !strings.Contains(body, `"method":"tools/list"`) {
		t.Fatalf("cross-task forward: %d %s", code, body)
	}
	// The relay token is never passed on to the connector.
	code, body = bb.call(t, http.MethodPost, path, `{}`, map[string]string{"Authorization": "Bearer " + testRelayTok})
	if code != 200 || strings.Contains(body, testRelayTok) {
		t.Fatalf("relay token leaked: %d %s", code, body)
	}
	// Async: 202 at once.
	code, body = bb.call(t, http.MethodPost, path, `{}`, map[string]string{"X-Relay-Async": "1"})
	if code != http.StatusAccepted || !strings.Contains(body, `"status":"forwarded"`) {
		t.Fatalf("cross-task async: %d %s", code, body)
	}

	// The instance reconnects to task b: its session on task a ends; calls through task a reach task b.
	i2 := connectInstance(t, bb, "inst_1", "i2")
	i1.expectEnded(t)
	waitFor(t, "owner task-b", 3*time.Second, func() bool {
		o, _ := a.reg.Owner(ctx, "mcp:inst_1")
		return o.TaskID == "task-b"
	})
	if code, body := a.call(t, http.MethodPost, path, `{}`, user); code != 200 || !strings.Contains(body, `"by":"i2"`) {
		t.Fatalf("after replace: %d %s", code, body)
	}

	// Disconnect: the claim goes, both tasks answer 503.
	_ = i2.ws.Close()
	waitFor(t, "release", 3*time.Second, func() bool {
		o, _ := a.reg.Owner(ctx, "mcp:inst_1")
		return o.Empty()
	})
	for _, tk := range []*task{a, bb} {
		if code, _ := tk.call(t, http.MethodPost, path, `{}`, user); code != http.StatusServiceUnavailable {
			t.Fatalf("after disconnect: %d", code)
		}
	}

	// A killed holder: 503 at once, no wait for a timeout.
	connectInstance(t, a, "inst_1", "i3")
	waitFor(t, "claim", 3*time.Second, func() bool {
		o, _ := a.reg.Owner(ctx, "mcp:inst_1")
		return o.TaskID == "task-a"
	})
	_ = a.reg.Close()
	waitFor(t, "task a's subscription gone", 5*time.Second, func() bool {
		n, err := c.PubSubNumSub(ctx, p+"task:task-a").Result()
		return err == nil && n[p+"task:task-a"] == 0
	})
	start := time.Now()
	if code, _ := bb.call(t, http.MethodPost, path, `{}`, user); code != http.StatusServiceUnavailable || time.Since(start) > 2*time.Second {
		t.Fatalf("killed holder: %d after %s", code, time.Since(start))
	}
}

func TestCrossTaskHarnessWorkers(t *testing.T) {
	c := redisClient(t)
	p := prefix()
	a := newTask(t, c, p, "task-a", 30*time.Second, &backend{})
	bb := newTask(t, c, p, "task-b", 30*time.Second, &backend{})
	ctx := context.Background()
	pick := func(tk *task, tenant string) (int, map[string]any) {
		code, body := tk.call(t, http.MethodGet, relay.HarnessPickPath+"?tenant_id="+tenant+"&provider=anthropic&tier=lightweight", "", nil)
		var m map[string]any
		_ = json.Unmarshal([]byte(body), &m)
		return code, m
	}

	if code, _ := pick(bb, "t1"); code != http.StatusServiceUnavailable {
		t.Fatalf("pick with no worker: %d", code)
	}
	w1 := connectWorker(t, a, "w1", "t1")
	waitFor(t, "w1 registered on task a", 3*time.Second, func() bool {
		code, m := pick(a, "t1")
		return code == 200 && m["worker_id"] == "w1"
	})
	if tasks, _ := a.reg.Tasks(ctx); len(tasks) != 2 {
		t.Fatalf("live tasks %v", tasks)
	}

	// Pick and run through the task without the worker.
	if code, m := pick(bb, "t1"); code != 200 || m["worker_id"] != "w1" {
		t.Fatalf("cross-task pick: %d %v", code, m)
	}
	code, body := bb.call(t, http.MethodPost, relay.HarnessWorkerPrefix+"w1/run", `{"run_id":"r1","prompt":"hi"}`, nil)
	if code != http.StatusAccepted || !strings.Contains(body, `"run_id":"r1"`) || !strings.Contains(body, `"dispatched"`) {
		t.Fatalf("cross-task run: %d %s", code, body)
	}
	if f := w1.expect(t, "harness_run"); f["run_id"] != "r1" || f["prompt"] != "hi" {
		t.Fatalf("run frame %v", f)
	}
	if code, _ := bb.call(t, http.MethodPost, relay.HarnessWorkerPrefix+"w1/run", `not json`, nil); code != http.StatusBadRequest {
		t.Fatalf("cross-task run, bad body: %d", code)
	}

	// w1 has one job on task a; w2 on task b has none: both tasks pick w2.
	connectWorker(t, bb, "w2", "t1")
	waitFor(t, "w2 registered on task b", 3*time.Second, func() bool {
		code, m := pick(bb, "t1")
		return code == 200 && m["worker_id"] == "w2"
	})
	if code, m := pick(a, "t1"); code != 200 || m["worker_id"] != "w2" {
		t.Fatalf("least loaded across tasks: %d %v", code, m)
	}
	// Another tenant sees neither.
	if code, _ := pick(a, "t2"); code != http.StatusServiceUnavailable {
		t.Fatalf("other tenant: %d", code)
	}

	// w1 reconnects to task b: its session on task a ends; runs through task a reach task b.
	w1b := connectWorker(t, bb, "w1", "t1")
	w1.expectEnded(t)
	waitFor(t, "w1 owner task-b", 3*time.Second, func() bool {
		o, _ := a.reg.Owner(ctx, "harness:w1")
		return o.TaskID == "task-b"
	})
	if code, _ := a.call(t, http.MethodPost, relay.HarnessWorkerPrefix+"w1/run", `{"run_id":"r2"}`, nil); code != http.StatusAccepted {
		t.Fatalf("run after replace: %d", code)
	}
	if f := w1b.expect(t, "harness_run"); f["run_id"] != "r2" {
		t.Fatalf("run frame after replace %v", f)
	}

	// Disconnect: 503 for the run, as on one task.
	_ = w1b.ws.Close()
	waitFor(t, "w1 released", 3*time.Second, func() bool {
		o, _ := a.reg.Owner(ctx, "harness:w1")
		return o.Empty()
	})
	if code, _ := a.call(t, http.MethodPost, relay.HarnessWorkerPrefix+"w1/run", `{}`, nil); code != http.StatusServiceUnavailable {
		t.Fatalf("run after disconnect: %d", code)
	}
}
