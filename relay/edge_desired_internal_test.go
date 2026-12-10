package relay

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// outcomeBackend adds Phase 3 to the fake: desired states and recheck ids in the announce answer, and
// CommandOutcome.
type outcomeBackend struct {
	*fakeEdgeBackend
	desired  map[string]json.RawMessage
	recheck  []string
	mu       sync.Mutex
	outcomes []recordedOutcome
}

type recordedOutcome struct {
	res       EdgeCommandResult
	rechecked bool
	endpoint  string
}

func (b *outcomeBackend) Announce(ctx context.Context, ep EdgeEndpoint, a EdgeAnnouncement) (EdgeWelcome, error) {
	w, err := b.fakeEdgeBackend.Announce(ctx, ep, a)
	w.Desired, w.Recheck = b.desired, b.recheck
	return w, err
}

func (b *outcomeBackend) CommandOutcome(ctx context.Context, ep EdgeEndpoint, res EdgeCommandResult, rechecked bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.outcomes = append(b.outcomes, recordedOutcome{res: res, rechecked: rechecked, endpoint: ep.EndpointID})
	return nil
}

func (b *outcomeBackend) got() []recordedOutcome {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]recordedOutcome(nil), b.outcomes...)
}

func frameJSON(t *testing.T, f map[string]any) string {
	t.Helper()
	b, _ := json.Marshal(f)
	return string(b)
}

func TestEdgeWelcomeRecheckThenDesiredFrames(t *testing.T) {
	b := &outcomeBackend{fakeEdgeBackend: newFakeEdgeBackend(),
		desired: map[string]json.RawMessage{
			"sensor":  json.RawMessage(`{"rate":5}`),
			"relay1":  json.RawMessage(`{"relay":true}`),
			"gone":    json.RawMessage(`{"x":1}`), // not an accepted resource: not sent
			"bad_one": json.RawMessage(`[1]`),
		},
		recheck: []string{"cmd_a", "", "cmd_b", "cmd_a"},
	}
	_, ts := newEdgeServer(t, b)
	ws, w := connectReady(t, ts)
	if got := frameJSON(t, map[string]any{"recheck": w["recheck"]}); got != `{"recheck":["cmd_a","cmd_b"]}` {
		t.Fatalf("welcome recheck %s", got)
	}
	if _, ok := w["desired"]; ok {
		t.Fatalf("desired states go in their own frames, not in welcome: %v", w)
	}
	want := []string{
		`{"resource":"relay1","state":{"relay":true},"type":"desired","v":1}`,
		`{"resource":"sensor","state":{"rate":5},"type":"desired","v":1}`,
	}
	for _, wf := range want {
		if got := frameJSON(t, readFrame(t, ws)); got != wf {
			t.Fatalf("desired frame\n got %s\nwant %s", got, wf)
		}
	}

	// The device answers a rechecked id it remembers: the backend gets the outcome, marked rechecked.
	sendJSON(t, ws, `{"v":1,"type":"ack","id":"cmd_b","status":"done","result":{"relay":true}}`)
	edgeWaitFor(t, "recheck outcome", func() bool { return len(b.got()) == 1 })
	o := b.got()[0]
	if !o.rechecked || o.endpoint != "ep_1" || o.res.ID != "cmd_b" || o.res.Status != EdgeCommandDone || string(o.res.Result) != `{"relay":true}` {
		t.Fatalf("outcome %+v", o)
	}
	// A second ack for the same id is no longer a recheck answer.
	sendJSON(t, ws, `{"v":1,"type":"ack","id":"cmd_b","status":"done"}`)
	edgeWaitFor(t, "second outcome", func() bool { return len(b.got()) == 2 })
	if b.got()[1].rechecked {
		t.Fatal("a repeated ack must not count as a recheck answer again")
	}
}

func TestEdgeLateAckGoesToCommandOutcome(t *testing.T) {
	b := &outcomeBackend{fakeEdgeBackend: newFakeEdgeBackend()}
	srv, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts)
	res := srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: "cmd_late", Resource: "relay1", Command: "set_relay",
		Args: json.RawMessage(`{"on":true}`), Timeout: 50 * time.Millisecond})
	if res.Status != EdgeCommandUnknown {
		t.Fatalf("no ack in time: %+v", res)
	}
	if f := readFrame(t, ws); f["type"] != "command" || f["id"] != "cmd_late" {
		t.Fatalf("command frame %v", f)
	}
	sendJSON(t, ws, `{"v":1,"type":"ack","id":"cmd_late","status":"failed","error":"jammed"}`)
	edgeWaitFor(t, "late outcome", func() bool { return len(b.got()) == 1 })
	if o := b.got()[0]; o.rechecked || o.res.Status != EdgeCommandFailed || o.res.Error != "jammed" {
		t.Fatalf("late outcome %+v", o)
	}
}

func TestEdgeDesiredRoute(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	post := func(method, path, token, body string) (int, string) {
		req, _ := http.NewRequest(method, ts.URL+path, strings.NewReader(body))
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
	body := `{"tenant_id":"t1","endpoint_id":"ep_1","resource_key":"relay1","state":{"relay":true},"desired_at":"2026-12-11T08:00:00Z"}`
	path := "/relay/edge/resources/res_relay1/desired"

	if code, _ := post(http.MethodPost, path, "", body); code != 401 {
		t.Fatalf("no relay token: %d", code)
	}
	if code, _ := post(http.MethodPost, path, edgeTestKey, body); code != 401 {
		t.Fatalf("a device key is not the relay token: %d", code)
	}
	if code, _ := post(http.MethodGet, path, edgeTestRelayTok, ""); code != http.StatusMethodNotAllowed {
		t.Fatalf("GET: %d", code)
	}
	for _, p := range []string{"/relay/edge/resources/res_relay1", "/relay/edge/resources/res_relay1/state", "/relay/edge/resources//desired", "/relay/edge/resources/a/b/desired"} {
		if code, _ := post(http.MethodPost, p, edgeTestRelayTok, body); code != 404 {
			t.Errorf("%s: %d, want 404", p, code)
		}
	}
	for name, bad := range map[string]string{
		"not json":       `{"state":`,
		"state array":    `{"endpoint_id":"ep_1","state":[1]}`,
		"state null":     `{"endpoint_id":"ep_1","state":null}`,
		"no endpoint id": `{"state":{"relay":true}}`,
	} {
		if code, _ := post(http.MethodPost, path, edgeTestRelayTok, bad); code != 400 {
			t.Errorf("%s: %d, want 400", name, code)
		}
	}
	if code, _ := post(http.MethodPost, path, edgeTestRelayTok, `{"endpoint_id":"ep_1","state":{"x":"`+strings.Repeat("a", EdgeMaxDesiredBodyBytes)+`"}}`); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: %d", code)
	}

	// Not connected.
	if code, out := post(http.MethodPost, path, edgeTestRelayTok, body); code != 200 || out != `{"resource_id":"res_relay1","sent":false}` {
		t.Fatalf("offline: %d %s", code, out)
	}
	ws, _ := connectReady(t, ts)
	if code, out := post(http.MethodPost, path, edgeTestRelayTok, body); code != 200 || out != `{"resource_id":"res_relay1","sent":true}` {
		t.Fatalf("online: %d %s", code, out)
	}
	if got := frameJSON(t, readFrame(t, ws)); got != `{"resource":"relay1","state":{"relay":true},"type":"desired","v":1}` {
		t.Fatalf("desired frame %s", got)
	}
	// Another workspace's endpoint id, or a resource the connection does not have: not sent.
	other := strings.Replace(body, `"t1"`, `"t2"`, 1)
	if _, out := post(http.MethodPost, path, edgeTestRelayTok, other); out != `{"resource_id":"res_relay1","sent":false}` {
		t.Fatalf("other tenant: %s", out)
	}
	if _, out := post(http.MethodPost, "/relay/edge/resources/res_nope/desired", edgeTestRelayTok, body); out != `{"resource_id":"res_nope","sent":false}` {
		t.Fatalf("unknown resource: %s", out)
	}
	// The resource key in the body is not trusted: the id picks the resource.
	lying := strings.Replace(body, `"resource_key":"relay1"`, `"resource_key":"sensor"`, 1)
	if _, out := post(http.MethodPost, path, edgeTestRelayTok, lying); out != `{"resource_id":"res_relay1","sent":true}` {
		t.Fatalf("lying key: %s", out)
	}
	if f := readFrame(t, ws); f["resource"] != "relay1" {
		t.Fatalf("frame went to %v", f["resource"])
	}
	if srv.SendEdgeDesired("ep_1", "res_relay1", json.RawMessage(`"x"`)) {
		t.Fatal("a non-object state must not be sent")
	}
}
