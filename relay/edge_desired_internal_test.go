package relay

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// outcomeBackend adds desired states to the fake's announce answer.
type outcomeBackend struct {
	*fakeEdgeBackend
	desired map[string]json.RawMessage
}

func (b *outcomeBackend) Announce(ctx context.Context, ep EdgeEndpoint, a EdgeAnnouncement) (EdgeWelcome, error) {
	w, err := b.fakeEdgeBackend.Announce(ctx, ep, a)
	w.Desired = b.desired
	return w, err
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
	}
	b.recheck = []EdgeRecheck{{ID: "cmd_a", Seq: 4, Generation: 1, Boot: 2, Tracking: "journal"}, {ID: ""}, {ID: "cmd_b", Seq: 5, Generation: 1, Boot: 2, Tracking: "volatile"}, {ID: "cmd_a", Seq: 9}}
	_, ts := newEdgeServer(t, b)
	ws, w := connectReady(t, ts)
	if got := frameJSON(t, map[string]any{"recheck": w["recheck"]}); got != `{"recheck":[{"boot":2,"generation":1,"id":"cmd_a","seq":4,"tracking":"journal"},{"boot":2,"generation":1,"id":"cmd_b","seq":5,"tracking":"volatile"}]}` {
		t.Fatalf("welcome recheck %s", got)
	}
	if _, ok := w["desired"]; ok {
		t.Fatalf("desired states go in their own frames, not in welcome: %v", w)
	}
	want := []string{
		`{"resource":"relay1","state":{"relay":true},"type":"desired","v":2}`,
		`{"resource":"sensor","state":{"rate":5},"type":"desired","v":2}`,
	}
	for _, wf := range want {
		if got := frameJSON(t, readFrame(t, ws)); got != wf {
			t.Fatalf("desired frame\n got %s\nwant %s", got, wf)
		}
	}

	// The device answers a rechecked id with an outcome: the backend gets the report, with the item's seq.
	sendJSON(t, ws, `{"v":2,"type":"outcome","id":"cmd_b","seq":5,"status":"done","result":{"relay":true}}`)
	edgeWaitFor(t, "recheck outcome", func() bool { return len(b.reportsSnapshot()) == 1 })
	if r := b.reportsSnapshot()[0]; r.ID != "cmd_b" || r.Seq != 5 || r.Report != EdgeReportDone || string(r.Result) != `{"relay":true}` {
		t.Fatalf("report %+v", r)
	}
}

func TestEdgeLateAckGoesToCommandReport(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	ws, w := connectReady(t, ts)
	res := srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: "cmd_late", Resource: "relay1", Command: "set_relay", Seq: 17, Epoch: int64(w["epoch"].(float64)),
		Args: json.RawMessage(`{"on":true}`), Timeout: 50 * time.Millisecond, TTL: time.Second})
	if res.Status != EdgeCommandUnknown || res.UnknownReason != EdgeUnknownNoAck {
		t.Fatalf("no ack in time: %+v", res)
	}
	if f := readFrame(t, ws); f["type"] != "command" || f["id"] != "cmd_late" {
		t.Fatalf("command frame %v", f)
	}
	sendJSON(t, ws, `{"v":2,"type":"ack","id":"cmd_late","status":"failed","error":"jammed","recorded":false}`)
	edgeWaitFor(t, "late report", func() bool { return len(b.reportsSnapshot()) == 1 })
	if r := b.reportsSnapshot()[0]; r.Report != EdgeReportFailed || r.Error != "jammed" || r.Seq != 17 || r.Recorded == nil || *r.Recorded {
		t.Fatalf("late report %+v", r)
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
	if got := frameJSON(t, readFrame(t, ws)); got != `{"resource":"relay1","state":{"relay":true},"type":"desired","v":2}` {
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
