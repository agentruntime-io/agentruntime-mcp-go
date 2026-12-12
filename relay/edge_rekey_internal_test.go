package relay

// Phase 5: hello.device, rekey frames, the rekey route, cache drop on promotion and the enrollment_pending answer.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// rekeyBackend wraps the fake backend: its announce answer can carry a new key, and verify can answer promoted.
type rekeyBackend struct {
	*fakeEdgeBackend
	rekey string
}

func (b *rekeyBackend) Announce(ctx context.Context, ep EdgeEndpoint, a EdgeAnnouncement) (EdgeWelcome, error) {
	w, err := b.fakeEdgeBackend.Announce(ctx, ep, a)
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil && b.rekey != "" {
		w.Rekey = &EdgeRekey{Key: b.rekey}
	}
	return w, err
}

func (b *rekeyBackend) lastAnnounce() EdgeAnnouncement {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.announced[len(b.announced)-1]
}

func relayPost(t *testing.T, ts *httptest.Server, path, token, body string) (int, string) {
	t.Helper()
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

const rekeyHello = `{"v":2,"type":"hello","fw":"test-1.0","device":{"hardware_id":"aa:bb","lib":"edge-arduino/0.3.0","features":["rekey","ota"]},"capabilities":` + testCaps + `}`

func TestEdgeRekeyOnConnectAndAck(t *testing.T) {
	b := &rekeyBackend{fakeEdgeBackend: newFakeEdgeBackend(), rekey: "are_ep_1_newnewnew"}
	_, ts := newEdgeServer(t, b)
	before := time.Now()
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	sendJSON(t, ws, rekeyHello)
	if w := readFrame(t, ws); w["type"] != "welcome" {
		t.Fatalf("welcome: %v", w)
	}
	// The desired frames would come next; the fake has none, so the rekey frame follows the welcome.
	rk := readFrame(t, ws)
	if rk["type"] != "rekey" || rk["key"] != "are_ep_1_newnewnew" || !strings.HasPrefix(rk["id"].(string), "rk_") {
		t.Fatalf("rekey frame: %v", rk)
	}
	a := b.lastAnnounce()
	if !strings.Contains(string(a.Device), `"lib":"edge-arduino/0.3.0"`) || a.ConnectedAt.Before(before) || a.ConnectedAt.After(time.Now()) {
		t.Fatalf("announce: %+v", a)
	}
	// A wrong id is refused; the right one closes the socket with reason rekey.
	sendJSON(t, ws, `{"v":2,"type":"rekey_ack","id":"rk_other"}`)
	expectError(t, ws, "unknown_rekey")
	sendJSON(t, ws, map[string]any{"v": 2, "type": "rekey_ack", "id": rk["id"]})
	if f := readFrame(t, ws); f["type"] != "close" || f["reason"] != "rekey" {
		t.Fatalf("close: %v", f)
	}
	expectClosed(t, ws)
	edgeWaitFor(t, "offline rekey", func() bool {
		c, _, _, _ := b.snapshot()
		return len(c) == 2 && c[1].Status == EdgeOffline && c[1].Reason == "rekey"
	})
	if c, _, _, _ := b.snapshot(); !strings.Contains(string(c[0].Device), `"features":["rekey","ota"]`) {
		t.Fatalf("online report without the device block: %s", c[0].Device)
	}
}

func TestEdgeRekeyNotSentToClientWithoutFeature(t *testing.T) {
	b := &rekeyBackend{fakeEdgeBackend: newFakeEdgeBackend(), rekey: "are_ep_1_newnewnew"}
	srv, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts) // hello without a device block
	if srv.SendEdgeRekey("ep_1", "are_ep_1_other") {
		t.Fatal("rekey sent to a client that did not announce rekey")
	}
	sendJSON(t, ws, `{"v":2,"type":"ping","id":"p1"}`)
	if f := readFrame(t, ws); f["type"] != "pong" {
		t.Fatalf("the announce answer's key reached a client without rekey: %v", f)
	}
}

func TestEdgeHelloDeviceValidation(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)
	for _, dev := range []string{`[1]`, `{"features":"rekey"}`, `{"features":["Bad Name!"]}`, `{"lib":"` + strings.Repeat("x", 9000) + `"}`} {
		ws, _, err := dialEdge(t, ts, edgeTestKey)
		if err != nil {
			t.Fatal(err)
		}
		sendJSON(t, ws, `{"v":2,"type":"hello","fw":"1","device":`+dev+`,"capabilities":`+testCaps+`}`)
		expectError(t, ws, "invalid_hello")
		_ = ws.Close()
	}
}

func TestEdgeRekeyRoute(t *testing.T) {
	b := &rekeyBackend{fakeEdgeBackend: newFakeEdgeBackend()}
	_, ts := newEdgeServer(t, b)
	if code, _ := relayPost(t, ts, "/relay/edge/endpoints/ep_1/rekey", "", `{"key":"are_ep_1_abc"}`); code != 401 {
		t.Fatalf("no relay token: %d", code)
	}
	if code, body := relayPost(t, ts, "/relay/edge/endpoints/ep_1/rekey", edgeTestRelayTok, `{"key":"are_ep_1_abc"}`); code != 200 || !strings.Contains(body, `"sent":false`) {
		t.Fatalf("not connected: %d %s", code, body)
	}
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	sendJSON(t, ws, rekeyHello)
	readFrame(t, ws) // welcome
	for _, bad := range []string{`{}`, `{"key":"are_ep_2_abc"}`, `{"key":"are_ep_1_"}`, `nope`} {
		if code, _ := relayPost(t, ts, "/relay/edge/endpoints/ep_1/rekey", edgeTestRelayTok, bad); code != 400 {
			t.Fatalf("%s: %d", bad, code)
		}
	}
	code, body := relayPost(t, ts, "/relay/edge/endpoints/ep_1/rekey", edgeTestRelayTok, `{"key":"are_ep_1_fresh"}`)
	if code != 200 || !strings.Contains(body, `"sent":true`) {
		t.Fatalf("rekey: %d %s", code, body)
	}
	if f := readFrame(t, ws); f["type"] != "rekey" || f["key"] != "are_ep_1_fresh" {
		t.Fatalf("frame: %v", f)
	}
	// A pushed welcome never carries a key.
	if code, _ := relayPost(t, ts, "/relay/edge/endpoints/ep_1/welcome", edgeTestRelayTok, `{"resources":[],"rekey":{"key":"are_ep_1_sneaky"}}`); code != 200 {
		t.Fatal("welcome push")
	}
	if f := readFrame(t, ws); f["type"] != "welcome" {
		t.Fatalf("welcome: %v", f)
	}
	sendJSON(t, ws, `{"v":2,"type":"ping","id":"p2"}`)
	if f := readFrame(t, ws); f["type"] != "pong" {
		t.Fatalf("a pushed welcome sent a key: %v", f)
	}
}

func TestEdgeVerifyPromotionDropsCache(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, _ := newEdgeServer(t, b)
	ctx := context.Background()
	if _, err := srv.VerifyEdgeKey(ctx, edgeTestKey); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.VerifyEdgeKey(ctx, edgeTestKey); err != nil {
		t.Fatal(err)
	}
	if _, _, _, n := b.snapshot(); n != 1 {
		t.Fatalf("cached: %d verifies", n)
	}
	// The device proves its next key: control promotes it, and the old key's cached answer must go.
	b.mu.Lock()
	b.keys["are_ep_1_nextkey"] = EdgeIdentity{EndpointID: "ep_1", TenantID: "t1", Status: "active", KeySlot: "current", Promoted: true}
	delete(b.keys, edgeTestKey)
	b.mu.Unlock()
	id, err := srv.VerifyEdgeKey(ctx, "are_ep_1_nextkey")
	if err != nil || id.Promoted || id.KeySlot != EdgeKeySlotCurrent {
		t.Fatalf("promoted verify: %+v %v", id, err)
	}
	if _, err := srv.VerifyEdgeKey(ctx, edgeTestKey); err == nil {
		t.Fatal("old key still answered from the cache after promotion")
	}
	// The new key's answer is cached as current, not promoted again.
	b.mu.Lock()
	b.keys["are_ep_1_nextkey"] = EdgeIdentity{EndpointID: "ep_1", TenantID: "t1", Status: "active"}
	b.mu.Unlock()
	_, _, _, n0 := b.snapshot()
	if _, err := srv.VerifyEdgeKey(ctx, "are_ep_1_nextkey"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, n := b.snapshot(); n != n0 {
		t.Fatal("new key not cached")
	}
}

func TestEdgeEnrollmentPending(t *testing.T) {
	b := newFakeEdgeBackend()
	b.verifyErr = ErrEdgeEnrollmentPending
	_, ts := newEdgeServer(t, b)
	_, resp, err := dialEdge(t, ts, edgeTestKey)
	if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("pending: %v %v", resp, err)
	}
	body, _ := io.ReadAll(resp.Body)
	if strings.TrimSpace(string(body)) != "enrollment_pending" || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("body %q", body)
	}
	_ = json.Valid(body)
}

// loopRegistry says another task holds every endpoint and hands forwarded requests to that task's server.
type loopRegistry struct {
	localEdgeRegistry
	holder     *Server
	broadcasts *[]EdgeForwardRequest
}

func (loopRegistry) TaskID() string { return "me" }
func (loopRegistry) Owner(context.Context, string) (EdgeOwner, error) {
	return EdgeOwner{TaskID: "other", ConnID: "c1", Epoch: 1}, nil
}
func (l loopRegistry) Forward(ctx context.Context, _ string, req EdgeForwardRequest) (EdgeForwardReply, error) {
	return l.holder.handleEdgeForward(ctx, req), nil
}
func (l loopRegistry) Broadcast(_ context.Context, req EdgeForwardRequest) error {
	*l.broadcasts = append(*l.broadcasts, req)
	return nil
}

func TestEdgeRekeyAcrossTasks(t *testing.T) {
	holder, ts := newEdgeServer(t, newFakeEdgeBackend())
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	sendJSON(t, ws, rekeyHello)
	readFrame(t, ws) // welcome
	b := newFakeEdgeBackend()
	other, _ := newEdgeServer(t, b)
	var casts []EdgeForwardRequest
	if err := other.SetEdgeRegistry(loopRegistry{holder: holder, broadcasts: &casts}); err != nil {
		t.Fatal(err)
	}
	if !other.SendEdgeRekey("ep_1", "are_ep_1_viaother") {
		t.Fatal("rekey through the holding task not sent")
	}
	if f := readFrame(t, ws); f["type"] != "rekey" || f["key"] != "are_ep_1_viaother" {
		t.Fatalf("frame: %v", f)
	}
	// A promotion on this task asks every task to drop the endpoint's cached answers.
	b.mu.Lock()
	b.keys["are_ep_1_next"] = EdgeIdentity{EndpointID: "ep_1", TenantID: "t1", Status: "active", Promoted: true}
	b.mu.Unlock()
	if _, err := other.VerifyEdgeKey(context.Background(), "are_ep_1_next"); err != nil {
		t.Fatal(err)
	}
	if len(casts) != 1 || casts[0].Op != EdgeOpForget || casts[0].EndpointID != "ep_1" {
		t.Fatalf("broadcasts: %+v", casts)
	}
}
