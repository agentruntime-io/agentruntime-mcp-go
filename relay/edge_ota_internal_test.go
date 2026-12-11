package relay

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
)

// otaBackend adds Phase 5 part C to the fake: the announce answer carries an offer, ota_status is recorded and may
// ask for a cancel.
type otaBackend struct {
	*fakeEdgeBackend
	mu       sync.Mutex
	offer    json.RawMessage
	rekey    *EdgeRekey
	announce []EdgeAnnouncement
	statuses []EdgeOTAStatus
	cancelID string
}

func (b *otaBackend) Announce(ctx context.Context, ep EdgeEndpoint, a EdgeAnnouncement) (EdgeWelcome, error) {
	w, err := b.fakeEdgeBackend.Announce(ctx, ep, a)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.announce = append(b.announce, a)
	w.OTA, w.Rekey = b.offer, b.rekey
	return w, err
}

func (b *otaBackend) OTAStatus(ctx context.Context, ep EdgeEndpoint, st EdgeOTAStatus) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.statuses = append(b.statuses, st)
	return st.ID == b.cancelID, nil
}

func (b *otaBackend) snap() ([]EdgeAnnouncement, []EdgeOTAStatus) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]EdgeAnnouncement(nil), b.announce...), append([]EdgeOTAStatus(nil), b.statuses...)
}

const testOffer = `{"type":"ota","id":"rt_1","url":"/v1/edge/firmware/rt_1","manifest":"{\"v\":1}","sig":"MEUCIQ==","ttl_ms":600000}`

func TestEdgeOTAHelloDeviceAndOfferOnConnect(t *testing.T) {
	b := &otaBackend{fakeEdgeBackend: newFakeEdgeBackend(), offer: json.RawMessage(testOffer)}
	_, ts := newEdgeServer(t, b)
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	sendJSON(t, ws, `{"v":1,"type":"hello","fw":"1.4.0","capabilities":`+testCaps+`,
 "device":{"hardware_id":"aa:bb","lib":"edge-arduino/0.5.0","features":["ota"],"ota":{"product":"pump-ctl","target":"esp32","key_ids":["k_0123456789abcdef"],"security_version":3,"slot_bytes":1310720}},
 "ota":{"id":"rt_0","result":"booted"}}`)
	if w := readFrame(t, ws); w["type"] != "welcome" {
		t.Fatalf("welcome: %v", w)
	}
	f := readFrame(t, ws)
	if f["type"] != "ota" || f["v"] != float64(1) || f["id"] != "rt_1" || f["url"] != "/v1/edge/firmware/rt_1" || f["ttl_ms"] != float64(600000) {
		t.Fatalf("offer frame: %v", f)
	}
	an, _ := b.snap()
	if len(an) != 1 || an[0].OTAResult == nil || an[0].OTAResult.ID != "rt_0" || an[0].OTAResult.Result != "booted" ||
		!strings.Contains(string(an[0].Device), `"pump-ctl"`) || an[0].FirmwareVersion != "1.4.0" {
		t.Fatalf("announcement: %+v", an)
	}
}

func TestEdgeOTAOfferNotSentWithRekey(t *testing.T) {
	b := &otaBackend{fakeEdgeBackend: newFakeEdgeBackend(), offer: json.RawMessage(testOffer), rekey: &EdgeRekey{Key: edgeTestKey + "0"}}
	_, ts := newEdgeServer(t, b)
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	sendJSON(t, ws, `{"v":1,"type":"hello","fw":"1","capabilities":`+testCaps+`,"device":{"features":["rekey","ota"]}}`)
	if w := readFrame(t, ws); w["type"] != "welcome" {
		t.Fatalf("welcome: %v", w)
	}
	if f := readFrame(t, ws); f["type"] == "ota" {
		t.Fatalf("offer sent next to a rekey: %v", f)
	}
}

func TestEdgeOTAHelloRefusals(t *testing.T) {
	b := &otaBackend{fakeEdgeBackend: newFakeEdgeBackend()}
	_, ts := newEdgeServer(t, b)
	for _, extra := range []string{
		`"ota":{"id":"rt_1","result":"maybe"}`,
		`"ota":{"result":"booted"}`,
		`"ota":[1]`,
	} {
		ws, _, err := dialEdge(t, ts, edgeTestKey)
		if err != nil {
			t.Fatal(err)
		}
		sendJSON(t, ws, `{"v":1,"type":"hello","fw":"1","capabilities":`+testCaps+`,`+extra+`}`)
		expectError(t, ws, "invalid_hello")
		_ = ws.Close()
	}
}

func TestEdgeOTAStatusFrames(t *testing.T) {
	b := &otaBackend{fakeEdgeBackend: newFakeEdgeBackend(), cancelID: "rt_9"}
	_, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts)
	sendJSON(t, ws, `{"v":1,"type":"ota_status","id":"rt_1","status":"downloading","pct":40}`)
	sendJSON(t, ws, `{"v":1,"type":"ota_status","id":"rt_1","status":"failed","error":"hash_mismatch"}`)
	sendJSON(t, ws, `{"v":1,"type":"ota_status","id":"rt_1","status":"deferred","retry_after_s":120}`)
	edgeWaitFor(t, "statuses", func() bool { _, st := b.snap(); return len(st) == 3 })
	_, st := b.snap()
	if st[0].Pct == nil || *st[0].Pct != 40 || st[1].Error != "hash_mismatch" || st[2].RetryAfterS == nil || *st[2].RetryAfterS != 120 {
		t.Fatalf("statuses: %+v", st)
	}
	// Invalid frames are refused with an error frame.
	sendJSON(t, ws, `{"v":1,"type":"ota_status","id":"rt_1"}`)
	expectError(t, ws, "invalid_ota_status")
	sendJSON(t, ws, `{"v":1,"type":"ota_status","id":"rt_1","status":"failed","error":"`+strings.Repeat("e", 65)+`"}`)
	expectError(t, ws, "invalid_ota_status")
	// The backend says the update was cancelled: the relay sends ota_cancel.
	sendJSON(t, ws, `{"v":1,"type":"ota_status","id":"rt_9","status":"downloading","pct":10}`)
	if f := readFrame(t, ws); f["type"] != "ota_cancel" || f["id"] != "rt_9" || f["v"] != float64(1) {
		t.Fatalf("cancel: %v", f)
	}
}

func TestEdgeOTAStatusWithoutOTABackend(t *testing.T) {
	_, ts := newEdgeServer(t, newFakeEdgeBackend())
	ws, _ := connectReady(t, ts)
	sendJSON(t, ws, `{"v":1,"type":"ota_status","id":"rt_1","status":"accepted"}`)
	expectError(t, ws, "unsupported")
}

func TestEdgeOTAStatusRateLimit(t *testing.T) {
	b := &otaBackend{fakeEdgeBackend: newFakeEdgeBackend()}
	_, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts)
	for i := 0; i < 30; i++ {
		sendJSON(t, ws, `{"v":1,"type":"ota_status","id":"rt_1","status":"downloading","pct":1}`)
	}
	sendJSON(t, ws, `{"v":1,"type":"ping","id":"p"}`)
	if f := readFrame(t, ws); f["type"] != "pong" {
		t.Fatalf("pong: %v", f)
	}
	edgeWaitFor(t, "some statuses", func() bool { _, st := b.snap(); return len(st) > 0 })
	if _, st := b.snap(); len(st) > 2*edgeOTAStatusPerSecond {
		t.Fatalf("rate limit let %d through", len(st))
	}
}

func TestEdgeOTAPushRoute(t *testing.T) {
	b := &otaBackend{fakeEdgeBackend: newFakeEdgeBackend()}
	_, ts := newEdgeServer(t, b)
	post := func(path, token, body string) (int, map[string]any) {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+path, strings.NewReader(body))
		if token != "" {
			req.Header.Set(RelayTokenHeader, token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		out := map[string]any{}
		_ = json.Unmarshal(raw, &out)
		return resp.StatusCode, out
	}
	if code, _ := post("/relay/edge/endpoints/ep_1/ota", "", testOffer); code != 401 {
		t.Fatalf("no relay token: %d", code)
	}
	// Not connected: 200, not pushed.
	if code, out := post("/relay/edge/endpoints/ep_1/ota", edgeTestRelayTok, testOffer); code != 200 || out["pushed"] != false {
		t.Fatalf("not connected: %d %v", code, out)
	}
	ws, _ := connectReady(t, ts)
	for _, bad := range []string{
		`{"type":"ota","id":"rt_1"}`,
		`{"type":"ota","id":"rt_1","url":"https://evil.example/x","manifest":"m","sig":"s","ttl_ms":1}`,
		`{"type":"ota","id":"rt_1","url":"/v1/edge/firmware/rt_1","manifest":"` + strings.Repeat("m", 1025) + `","sig":"s","ttl_ms":1}`,
		`{"type":"ota","id":"rt_1","url":"/v1/edge/firmware/rt_1","manifest":"m","sig":"s","ttl_ms":0}`,
		`{"type":"command","id":"rt_1"}`,
		`{"type":"ota_cancel"}`,
		`not json`,
	} {
		if code, _ := post("/relay/edge/endpoints/ep_1/ota", edgeTestRelayTok, bad); code != 400 {
			t.Fatalf("%s: %d", bad, code)
		}
	}
	// Another workspace's tenant id: not pushed.
	other := strings.Replace(testOffer, `{"type"`, `{"tenant_id":"t_other","type"`, 1)
	if code, out := post("/relay/edge/endpoints/ep_1/ota", edgeTestRelayTok, other); code != 200 || out["pushed"] != false {
		t.Fatalf("other tenant: %d %v", code, out)
	}
	if code, out := post("/relay/edge/endpoints/ep_1/ota", edgeTestRelayTok, testOffer); code != 200 || out["pushed"] != true {
		t.Fatalf("push: %d %v", code, out)
	}
	if f := readFrame(t, ws); f["type"] != "ota" || f["manifest"] != `{"v":1}` || f["sig"] != "MEUCIQ==" {
		t.Fatalf("pushed frame: %v", f)
	}
	if code, out := post("/relay/edge/endpoints/ep_1/ota", edgeTestRelayTok, `{"type":"ota_cancel","id":"rt_1","url":"ignored"}`); code != 200 || out["pushed"] != true {
		t.Fatalf("cancel push: %d %v", code, out)
	}
	if f := readFrame(t, ws); f["type"] != "ota_cancel" || f["id"] != "rt_1" || f["url"] != nil {
		t.Fatalf("cancel frame: %v", f)
	}
}
