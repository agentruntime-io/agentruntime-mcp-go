package agentruntimemcp

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// bridgeTo runs one tools/call through the bridge, with a control that sends it to upstream, and returns the answer.
func bridgeTo(t *testing.T, upstream string, control http.HandlerFunc) map[string]any {
	t.Helper()
	if control == nil {
		control = func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{"config": map[string]any{}, "bridge": map[string]any{"upstream_url": upstream}})
		}
	}
	ctl := httptest.NewServer(control)
	defer ctl.Close()
	t.Setenv("MCP_CONTROL_SERVER_URL", ctl.URL)
	req := httptest.NewRequest(http.MethodPost, BridgeMountPath,
		strings.NewReader(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"refund","arguments":{}}}`))
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	bridgeHTTPHandler(rec, req)
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || rec.Code != http.StatusOK || out["id"] != float64(7) {
		t.Fatalf("HTTP %d %s", rec.Code, rec.Body)
	}
	return out
}

func outcomeOf(out map[string]any) string {
	e, _ := out["error"].(map[string]any)
	d, _ := e["data"].(map[string]any)
	s, _ := d["outcome"].(string)
	return s
}

// Every failure of the bridge's own request says whether the tool may have run.
func TestBridge_failedForwardSaysItsOutcome(t *testing.T) {
	answer := func(status int, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}
	}
	for name, c := range map[string]struct {
		upstream http.HandlerFunc
		want     string
	}{
		"connection cut": {func(w http.ResponseWriter, _ *http.Request) {
			conn, _, _ := w.(http.Hijacker).Hijack()
			_ = conn.Close()
		}, OutcomeUnknown},
		"502":            {answer(502, "bad gateway"), OutcomeUnknown},
		"503":            {answer(503, ""), OutcomeUnknown},
		"504":            {answer(504, ""), OutcomeUnknown},
		"not JSON":       {answer(200, "event: message\ndata: {}\n\n"), OutcomeUnknown},
		"cut short":      {answer(200, `{"jsonrpc":"2.0","result":{`), OutcomeUnknown},
		"empty":          {answer(200, ""), OutcomeUnknown},
		"without result": {answer(200, `{"jsonrpc":"2.0","id":7}`), OutcomeUnknown},
		"400":            {answer(400, "bad order"), OutcomeAnswered},
		"500":            {answer(500, "boom"), OutcomeAnswered},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(c.upstream)
			defer srv.Close()
			out := bridgeTo(t, srv.URL, nil)
			if got := outcomeOf(out); got != c.want {
				t.Fatalf("outcome %q, want %q (%v)", got, c.want, out)
			}
		})
	}
}

// Nothing was forwarded: no connection to the upstream, control refusing the call, no upstream URL.
func TestBridge_notForwarded(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := "http://" + ln.Addr().String()
	_ = ln.Close()
	if out := bridgeTo(t, closed, nil); outcomeOf(out) != OutcomeNotSent {
		t.Fatalf("connection refused: %v", out)
	}
	tlsOnly := httptest.NewTLSServer(http.NotFoundHandler()) // a certificate nobody trusts
	defer tlsOnly.Close()
	if out := bridgeTo(t, tlsOnly.URL, nil); outcomeOf(out) != OutcomeNotSent {
		t.Fatalf("untrusted certificate: %v", out)
	}
	out := bridgeTo(t, "", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"message":"the agent cannot act right now"}`)
	})
	if e := out["error"].(map[string]any); outcomeOf(out) != OutcomeNotSent || e["message"] != "the agent cannot act right now" {
		t.Fatalf("control refuses: %v", out)
	}
	if out := bridgeTo(t, "", nil); outcomeOf(out) != OutcomeNotSent {
		t.Fatalf("no upstream url: %v", out)
	}
}

// The upstream's own answers go through as they are: a result, and a JSON-RPC error, which used to become an empty
// result (a refused call that looked done).
func TestBridge_upstreamAnswersPassThrough(t *testing.T) {
	for body, want := range map[string]string{
		`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"ok"}]}}`:                             `"result":{"content":[{"text":"ok","type":"text"}]}`,
		`{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"order is required","data":{"field":"order"}}}`: `"error":{"code":-32602,"data":{"field":"order"},"message":"order is required"}`,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) }))
		raw, _ := json.Marshal(bridgeTo(t, srv.URL, nil))
		srv.Close()
		if !strings.Contains(string(raw), want) {
			t.Errorf("got %s, want %s", raw, want)
		}
	}
}

// The Composio adapter says the same about its request to Composio.
func TestComposioCall_failureOutcome(t *testing.T) {
	payload := &ControlPayload{Config: ConfigView{"composio_api_key": "k", "composio_user_id": "u"}}
	data := map[string]any{"params": map[string]any{"name": "gmail_send"}}
	call := func(h http.HandlerFunc) string {
		srv := httptest.NewServer(h)
		defer srv.Close()
		was := composioAPIBase
		composioAPIBase = srv.URL
		defer func() { composioAPIBase = was }()
		_, err := composioCallTool(payload, map[string]any{}, data)
		if err == nil {
			t.Fatal("no error")
		}
		s, _ := forwardErr(err).Data["outcome"].(string)
		return s
	}
	status := func(code int, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code); _, _ = io.WriteString(w, body) }
	}
	for want, hs := range map[string][]http.HandlerFunc{
		OutcomeUnknown:  {status(502, ""), status(200, "<html>")},
		OutcomeAnswered: {status(400, "missing field"), status(500, "")},
	} {
		for i, h := range hs {
			if got := call(h); got != want {
				t.Errorf("%s case %d: %q", want, i, got)
			}
		}
	}
	if _, err := composioCallTool(&ControlPayload{}, map[string]any{}, data); err == nil || forwardErr(err).Data["outcome"] != OutcomeNotSent {
		t.Fatalf("no api key: %v", err)
	}
}
