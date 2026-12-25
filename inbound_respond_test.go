package agentruntimemcp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/agentruntime-io/agentruntime-mcp-go/connectortest"
)

// respondSpec answers a handshake with its challenge and ignores "noise" with the default 200.
func respondSpec(calls *atomic.Int32) InboundWebhookSpec {
	spec := testSpec()
	spec.Respond = func(r *http.Request, body []byte) *InboundReply {
		calls.Add(1)
		var in struct {
			Kind      string `json:"kind"`
			Challenge string `json:"challenge"`
		}
		_ = json.Unmarshal(body, &in)
		switch in.Kind {
		case "handshake":
			return &InboundReply{ContentType: "text/plain", Body: []byte(in.Challenge)}
		case "noise":
			return &InboundReply{}
		}
		return nil
	}
	return spec
}

func TestServeInboundWebhook_respond(t *testing.T) {
	const ok = `{"ok":true}`
	cases := []struct {
		name, vendorSecret, body, signWith string
		wantStatus                         int
		wantType, wantBody                 string
		wantCalls                          int32
		wantEvents                         int
	}{
		{"a handshake is answered and not posted", "s", `{"kind":"handshake","challenge":"abc"}`, "s", 200, "text/plain", "abc", 1, 0},
		{"an ignored delivery is a clean 200 and not posted", "s", `{"kind":"noise"}`, "s", 200, "application/json", ok, 1, 0},
		{"anything else goes on", "s", `{"kind":"thing"}`, "s", 200, "application/json", ok, 1, 1},
		{"a wrong signature never reaches the hook", "s", `{"kind":"handshake","challenge":"abc"}`, "other", 401, "", "", 0, 0},
		{"an empty secret never reaches the hook", "", `{"kind":"handshake","challenge":"abc"}`, "", 401, "", "", 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			fc := connectortest.NewFakeControl(t, map[string]any{
				"vendor_secret": tc.vendorSecret, "connection_id": "conn-1", "enabled": true, "tenant_id": "tenant-1",
			}, nil)
			t.Setenv("MCP_CONTROL_SERVER_URL", fc.Server.URL)
			t.Setenv("MCP_CONTROL_INTERNAL_TOKEN", connectortest.ConformanceInternalToken)
			r := httptest.NewRequest(http.MethodPost, "/acme/webhook/"+connectortest.ConformanceRouteToken, strings.NewReader(tc.body))
			r.Header.Set("X-Event", "thing.created")
			r.Header.Set(testSigHeader, testSign(tc.signWith, []byte(tc.body)))
			rec := httptest.NewRecorder()
			testMux(respondSpec(&calls)).ServeHTTP(rec, r)

			if rec.Code != tc.wantStatus || calls.Load() != tc.wantCalls || len(fc.Events()) != tc.wantEvents {
				t.Fatalf("status %d, %d hook calls, %d events; want %d, %d, %d",
					rec.Code, calls.Load(), len(fc.Events()), tc.wantStatus, tc.wantCalls, tc.wantEvents)
			}
			if tc.wantStatus == http.StatusOK && (rec.Header().Get("Content-Type") != tc.wantType || rec.Body.String() != tc.wantBody) {
				t.Fatalf("answer %q %q, want %q %q", rec.Header().Get("Content-Type"), rec.Body.String(), tc.wantType, tc.wantBody)
			}
			if tc.wantStatus != http.StatusOK && strings.Contains(rec.Body.String(), "abc") {
				t.Fatal("a refused call must not get its challenge back")
			}
		})
	}
}
