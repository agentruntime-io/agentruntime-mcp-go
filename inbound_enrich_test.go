package agentruntimemcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/agentruntime-io/agentruntime-mcp-go/connectortest"
)

// enrichSpec is testSpec with an Enrich hook that "fetches" the full record the way Resend's
// connector fetches a received email: the vendor body names an id, the hook returns the payload
// workflows read, a type the hook may change and a key of its own.
func enrichSpec(fail *atomic.Bool) InboundWebhookSpec {
	spec := testSpec()
	// A connector that enriches names no event for a body it cannot read, so a broken delivery is
	// refused with 400 instead of failing enrichment (503) and being retried for hours.
	spec.EventType = func(r *http.Request, body []byte) string {
		if !json.Valid(body) {
			return ""
		}
		return r.Header.Get("X-Event")
	}
	spec.Enrich = func(ctx context.Context, ing TriggerIngress, r *http.Request, body []byte) (*InboundEnrichment, error) {
		if fail != nil && fail.Load() {
			return nil, errors.New("vendor API answered 500")
		}
		if ing.ConnectionID == "" || ing.TenantID == "" {
			return nil, errors.New("ingress context missing")
		}
		var in struct {
			ID int `json:"id"`
		}
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return &InboundEnrichment{
			Payload:   json.RawMessage(`{"adapter":"acme","id":7,"full":true}`),
			EventType: "thing.enriched",
			EventKey:  "acme:record-7",
		}, nil
	}
	return spec
}

func TestServeInboundWebhook_enrichConformance(t *testing.T) {
	var fail atomic.Bool
	connectortest.InboundWebhookConformance{
		Adapter:      "acme",
		Handler:      testMux(enrichSpec(&fail)),
		VendorSecret: "whsec-acme",
		Body:         []byte(`{"id":7,"kind":"thing"}`),
		Prepare: func(r *http.Request, body []byte) {
			r.Header.Set("X-Event", "thing.created")
			r.Header.Set("X-Delivery", "d-1")
		},
		Sign: func(r *http.Request, body []byte, secret string) {
			r.Header.Set(testSigHeader, testSign(secret, body))
		},
		WantEventType: "thing.enriched",
		WantEventKey:  "acme:record-7",
		WantPayload:   []byte(`{"adapter":"acme","id":7,"full":true}`),
		BreakEnrich: func(t *testing.T) {
			fail.Store(true)
			t.Cleanup(func() { fail.Store(false) })
		},
	}.Run(t)
}

// postEnriched sends one signed delivery for spec to a fresh fake control and returns the
// recorder and the posted events.
func postEnriched(t *testing.T, spec InboundWebhookSpec, body string) (*httptest.ResponseRecorder, []map[string]any) {
	t.Helper()
	fc := connectortest.NewFakeControl(t, map[string]any{
		"vendor_secret": "s", "connection_id": "conn-1", "enabled": true, "tenant_id": "tenant-1",
	}, nil)
	t.Setenv("MCP_CONTROL_SERVER_URL", fc.Server.URL)
	t.Setenv("MCP_CONTROL_INTERNAL_TOKEN", connectortest.ConformanceInternalToken)
	r := httptest.NewRequest(http.MethodPost, "/acme/webhook/"+connectortest.ConformanceRouteToken, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Event", "thing.created")
	r.Header.Set("X-Delivery", "d-1")
	r.Header.Set(testSigHeader, testSign("s", []byte(body)))
	rec := httptest.NewRecorder()
	testMux(spec).ServeHTTP(rec, r)
	return rec, fc.Events()
}

func TestServeInboundWebhook_enrichReplacesPayloadTypeAndKey(t *testing.T) {
	rec, events := postEnriched(t, enrichSpec(nil), `{"id":7}`)
	if rec.Code != http.StatusOK || len(events) != 1 {
		t.Fatalf("status %d, %d events", rec.Code, len(events))
	}
	ev := events[0]
	if ev["event_type"] != "thing.enriched" || ev["event_key"] != "acme:record-7" {
		t.Fatalf("type %v key %v: Enrich must override both", ev["event_type"], ev["event_key"])
	}
	want := map[string]any{"adapter": "acme", "id": float64(7), "full": true}
	if !reflect.DeepEqual(ev["payload"], want) {
		t.Fatalf("payload = %v, want %v", ev["payload"], want)
	}
	if ev["content_type"] != "application/json" {
		t.Fatalf("content_type = %v, want application/json for an enriched payload", ev["content_type"])
	}
	if _, has := ev["channel_message"]; has {
		t.Fatalf("no channel_message was returned, none may be posted: %v", ev)
	}
}

func TestServeInboundWebhook_enrichNilKeepsTheVendorEvent(t *testing.T) {
	spec := testSpec()
	var calls atomic.Int32
	spec.Enrich = func(context.Context, TriggerIngress, *http.Request, []byte) (*InboundEnrichment, error) {
		calls.Add(1)
		return nil, nil
	}
	rec, events := postEnriched(t, spec, `{"id":7}`)
	if rec.Code != http.StatusOK || len(events) != 1 || calls.Load() != 1 {
		t.Fatalf("status %d, %d events, %d calls", rec.Code, len(events), calls.Load())
	}
	ev := events[0]
	if ev["event_type"] != "thing.created" || ev["event_key"] != "acme-d-1" {
		t.Fatalf("type %v key %v: a nil enrichment keeps the vendor's", ev["event_type"], ev["event_key"])
	}
	if !reflect.DeepEqual(ev["payload"], map[string]any{"id": float64(7)}) {
		t.Fatalf("payload = %v, want the vendor body", ev["payload"])
	}
}

func TestServeInboundWebhook_enrichEmptyFieldsKeepTheVendorValues(t *testing.T) {
	spec := testSpec()
	spec.Enrich = func(context.Context, TriggerIngress, *http.Request, []byte) (*InboundEnrichment, error) {
		return &InboundEnrichment{Payload: json.RawMessage(`{"x":1}`)}, nil
	}
	_, events := postEnriched(t, spec, `{"id":7}`)
	if len(events) != 1 {
		t.Fatalf("%d events", len(events))
	}
	if events[0]["event_type"] != "thing.created" || events[0]["event_key"] != "acme-d-1" {
		t.Fatalf("empty type and key must keep the vendor's: %v", events[0])
	}
}

func TestServeInboundWebhook_enrichPostsChannelMessage(t *testing.T) {
	spec := testSpec()
	spec.Enrich = func(context.Context, TriggerIngress, *http.Request, []byte) (*InboundEnrichment, error) {
		return &InboundEnrichment{
			Payload:        json.RawMessage(`{"text":"hi"}`),
			ChannelMessage: json.RawMessage(`{ "channel": "email", "account": "support@reply.example", "sender": {"id": "a@example.com"}, "message": {"id": "<m@x>", "text": "hi"} }`),
		}, nil
	}
	_, events := postEnriched(t, spec, `{"id":7}`)
	if len(events) != 1 {
		t.Fatalf("%d events", len(events))
	}
	cm, ok := events[0]["channel_message"].(map[string]any)
	if !ok || cm["channel"] != "email" || cm["account"] != "support@reply.example" {
		t.Fatalf("channel_message = %v", events[0]["channel_message"])
	}
	if events[0]["channel"] != nil {
		t.Fatalf("channel must stay null for a connector event: %v", events[0]["channel"])
	}
}

func TestServeInboundWebhook_enrichErrorIs503AndPostsNothing(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	rec, events := postEnriched(t, enrichSpec(&fail), `{"id":7}`)
	if rec.Code != http.StatusServiceUnavailable || len(events) != 0 {
		t.Fatalf("status %d, %d events: a failed enrichment must answer 503 and post nothing", rec.Code, len(events))
	}
}

func TestServeInboundWebhook_enrichMustReturnObjects(t *testing.T) {
	for name, e := range map[string]*InboundEnrichment{
		"payload array":          {Payload: json.RawMessage(`[1,2]`)},
		"payload string":         {Payload: json.RawMessage(`"text"`)},
		"payload broken":         {Payload: json.RawMessage(`{"a":`)},
		"channel message scalar": {ChannelMessage: json.RawMessage(`42`)},
	} {
		t.Run(name, func(t *testing.T) {
			spec := testSpec()
			spec.Enrich = func(context.Context, TriggerIngress, *http.Request, []byte) (*InboundEnrichment, error) {
				return e, nil
			}
			rec, events := postEnriched(t, spec, `{"id":7}`)
			if rec.Code != http.StatusServiceUnavailable || len(events) != 0 {
				t.Fatalf("status %d, %d events: a payload that is not an object must not be posted", rec.Code, len(events))
			}
		})
	}
}

func TestServeInboundWebhook_enrichNeverRunsOnARefusedDelivery(t *testing.T) {
	spec := testSpec()
	var calls atomic.Int32
	spec.Enrich = func(context.Context, TriggerIngress, *http.Request, []byte) (*InboundEnrichment, error) {
		calls.Add(1)
		return nil, nil
	}
	fc := connectortest.NewFakeControl(t, map[string]any{"vendor_secret": "s", "connection_id": "c", "enabled": true}, nil)
	t.Setenv("MCP_CONTROL_SERVER_URL", fc.Server.URL)
	t.Setenv("MCP_CONTROL_INTERNAL_TOKEN", connectortest.ConformanceInternalToken)
	h := testMux(spec)

	// wrong signature: Verify refuses before Enrich could spend a vendor API call
	r := httptest.NewRequest(http.MethodPost, "/acme/webhook/"+connectortest.ConformanceRouteToken, strings.NewReader(`{"id":7}`))
	r.Header.Set("X-Event", "thing.created")
	r.Header.Set(testSigHeader, testSign("wrong", []byte(`{"id":7}`)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status %d", rec.Code)
	}
	// unrecognised event: refused before Enrich
	r = httptest.NewRequest(http.MethodPost, "/acme/webhook/"+connectortest.ConformanceRouteToken, strings.NewReader(`{"id":7}`))
	r.Header.Set(testSigHeader, testSign("s", []byte(`{"id":7}`)))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d", rec.Code)
	}
	if calls.Load() != 0 || len(fc.Events()) != 0 {
		t.Fatalf("Enrich ran %d times, %d events: it must only see verified, recognised deliveries", calls.Load(), len(fc.Events()))
	}
}
