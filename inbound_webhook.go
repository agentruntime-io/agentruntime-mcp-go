package agentruntimemcp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const defaultInboundWebhookMaxBody = 1 << 20 // 1 MiB

// ConstantTimeEqual compares two secrets without leaking where they differ.
// Two empty strings are equal: callers must refuse an empty secret before comparing.
func ConstantTimeEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// ConnectorWebhookPath returns the public path of a connector webhook route:
// /{adapter}/webhook/{routeToken}.
func ConnectorWebhookPath(adapter, routeToken string) string {
	adapter = normalizeAdapterSlug(adapter)
	token := strings.Trim(strings.TrimSpace(routeToken), "/")
	if adapter == "" || token == "" {
		return ""
	}
	return fmt.Sprintf("/%s/webhook/%s", adapter, token)
}

// InboundWebhookSpec describes one connector's vendor webhook. ServeInboundWebhook turns it
// into the HTTP handler, so every connector gets the same route-token lookup, body cap,
// constant-time secret handling, idempotency key, hand-over to control and reply. Only what
// is vendor specific is written per connector: Verify, EventType and EventKey, Enrich when the
// vendor's webhook carries too little to start a workflow with, and Respond when the vendor
// sends calls that are answered but are no event.
type InboundWebhookSpec struct {
	// Adapter is the registry name (telegram, github, ...). The route is /{Adapter}/webhook/{route_token}.
	Adapter string
	// MaxBodyBytes caps the body; 0 means 1 MiB. It must match delivery.max_body_bytes in the manifest.
	MaxBodyBytes int64
	// Verify authenticates the vendor call against the secret and returns nil only when it is
	// genuine. It is never called with an empty secret.
	Verify func(r *http.Request, body []byte, vendorSecret string) error
	// Respond, when set, runs right after Verify accepted the call and may answer the vendor
	// directly: a non-nil reply is written with status 200 and nothing is posted to control. It
	// serves two needs of a genuine call that is not an event for a workflow: a setup handshake
	// that wants an answer in the body (Slack's url_verification challenge), and a delivery the
	// connector ignores on purpose (the bot's own message, an edit), which must get a clean 200
	// because vendors retry other answers and may switch the subscription off. nil goes on with
	// the delivery as usual. It never sees a call Verify refused, so a caller without the secret
	// gets no answer out of it.
	Respond func(r *http.Request, body []byte) *InboundReply
	// EventType returns the manifest event id of this delivery, or "" when the body is not a
	// recognised event (the delivery is then refused with 400 and nothing is posted).
	EventType func(r *http.Request, body []byte) string
	// EventKey returns the vendor's own delivery id, prefixed with the adapter name, so a
	// vendor retry maps to the same event and the platform drops the duplicate. When it
	// returns "" the key falls back to a digest of the body.
	EventKey func(r *http.Request, body []byte) string
	// Secret overrides which secret Verify receives. The default is the ingress vendor_secret.
	// payments-lk uses it to read the merchant key from the connection: its calls are signed
	// with that key, not with a secret the platform chose.
	Secret func(ctx context.Context, ingress TriggerIngress) (string, error)
	// Enrich, when set, runs after Verify and EventType accepted the delivery and before the
	// event is posted. It lets a connector whose vendor sends only metadata (Resend's
	// email.received carries no body or headers) fetch the rest with the connection's
	// credentials and post its own payload, event type and key instead of the vendor body.
	// A nil result, or an empty field of it, keeps what the vendor body gave. An error answers
	// 503 and posts nothing, so the vendor retries the delivery later: keep errors for what can
	// clear up (the vendor API down, a timeout), and let EventType refuse a body Enrich could
	// never read.
	Enrich func(ctx context.Context, ingress TriggerIngress, r *http.Request, body []byte) (*InboundEnrichment, error)
	// Env defaults to LoadTriggerEnv (read per request, so tests can point it at a fake).
	Env func() TriggerEnv
}

// InboundReply is a direct 200 answer to a verified vendor call that is not posted to control.
// The zero value answers {"ok":true}, the same as a posted event.
type InboundReply struct {
	// ContentType defaults to application/json.
	ContentType string
	// Body defaults to {"ok":true}.
	Body []byte
}

func writeInboundReply(w http.ResponseWriter, reply InboundReply) {
	if reply.ContentType == "" {
		reply.ContentType = "application/json"
	}
	if len(reply.Body) == 0 {
		reply.Body = []byte(`{"ok":true}`)
	}
	w.Header().Set("Content-Type", reply.ContentType)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(reply.Body)
}

// InboundEnrichment is what an Enrich hook returns for one verified delivery.
type InboundEnrichment struct {
	// Payload replaces the vendor body as the event payload ({{input.*}} in workflows, and what
	// trigger filters read). It must be a JSON object; nil keeps the vendor body.
	Payload json.RawMessage
	// EventType replaces the manifest event id EventType gave (for example an email the loop
	// guard sets aside goes to email.automated instead of email.received); "" keeps it.
	EventType string
	// EventKey replaces the event key; "" keeps the one EventKey (or the body digest) gave. It
	// must be stable across vendor retries of the same delivery, like EventKey.
	EventKey string
	// ChannelMessage is the shared "record a channel message" object (website-chat design 5A.3)
	// for a source whose manifest declares a channel. It is posted next to the payload as
	// channel_message; nil sends none. It must be a JSON object when set.
	ChannelMessage json.RawMessage
}

// MountInboundWebhook registers the handler for /{adapter}/webhook and /{adapter}/webhook/.
func MountInboundWebhook(mux *http.ServeMux, spec InboundWebhookSpec) {
	h := ServeInboundWebhook(spec)
	prefix := "/" + normalizeAdapterSlug(spec.Adapter) + "/webhook"
	mux.HandleFunc(prefix, h)
	mux.HandleFunc(prefix+"/", h)
}

// ServeInboundWebhook returns the handler for a connector's vendor webhook route.
//
// Order of work, and what the vendor sees:
//  1. only POST (405); the route token is the one path segment after /{adapter}/webhook/ (404)
//  2. body read under the cap (413)
//  3. the route token is resolved by control (404 unknown or off, 503 control unavailable)
//  4. an empty secret is refused (401), then the connector's Verify runs (401)
//  5. Respond, when set, may answer directly (200, nothing is posted)
//  6. the event type is named (400 when the connector does not recognise the delivery)
//  7. Enrich, when set, builds the payload, type, key and channel message (503 when it fails,
//     so the vendor retries)
//  8. the event is posted to control, which answers after committing it (502 when control
//     fails, so the vendor retries; 404/400 from control are passed on)
//  9. 200 {"ok":true}, also for a duplicate and for an event no trigger wants
func ServeInboundWebhook(spec InboundWebhookSpec) http.HandlerFunc {
	adapter := normalizeAdapterSlug(spec.Adapter)
	prefix := "/" + adapter + "/webhook/"
	maxBody := spec.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultInboundWebhookMaxBody
	}
	loadEnv := spec.Env
	if loadEnv == nil {
		loadEnv = LoadTriggerEnv
	}

	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		token := ""
		if strings.HasPrefix(r.URL.Path, prefix) {
			token = strings.TrimSpace(strings.TrimPrefix(r.URL.Path, prefix))
		}
		if token == "" || strings.Contains(token, "/") {
			http.Error(w, "unknown webhook route", http.StatusNotFound)
			return
		}

		if r.ContentLength > maxBody {
			http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
		if err != nil {
			http.Error(w, "failed to read body", http.StatusBadRequest)
			return
		}
		if int64(len(body)) > maxBody {
			http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		env := loadEnv()

		ingress, err := ResolveTriggerIngress(ctx, env, token)
		if err != nil {
			logError("%s webhook: ingress lookup failed: %v", adapter, err)
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		if ingress == nil {
			logWarn("%s webhook: route unknown to control, or its ingress is off", adapter)
			http.Error(w, "unknown webhook route", http.StatusNotFound)
			return
		}

		secret := strings.TrimSpace(ingress.VendorSecret)
		if spec.Secret != nil {
			s, err := spec.Secret(ctx, *ingress)
			if err != nil {
				logError("%s webhook: credential lookup failed (connection %s): %v", adapter, ingress.ConnectionID, err)
				http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
				return
			}
			secret = strings.TrimSpace(s)
		}
		if secret == "" {
			// Fail closed: an HMAC with an empty key is a valid HMAC, so a route without a
			// secret would accept anyone who guesses the URL.
			logWarn("%s webhook refused: no secret to verify against (connection %s)", adapter, ingress.ConnectionID)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if spec.Verify == nil {
			logError("%s webhook: no Verify configured", adapter)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if err := spec.Verify(r, body, secret); err != nil {
			logWarn("%s webhook refused: %v (connection %s)", adapter, err, ingress.ConnectionID)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		if spec.Respond != nil {
			if reply := spec.Respond(r, body); reply != nil {
				writeInboundReply(w, *reply)
				return
			}
		}

		eventType := ""
		if spec.EventType != nil {
			eventType = strings.TrimSpace(spec.EventType(r, body))
		}
		if eventType == "" {
			http.Error(w, "unrecognised event", http.StatusBadRequest)
			return
		}
		eventKey := ""
		if spec.EventKey != nil {
			eventKey = strings.TrimSpace(spec.EventKey(r, body))
		}
		if eventKey == "" {
			eventKey = adapter + "-sha256-" + BodyDigest(body)
		}

		ev := NewTriggerEvent(token, eventType, eventKey, r.Header.Get("Content-Type"), body)
		if spec.Enrich != nil {
			enriched, err := spec.Enrich(ctx, *ingress, r, body)
			if err == nil {
				err = applyEnrichment(&ev, enriched)
			}
			if err != nil {
				logError("%s webhook: enriching the event failed (connection %s): %v", adapter, ingress.ConnectionID, err)
				http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		if _, err := PostTriggerEvent(ctx, env, ev); err != nil {
			status, msg := triggerPostFailure(err)
			if status >= 500 {
				logError("%s webhook: handing the event to control failed (connection %s): %v", adapter, ingress.ConnectionID, err)
			} else {
				logWarn("%s webhook: control refused the event (connection %s): %v", adapter, ingress.ConnectionID, err)
			}
			http.Error(w, msg, status)
			return
		}

		writeInboundReply(w, InboundReply{})
	}
}

// applyEnrichment puts what an Enrich hook returned onto the event. The payload and the channel
// message must be JSON objects: control reads both as objects, and a connector bug must not post
// an event no trigger filter can read.
func applyEnrichment(ev *TriggerEvent, e *InboundEnrichment) error {
	if e == nil {
		return nil
	}
	if len(bytes.TrimSpace(e.Payload)) > 0 {
		obj, err := compactJSONObject(e.Payload)
		if err != nil {
			return fmt.Errorf("enriched payload: %w", err)
		}
		ev.Payload = obj
		ev.PayloadRaw = ""
		ev.ContentType = "application/json"
	}
	if len(bytes.TrimSpace(e.ChannelMessage)) > 0 {
		obj, err := compactJSONObject(e.ChannelMessage)
		if err != nil {
			return fmt.Errorf("channel message: %w", err)
		}
		ev.ChannelMessage = obj
	}
	if t := strings.TrimSpace(e.EventType); t != "" {
		ev.EventType = t
	}
	if k := strings.TrimSpace(e.EventKey); k != "" {
		ev.EventKey = k
	}
	return nil
}

// compactJSONObject returns raw compacted, or an error when it is not one JSON object.
func compactJSONObject(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	var probe map[string]json.RawMessage
	if len(trimmed) == 0 || trimmed[0] != '{' || json.Unmarshal(trimmed, &probe) != nil {
		return nil, errors.New("not a JSON object")
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, trimmed); err != nil {
		return nil, err
	}
	return json.RawMessage(buf.Bytes()), nil
}

// triggerPostFailure decides what the vendor is told when control did not accept an event. The vendor
// retries on 5xx, so everything that could clear up (control refusing this router, overloaded, slow,
// down) is a 502: a 4xx would be a permanent refusal and, for GitHub, the delivery would be lost.
//
// control's codes (contract 16.9): 403 "forbidden" is its own refusal of a disabled or paused ingress
// and is permanent (404 to the vendor); 403 "service_not_allowed" and 401 mean the router is not
// accepted (wrong token or service name) and are wiring faults to retry and fix; 404 is an unknown
// route; 413 and other 4xx are permanent. An unrecognised 403 is treated as a wiring fault.
func triggerPostFailure(err error) (int, string) {
	var pe *TriggerPostError
	if !errors.As(err, &pe) {
		return http.StatusBadGateway, "forward failed"
	}
	switch {
	case pe.Status == http.StatusNotFound:
		return http.StatusNotFound, "unknown webhook route"
	case pe.Status == http.StatusForbidden && controlErrorCode(pe.Body) == "forbidden":
		return http.StatusNotFound, "unknown webhook route"
	case pe.Status == http.StatusRequestEntityTooLarge:
		return http.StatusRequestEntityTooLarge, "payload too large"
	case pe.Status == http.StatusUnauthorized, pe.Status == http.StatusForbidden, pe.Status == http.StatusRequestTimeout,
		pe.Status == http.StatusTooEarly, pe.Status == http.StatusTooManyRequests, pe.Status >= 500:
		return http.StatusBadGateway, "forward failed"
	case pe.Status >= 400:
		return http.StatusBadRequest, "event refused"
	}
	return http.StatusBadGateway, "forward failed"
}

// controlErrorCode reads the "error" code of control's error envelope ({"error":"forbidden",...}).
func controlErrorCode(body string) string {
	var env struct {
		Error string `json:"error"`
	}
	if json.Unmarshal([]byte(body), &env) != nil {
		return ""
	}
	return env.Error
}

// BodyDigest is the first 32 hex characters of sha256(body): stable for a re-send of the same
// body, distinct for different bodies. Connectors use it for the event key when the vendor
// sends no delivery id.
func BodyDigest(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])[:32]
}
