package relay

import (
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

// RouterEnv is relay configuration for the go-connectors router process.
// One canonical variable per setting — no fallbacks.
type RouterEnv struct {
	// AgentRuntime base URL for harness worker-online / run-complete callbacks.
	// Example: https://api.agentruntime.io or http://127.0.0.1:8001
	OrchestratorURL string

	// Control Service base URL for MCP instance connect/disconnect callbacks.
	// Example: https://control.agentruntime.io or http://localhost:8002
	ControlURL string

	// X-Internal-Token for orchestrator and Control callbacks (same platform token).
	InternalToken string

	// Public HTTPS base for self-hosted MCP canonical_url (no path suffix).
	// Example: https://router.agentruntime.io or http://127.0.0.1:8340
	PublicBaseURL string

	// Static relay token (RELAY_AUTH_TOKEN), required on every relay route: WSS connect, MCP forward, harness
	// run and pick. Callers send it as Authorization: Bearer <token> or X-Relay-Token. Harness connect also
	// takes a user token when RELAY_USER_JWT_* is set (see UserJWTFromEnv). When no credential is configured
	// the relay rejects every request (fail closed).
	AuthToken string

	// Edge MCP limits (0 = the defaults): RELAY_EDGE_MCP_FRAME_BYTES caps mcp_request and mcp_response frames of
	// connections that serve a local MCP server (default 4 MB); RELAY_EDGE_MCP_CONCURRENCY caps MCP calls in
	// flight per endpoint (default 4).
	EdgeMCPFrameBytes  int
	EdgeMCPConcurrency int

	// Edge MQTT listeners (Phase 4), both off by default: RELAY_EDGE_MQTT_WEBSOCKET=true serves MQTT over WebSocket
	// at EdgeMQTTPath on the router's own listener; RELAY_EDGE_MQTT_ADDR (e.g. ":1883") opens a plain MQTT TCP
	// listener for a TLS-terminating network load balancer (never expose it directly).
	EdgeMQTTWebSocket bool
	EdgeMQTTAddr      string

	// Edge reliability (0 = the defaults): RELAY_EDGE_DRAIN_WINDOW_S is the drain's in-flight window in seconds
	// (default 10, at most 20), RELAY_EDGE_RECONNECT_SPREAD_S the spread of the reconnect hints in close frames
	// (default 20), RELAY_EDGE_REPLAY_PER_S the server-wide replayed-record rate (default 500).
	EdgeDrainWindowS     int
	EdgeReconnectSpreadS int
	EdgeReplayPerSecond  int
	// Edge heartbeat limits in seconds (0 = the defaults 120, 30 and 240): RELAY_EDGE_HEARTBEAT_DEFAULT_S,
	// RELAY_EDGE_HEARTBEAT_MIN_S, RELAY_EDGE_HEARTBEAT_MAX_S.
	EdgeHeartbeatDefaultS int
	EdgeHeartbeatMinS     int
	EdgeHeartbeatMaxS     int
}

// UserJWTFromEnv reads the settings for verifying an IDE user's platform access token on harness connect:
// RELAY_USER_JWT_ISSUER (the sign-in issuer, e.g. https://id.agentruntime.io/d/ar-users), RELAY_USER_JWT_AUDIENCE
// (e.g. https://mcp.agentruntime.io, the audience of the platform's access tokens) and, optionally,
// RELAY_USER_JWT_JWKS_URL. When the JWKS URL is empty the key set comes from the issuer's OIDC discovery document.
// They are separate from the MCP OAuth settings on purpose: setting those would also turn on OAuth for every
// adapter route. The issuer and audience are needed; without them, ok is false and harness connect takes the relay token only.
func UserJWTFromEnv() (issuer, audience, jwksURL string, ok bool) {
	issuer = trimURL(os.Getenv("RELAY_USER_JWT_ISSUER"))
	audience = strings.TrimSpace(os.Getenv("RELAY_USER_JWT_AUDIENCE"))
	jwksURL = strings.TrimSpace(os.Getenv("RELAY_USER_JWT_JWKS_URL"))
	if issuer == "" && audience == "" && jwksURL == "" {
		return "", "", "", false
	}
	if issuer == "" || audience == "" {
		log.Printf("relay: RELAY_USER_JWT_ISSUER and RELAY_USER_JWT_AUDIENCE must both be set; user-token auth on harness connect is off")
		return "", "", "", false
	}
	return issuer, audience, jwksURL, true
}

// LoadRouterEnv reads relay env vars from the router process environment.
func LoadRouterEnv() RouterEnv {
	env := RouterEnv{
		OrchestratorURL: trimURL(os.Getenv("HARNESS_ORCHESTRATOR_URL")),
		ControlURL:      trimURL(os.Getenv("MCP_CONTROL_SERVER_URL")),
		InternalToken:   strings.TrimSpace(os.Getenv("MCP_CONTROL_INTERNAL_TOKEN")),
		PublicBaseURL:   trimURL(os.Getenv("RELAY_PUBLIC_BASE_URL")),
		AuthToken:       strings.TrimSpace(os.Getenv("RELAY_AUTH_TOKEN")),

		EdgeMCPFrameBytes:  positiveIntEnv("RELAY_EDGE_MCP_FRAME_BYTES"),
		EdgeMCPConcurrency: positiveIntEnv("RELAY_EDGE_MCP_CONCURRENCY"),

		EdgeMQTTWebSocket: boolEnv("RELAY_EDGE_MQTT_WEBSOCKET"),
		EdgeMQTTAddr:      strings.TrimSpace(os.Getenv("RELAY_EDGE_MQTT_ADDR")),

		EdgeDrainWindowS:     positiveIntEnv("RELAY_EDGE_DRAIN_WINDOW_S"),
		EdgeReconnectSpreadS: positiveIntEnv("RELAY_EDGE_RECONNECT_SPREAD_S"),
		EdgeReplayPerSecond:  positiveIntEnv("RELAY_EDGE_REPLAY_PER_S"),

		EdgeHeartbeatDefaultS: positiveIntEnv("RELAY_EDGE_HEARTBEAT_DEFAULT_S"),
		EdgeHeartbeatMinS:     positiveIntEnv("RELAY_EDGE_HEARTBEAT_MIN_S"),
		EdgeHeartbeatMaxS:     positiveIntEnv("RELAY_EDGE_HEARTBEAT_MAX_S"),
	}
	warnDeprecatedRouterEnv()
	return env
}

// ServerConfigFromEnv builds relay ServerConfig from LoadRouterEnv.
func ServerConfigFromEnv() ServerConfig {
	env := LoadRouterEnv()
	cfg := ServerConfig{
		AuthToken:          env.AuthToken,
		PublicBaseURL:      env.PublicBaseURL,
		EdgeMCPFrameBytes:  env.EdgeMCPFrameBytes,
		EdgeMCPConcurrency: env.EdgeMCPConcurrency,
		EdgeMQTTWebSocket:  env.EdgeMQTTWebSocket,
		EdgeMQTTAddr:       env.EdgeMQTTAddr,

		EdgeDrainWindow:     time.Duration(env.EdgeDrainWindowS) * time.Second,
		EdgeReconnectSpread: time.Duration(env.EdgeReconnectSpreadS) * time.Second,
		EdgeReplayPerSecond: env.EdgeReplayPerSecond,

		EdgeHeartbeatDefault: time.Duration(env.EdgeHeartbeatDefaultS) * time.Second,
		EdgeHeartbeatMin:     time.Duration(env.EdgeHeartbeatMinS) * time.Second,
		EdgeHeartbeatMax:     time.Duration(env.EdgeHeartbeatMaxS) * time.Second,
	}
	if env.OrchestratorURL != "" {
		cfg.OrchestratorCallback = NewOrchestratorCallback(env.OrchestratorURL, env.InternalToken)
	}
	if env.ControlURL != "" {
		cfg.ControlCallback = NewControlCallback(env.ControlURL, env.InternalToken)
	}
	return cfg
}

// boolEnv reads a switch: 1, true, yes or on (any case) is true; anything else, unset included, is false.
func boolEnv(name string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

// positiveIntEnv reads a positive integer; unset is 0 (the default), anything else invalid is logged and 0.
func positiveIntEnv(name string) int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		log.Printf("relay: %s=%q is not a positive integer; using the default", name, raw)
		return 0
	}
	return n
}

func trimURL(s string) string {
	return strings.TrimRight(strings.TrimSpace(s), "/")
}

func warnDeprecatedRouterEnv() {
	deprecated := map[string]string{
		"AGENTRUNTIME_URL":       "HARNESS_ORCHESTRATOR_URL",
		"CONTROL_SERVICE_URL":    "MCP_CONTROL_SERVER_URL",
		"HARNESS_RELAY_URL":      "RELAY_PUBLIC_BASE_URL (on router only; HARNESS_RELAY_URL is for agentruntime dispatch)",
		"AGENTRUNTIME_RELAY_URL": "RELAY_PUBLIC_BASE_URL (router) or agentruntime.relayUrl (workbench WSS)",
	}
	for old, replacement := range deprecated {
		if strings.TrimSpace(os.Getenv(old)) != "" {
			log.Printf("relay: deprecated env %s — use %s instead", old, replacement)
		}
	}
}
