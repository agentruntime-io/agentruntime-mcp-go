package agentruntimemcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/agentruntime-io/agentruntime-mcp-go/relay/edgemqtt"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// HandlerForAdapter creates an http.Handler for a single adapter at the given mount path.
// mountPath is the MCP base path (e.g. "/github/mcp"); schema is at mountPath+"/config/schema".
// Use with a router: mux.Handle(mountPath, HandlerForAdapter(configPath, "github", "/github/mcp"))
func HandlerForAdapter(configPath, adapterName, mountPath string) (http.Handler, error) {
	cfg, err := LoadConfig(configPath)
	if err != nil {
		return nil, err
	}
	adapters, err := getAdapters([]string{adapterName})
	if err != nil {
		return nil, err
	}
	server, configSchema := MakeServer(cfg)
	sw := NewSchemaWriter(configSchema)
	for _, a := range adapters {
		PrepareAdapterRegistration(server, sw, a.Register)
	}

	stateless := cfg.Server != nil && cfg.Server.StatelessHTTP
	opts := newStreamableHTTPOptions(stateless)
	mcpHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return server
	}, opts)
	handler := Middleware(configSchema, mcpHandler, mountPath)
	handler = ForwardIdentityHeaders(handler)
	handler = ForwardRequestBearer(handler)
	oauthCfg := OAuthConfigFromEnv()
	if oauthCfg.Enabled() {
		handler = OAuthMiddleware(oauthCfg, mountPath, newJWTVerifier(oauthCfg.Issuer, oauthCfg.Audience, oauthCfg.JWKSURL), handler)
	}
	return wrapWithTracing(cfg, handler), nil
}

// RunWithRouter runs the monolith with per-adapter routes: /<adapter>/mcp.
// Each adapter is available at http://host:port/<adapter>/mcp (e.g. /github/mcp, /resend/mcp).
//
// It serves until SIGTERM or SIGINT, then stops gracefully (monorepo docs/architecture/EDGE_RELIABILITY_SPEC.md
// section 7): the relay drains its device connections (relay.Server.Drain), the OnShutdown hooks run, the Edge MQTT
// broker and the classic relay sessions close, and the HTTP server shuts down. GET /healthz answers 200, and 503
// from the moment the drain begins. A graceful stop returns nil.
func RunWithRouter(configPath string) error {
	cfg, err := LoadConfig(configPath)
	if err != nil {
		return err
	}
	names := ListAdapterNames()
	if len(names) == 0 {
		return &ErrAdapterNotFound{Name: "(no adapters registered)"}
	}

	mux := http.NewServeMux()
	if bridgeHandler, err := HandlerForBridge(configPath); err != nil {
		return err
	} else {
		mux.Handle(BridgeMountPath, bridgeHandler)
		mux.Handle(BridgeMountPath+"/", bridgeHandler)
		log.Printf("MCP bridge route registered at %s", BridgeMountPath)
	}

	if composioHandler, err := HandlerForComposioExecutor(configPath); err != nil {
		return err
	} else {
		mux.Handle(ComposioExecutorMountPath, composioHandler)
		mux.Handle(ComposioExecutorMountPath+"/", composioHandler)
		log.Printf("Composio executor route registered at %s", ComposioExecutorMountPath)
	}

	relaySrv, broker := mountRouterRelayWithBroker(mux)
	mux.HandleFunc(RouterHealthPath, routerHealth(relaySrv))

	for _, name := range names {
		mountPath := "/" + name + "/mcp"
		h, err := HandlerForAdapter(configPath, name, mountPath)
		if err != nil {
			return err
		}
		mux.Handle(mountPath, h)
		mux.Handle(mountPath+"/", h)

		// Mount the optional routes of adapters that implement WebhookAdapter,
		// InboundVendorAdapter or TriggerAdapter. Adapters that don't are unaffected.
		adps, err := getAdapters([]string{name})
		if err != nil {
			return err
		}
		for _, adp := range adps {
			if err := mountAdapterExtras(mux, name, adp); err != nil {
				return err
			}
		}
	}

	host := "127.0.0.1"
	if cfg.Server != nil && cfg.Server.Host != "" {
		host = cfg.Server.Host
	}
	if h := getEnv("HOST", ""); h != "" {
		host = h
	}
	port := 8000
	if cfg.Server != nil && cfg.Server.Port > 0 {
		port = cfg.Server.Port
	}
	if p := getEnv("PORT", ""); p != "" {
		if n, err := strconv.Atoi(p); err == nil {
			port = n
		}
	}
	addr := host + ":" + strconv.Itoa(port)

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	log.Printf("MCP router listening on %s (adapters: %v)", addr, names)
	return serveRouter(&http.Server{Handler: mux, ReadHeaderTimeout: 30 * time.Second}, ln, relaySrv, broker, nil)
}

// RouterHealthPath is the router's health route: 200 while it serves, 503 while it drains (section 7.1).
const RouterHealthPath = "/healthz"

func routerHealth(rs *relay.Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if rs != nil && rs.Draining() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}
}

// Router shutdown bounds (section 7.1): the shutdown hooks get at most routerHookTimeout together, the HTTP server
// routerHTTPShutdownTimeout. With the drain's defaults the whole stop ends within 25 s.
const (
	routerHookTimeout         = 5 * time.Second
	routerHTTPShutdownTimeout = 2 * time.Second
)

var (
	shutdownHooksMu sync.Mutex
	shutdownHooks   []func(context.Context)
)

// OnShutdown registers fn to run when RunWithRouter stops gracefully: after the relay's drain (every device
// connection is closed and its reports flushed) and before the MQTT broker closes and the HTTP server shuts down.
// Hooks run once, in registration order, with one context that ends 5 s after the first starts. The devices
// adapter uses it to stop its delivery loop, its poll and its recheck scheduling and to wait for its in-flight
// control reports. A nil fn is ignored.
func OnShutdown(fn func(ctx context.Context)) {
	if fn == nil {
		return
	}
	shutdownHooksMu.Lock()
	defer shutdownHooksMu.Unlock()
	shutdownHooks = append(shutdownHooks, fn)
}

// serveRouter serves hs on ln until it fails or a signal arrives on stop (nil: SIGTERM and SIGINT), then stops the
// router gracefully.
func serveRouter(hs *http.Server, ln net.Listener, rs *relay.Server, broker *edgemqtt.Broker, stop <-chan os.Signal) error {
	if stop == nil {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGTERM, os.Interrupt)
		defer signal.Stop(ch)
		stop = ch
	}
	served := make(chan error, 1)
	go func() { served <- hs.Serve(ln) }()
	select {
	case err := <-served:
		return err
	case sig := <-stop:
		log.Printf("MCP router: %v received; stopping gracefully", sig)
	}
	stopRouter(hs, rs, broker)
	if err := <-served; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	log.Printf("MCP router stopped")
	return nil
}

// stopRouter runs the graceful stop: drain, shutdown hooks, MQTT broker, classic relay sessions, HTTP server.
func stopRouter(hs *http.Server, rs *relay.Server, broker *edgemqtt.Broker) {
	start := time.Now()
	if rs != nil {
		rs.Drain(context.Background(), relay.EdgeDrainOptions{})
	}
	shutdownHooksMu.Lock()
	hooks := append([]func(context.Context){}, shutdownHooks...)
	shutdownHooksMu.Unlock()
	if len(hooks) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), routerHookTimeout)
		for _, fn := range hooks {
			fn(ctx)
		}
		cancel()
	}
	if broker != nil {
		if err := broker.Close(); err != nil {
			log.Printf("MCP router: closing the Edge MQTT broker: %v", err)
		}
	}
	if rs != nil {
		rs.CloseClassicSessions()
	}
	ctx, cancel := context.WithTimeout(context.Background(), routerHTTPShutdownTimeout)
	defer cancel()
	if err := hs.Shutdown(ctx); err != nil {
		log.Printf("MCP router: HTTP shutdown: %v", err)
		_ = hs.Close()
	}
	log.Printf("MCP router: graceful stop took %s", time.Since(start).Round(time.Millisecond))
}

// ErrRelayServerBuilt is what OnRelayServer answers once RunWithRouter has built its relay server: a hook
// registered that late would never run, so it is refused instead of silently dropped.
var ErrRelayServerBuilt = errors.New("agentmcp: the router's relay server is already built; register OnRelayServer hooks from init, before RunWithRouter")

var (
	relayHooksMu sync.Mutex
	relayHooks   []func(*relay.Server)
	relayBuilt   bool // set when RunWithRouter builds its relay server; later registrations are refused
)

// OnRelayServer registers fn to run on the relay server RunWithRouter builds. Hooks run once, in registration order,
// after the server is configured from the environment and before any relay route is mounted or the listener
// starts, so no connection can reach the relay before every hook has run. It is how an adapter in the router
// process reaches the relay: the devices adapter sets the Edge backend (ServerConfig.EdgeBackend) and keeps the
// server to deliver device commands. With no hook, the relay is as before (Edge connect answers 503).
//
// Register from init. Once RunWithRouter has built the relay server, OnRelayServer refuses with
// ErrRelayServerBuilt. A nil fn is ignored.
func OnRelayServer(fn func(*relay.Server)) error {
	if fn == nil {
		return nil
	}
	relayHooksMu.Lock()
	defer relayHooksMu.Unlock()
	if relayBuilt {
		log.Printf("OnRelayServer: %v", ErrRelayServerBuilt)
		return ErrRelayServerBuilt
	}
	relayHooks = append(relayHooks, fn)
	return nil
}

// mountRouterRelay builds the router's relay server, runs the OnRelayServer hooks, and only then mounts the relay
// routes on mux. RunWithRouter starts listening after this returns.
func mountRouterRelay(mux *http.ServeMux) *relay.Server {
	srv, _ := mountRouterRelayWithBroker(mux)
	return srv
}

// mountRouterRelayWithBroker is mountRouterRelay that also returns the Edge MQTT broker (nil when MQTT is off), which
// the graceful stop closes.
func mountRouterRelayWithBroker(mux *http.ServeMux) (*relay.Server, *edgemqtt.Broker) {
	srv, broker := newRouterRelayServer()
	srv.RegisterRoutes(mux)
	log.Printf("Outbound relay routes registered (%s, %s, %s)", relay.MCPConnectPath, relay.HarnessConnectPath, relay.EdgeConnectPath)
	return srv, broker
}

// newRouterRelayServer builds the router's relay server from the environment and runs the OnRelayServer hooks.
// It seals the hook list: later registrations are refused.
func newRouterRelayServer() (*relay.Server, *edgemqtt.Broker) {
	relayCfg := relay.ServerConfigFromEnv()
	if issuer, audience, jwksURL, ok := relay.UserJWTFromEnv(); ok {
		relayCfg.UserVerifier = newRelayUserVerifier(newJWTVerifier(issuer, audience, jwksURL))
		log.Printf("Relay user-token auth enabled on %s", relay.HarnessConnectPath)
	}
	if relayCfg.OrchestratorCallback != nil {
		log.Printf("Harness orchestrator callbacks enabled")
	}
	if relayCfg.ControlCallback != nil {
		log.Printf("Relay Control callbacks enabled")
	}
	srv := relay.NewServer(relayCfg)
	relayHooksMu.Lock()
	relayBuilt = true
	hooks := make([]func(*relay.Server), len(relayHooks))
	copy(hooks, relayHooks)
	relayHooksMu.Unlock()
	for _, fn := range hooks {
		fn(srv)
	}
	// Edge MQTT (Phase 4): off unless RELAY_EDGE_MQTT_WEBSOCKET or RELAY_EDGE_MQTT_ADDR is set.
	broker, err := edgemqtt.Attach(srv)
	if err != nil {
		log.Printf("Edge MQTT not started: %v", err)
	}
	if srv.Config.EdgeBackend != nil {
		log.Printf("Edge device connect enabled on %s", relay.EdgeConnectPath)
	} else {
		log.Printf("No Edge backend: %s answers 503", relay.EdgeConnectPath)
	}
	return srv, broker
}

// mountAdapterExtras mounts the optional routes an adapter declares by implementing
// WebhookAdapter (the vendor-facing webhook), InboundVendorAdapter (register, status and
// unregister, called by control) and TriggerAdapter (GET /{adapter}/triggers). A trigger
// manifest that control would refuse is an error here, so the router fails at startup instead
// of failing discovery in production.
func mountAdapterExtras(mux *http.ServeMux, name string, adp Adapter) error {
	if wa, ok := adp.(WebhookAdapter); ok {
		wa.RegisterWebhook(mux)
	}
	if iva, ok := adp.(InboundVendorAdapter); ok {
		iva.RegisterInboundVendor(mux)
	}
	if ta, ok := adp.(TriggerAdapter); ok {
		manifest := ta.TriggerManifest()
		if err := manifest.Validate(name); err != nil {
			return fmt.Errorf("adapter %s: %w", name, err)
		}
		mux.Handle(TriggerManifestPath(name), TriggerManifestHandler(manifest, LoadTriggerEnv))
		log.Printf("Trigger manifest route registered at %s", TriggerManifestPath(name))
	}
	return nil
}

// TriggerManifestHandler serves a connector's trigger manifest (GET /{adapter}/triggers).
// It requires the router's internal token and fails closed when none is configured.
func TriggerManifestHandler(manifest TriggerManifest, loadEnv func() TriggerEnv) http.Handler {
	body, err := json.Marshal(manifest.Normalized())
	if loadEnv == nil {
		loadEnv = LoadTriggerEnv
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if err := ValidateInboundInternalToken(r, loadEnv()); err != nil {
			WriteInboundVendorError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		if err != nil {
			WriteInboundVendorError(w, http.StatusInternalServerError, "manifest unavailable")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	})
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
