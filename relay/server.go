package relay

import (
	"context"

	"encoding/json"

	"io"

	"log"

	"net/http"

	"os"

	"strings"

	"sync"

	"time"

	"github.com/google/uuid"

	"github.com/gorilla/websocket"
)

const (
	MCPConnectPath = "/v1/connect"

	HarnessConnectPath = "/v1/harness/connect"

	MCPInstancePrefix = "/relay/mcp/instances/"

	HarnessWorkerPrefix = "/relay/harness/workers/"

	HarnessPickPath = "/relay/harness/pick"

	defaultMCPForwardTO = 120 // seconds

)

var upgrader = websocket.Upgrader{

	CheckOrigin: func(r *http.Request) bool { return true },
}

type ServerConfig struct {
	AuthToken string // required on every route except harness connect, which also takes a user token; empty disables the relay-token path

	UserVerifier UserTokenVerifier // optional: lets an IDE connect harness workers with its user token instead of AuthToken

	PublicBaseURL string // https://relay.example.com — used for canonical_url callbacks

	OrchestratorCallback *OrchestratorCallback

	ControlCallback *ControlCallback

	// EdgeBackend verifies device keys and takes announcements, connectivity, events and state for the Edge
	// connect route (edge.go). Without one, every device connect answers 503.
	EdgeBackend EdgeBackend
	// EdgeMCPFrameBytes caps mcp_request and mcp_response frames on an Edge connection that serves an accepted
	// mcp_server resource and announced in hello that it takes larger frames (ar connect does). Zero means
	// EdgeDefaultMCPFrameBytes (4 MB); values are clamped to [EdgeMaxFrameBytes, EdgeMaxMCPFrameBytes]. Every
	// other frame, and every frame of a device connection, stays at EdgeMaxFrameBytes (64 KB).
	EdgeMCPFrameBytes int
	// EdgeMCPConcurrency caps the MCP calls in flight to one endpoint; more are answered 429. Zero means
	// EdgeDefaultMCPConcurrency (4).
	EdgeMCPConcurrency int
	// EdgeMQTTWebSocket and EdgeMQTTAddr switch on the Edge MQTT transport (Phase 4): MQTT over WebSocket at
	// EdgeMQTTPath, and a plain MQTT TCP listener on EdgeMQTTAddr for a TLS-terminating network load balancer. Both
	// off by default. The relay only carries the settings: the broker is package relay/edgemqtt, which mounts its
	// WebSocket handler with SetEdgeMQTTHandler (RunWithRouter does this when either is set).
	EdgeMQTTWebSocket bool
	EdgeMQTTAddr      string
	// EdgeDrainWindow, EdgeReconnectSpread and EdgeReplayPerSecond tune the reliability pieces (monorepo
	// docs/architecture/EDGE_RELIABILITY_SPEC.md sections 5.3 and 7): the drain's in-flight window (default 10 s,
	// at most 20 s), the spread of the reconnect hints in close frames (default 20 s), and the server-wide replay
	// bucket (default 500 records per second). Zero means the default.
	EdgeDrainWindow     time.Duration
	EdgeReconnectSpread time.Duration
	EdgeReplayPerSecond int
	// EdgeHeartbeatDefault, EdgeHeartbeatMin and EdgeHeartbeatMax bound the heartbeat a device asks for in hello
	// (compact protocol spec 5): defaults 120 s, 30 s and 240 s. The maximum must stay under the load balancer's
	// idle timeout (300 s on the ALB). Zero means the default.
	EdgeHeartbeatDefault time.Duration
	EdgeHeartbeatMin     time.Duration
	EdgeHeartbeatMax     time.Duration
}

type Server struct {
	Hub *Hub

	Config ServerConfig

	heartbeatOnce sync.Once

	edgeOnce sync.Once
	edge     *edgeTable
	// Edge timings; zero means the defaults. edgeStale overrides the silence timeout (else 2H + 30 s after welcome,
	// 90 s before it); edgeHelloWait is how long a connection may wait for its hello's welcome (30 s).
	edgeStale, edgeHelloWait time.Duration
	// edgeMQTT serves EdgeMQTTPath when set (SetEdgeMQTTHandler).
	edgeMQTT http.Handler
	// Reliability timings; zero means the defaults (event batch 100 ms, recheck frame due after 30 s, its attempt
	// complete after 60 s).
	edgeBatchWait, edgeRecheckWait, edgeRecheckComplete time.Duration
	// drain is the router drain (edge_drain.go).
	drain edgeDrainState
}

// SetEdgeMQTTHandler mounts h at EdgeMQTTPath (MQTT over WebSocket). Call it before RegisterRoutes; without it the
// path is not served. The handler authenticates devices itself (the MQTT CONNECT carries the device key).
func (s *Server) SetEdgeMQTTHandler(h http.Handler) { s.edgeMQTT = h }

func NewServer(cfg ServerConfig) *Server {

	h := DefaultHub

	if h == nil {

		h = NewHub()

	}

	return &Server{Hub: h, Config: cfg}

}

// RegisterRoutes mounts every relay route behind authentication. Register new relay routes here and nowhere
// else, so none can be reachable without credentials. The relay token guards every route; harness connect also
// takes a user token when UserVerifier is set; Edge device connect takes only a device key that EdgeBackend
// verifies (never the relay token).
func (s *Server) RegisterRoutes(mux *http.ServeMux) {

	s.startHeartbeat()

	if strings.TrimSpace(s.Config.AuthToken) == "" {

		log.Printf("relay: WARNING RELAY_AUTH_TOKEN is not set; every relay route except harness connect will answer 401 until it is configured")

	}

	if s.Config.UserVerifier == nil {

		log.Printf("relay: user token verification is not configured; harness connect needs the relay token")

	}

	mux.HandleFunc(MCPConnectPath, s.requireAuth(s.handleMCPConnect))

	mux.HandleFunc(HarnessConnectPath, s.requireHarnessConnectAuth(s.handleHarnessConnect))

	mux.HandleFunc(MCPInstancePrefix, s.requireAuth(s.handleMCPForward))

	mux.HandleFunc(HarnessWorkerPrefix, s.requireAuth(s.handleHarnessRun))

	mux.HandleFunc(HarnessPickPath, s.requireAuth(s.handleHarnessPick))

	if s.Config.EdgeBackend == nil {
		log.Printf("relay: no Edge backend configured; device connects will answer 503")
	}
	mux.HandleFunc(EdgeConnectPath, s.handleEdgeConnect)
	mux.HandleFunc(EdgeEndpointPrefix, s.requireAuth(s.handleEdgeEndpoint))
	mux.HandleFunc(EdgeResourcePrefix, s.requireAuth(s.handleEdgeResource))
	if s.edgeMQTT != nil {
		mux.Handle(EdgeMQTTPath, s.edgeMQTT)
	}
}

func (s *Server) startHeartbeat() {

	s.heartbeatOnce.Do(func() {

		s.Hub.StartHeartbeatMonitor(context.Background(), s.onMCPOffline, s.onHarnessOffline)

	})

}

func (s *Server) onMCPOffline(c *Conn, reason string) {

	s.classicRelease(ClassicKindMCP, c.InstanceID, c)

	if c == nil || s.Config.ControlCallback == nil {

		return

	}

	cb := s.Config.ControlCallback

	go cb.NotifyInstanceDisconnected(context.Background(), c.InstanceID, c.TenantID, reason)

}

func (s *Server) onHarnessOffline(c *Conn, reason string) {

	s.classicRelease(ClassicKindHarness, c.WorkerID, c)

	if c == nil {

		return

	}

	log.Printf("relay: harness worker %s offline (%s)", c.WorkerID, reason)

}

func (s *Server) instanceCanonicalURL(instanceID string) string {

	base := strings.TrimRight(strings.TrimSpace(s.Config.PublicBaseURL), "/")

	if base == "" {

		return ""

	}

	return base + MCPInstancePrefix + instanceID

}

func (s *Server) handleMCPConnect(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodGet {

		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return

	}

	instanceID := strings.TrimSpace(r.URL.Query().Get("instance_id"))

	if instanceID == "" {

		http.Error(w, "instance_id required", http.StatusBadRequest)

		return

	}

	tenantID := strings.TrimSpace(r.URL.Query().Get("tenant_id"))

	userID := strings.TrimSpace(r.URL.Query().Get("user_id"))

	ws, err := upgrader.Upgrade(w, r, nil)

	if err != nil {

		return

	}

	conn := &Conn{

		ID: uuid.NewString(),

		InstanceID: instanceID,

		TenantID: tenantID,

		UserID: userID,

		Mux: NewRequestMultiplexer(0),
	}
	attachWebSocket(conn, ws)
	s.Hub.RegisterMCP(instanceID, conn)

	s.classicClaim(ClassicKindMCP, instanceID, conn)
	if s.Config.ControlCallback != nil {

		if url := s.instanceCanonicalURL(instanceID); url != "" {

			cb := s.Config.ControlCallback

			go cb.NotifyInstanceConnected(context.Background(), instanceID, tenantID, url)

		}

	}

	defer func() {
		// Only the session the hub still holds reports the instance offline: one a reconnect replaced, or one the
		// heartbeat already evicted (and reported), must not.
		owned := s.Hub.UnregisterMCPConn(instanceID, conn)

		if owned {

			s.classicRelease(ClassicKindMCP, instanceID, conn)

		}

		if owned && s.Config.ControlCallback != nil {
			cb := s.Config.ControlCallback
			go cb.NotifyInstanceDisconnected(context.Background(), instanceID, tenantID, "disconnect")
		}
		conn.Close()
	}()

	log.Printf("relay: MCP instance %s connected (tenant=%s)", instanceID, tenantID)

	_ = conn.Send(mustJSON(map[string]any{

		"type": "mcp_connected",

		"instance_id": instanceID,

		"canonical_url": s.instanceCanonicalURL(instanceID),
	}))

	for {

		_, msg, err := ws.ReadMessage()

		if err != nil {

			return

		}

		s.Hub.Touch(conn)

		s.dispatchMCPInbound(conn, msg)

	}

}

func (s *Server) dispatchMCPInbound(conn *Conn, msg []byte) {

	var frame struct {
		Type string `json:"type"`

		ID string `json:"id"`

		Body json.RawMessage `json:"body"`

		Status int `json:"status"`
	}

	if err := json.Unmarshal(msg, &frame); err != nil {

		return

	}

	switch frame.Type {

	case "pong", "heartbeat":

		return

	case "mcp_response":

		if conn != nil && conn.Mux != nil && frame.ID != "" {

			conn.Mux.CompleteWithStatus(frame.ID, frame.Status, frame.Body)
		}

	}

}

func (s *Server) handleHarnessConnect(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodGet {

		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return

	}

	workerID := strings.TrimSpace(r.URL.Query().Get("worker_id"))

	if workerID == "" {

		workerID = uuid.NewString()

	}

	tenantID := strings.TrimSpace(r.URL.Query().Get("tenant_id"))

	userID := strings.TrimSpace(r.URL.Query().Get("user_id"))

	provider := strings.TrimSpace(r.URL.Query().Get("provider"))

	tier := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("tier")))

	ws, err := upgrader.Upgrade(w, r, nil)

	if err != nil {

		return

	}

	conn := &Conn{

		ID: uuid.NewString(),

		WorkerID: workerID,

		TenantID: tenantID,

		UserID: userID,

		Provider: provider,

		Tier: tier,
	}
	attachWebSocket(conn, ws)
	if tier != "" {

		conn.Tier = tier

	}

	s.Hub.RegisterHarness(workerID, conn)

	s.classicClaim(ClassicKindHarness, workerID, conn)

	if s.Config.OrchestratorCallback != nil {

		cb := s.Config.OrchestratorCallback

		go cb.NotifyWorkerOnline(context.Background(), workerID, tenantID, userID)

	}

	defer func() {
		if s.Hub.UnregisterHarnessConn(workerID, conn) {

			s.classicRelease(ClassicKindHarness, workerID, conn)

		}
		conn.Close()
	}()

	log.Printf("relay: harness worker %s connected (tenant=%s user=%s tier=%s)", workerID, tenantID, userID, tier)

	_ = conn.Send(mustJSON(map[string]any{"type": "harness_registered", "worker_id": workerID}))

	for {

		_, msg, err := ws.ReadMessage()

		if err != nil {

			return

		}

		s.Hub.Touch(conn)

		s.dispatchHarnessInbound(conn, msg)

	}

}

func (s *Server) dispatchHarnessInbound(conn *Conn, msg []byte) {

	var frame struct {
		Type string `json:"type"`

		RunID string `json:"run_id"`

		Status string `json:"status"`

		Result map[string]any `json:"result"`

		Error string `json:"error"`

		WorkerID string `json:"worker_id"`

		Capabilities struct {
			Tier string `json:"tier"`

			Providers []string `json:"providers"`

			MaxConcurrent int `json:"max_concurrent"`
		} `json:"capabilities"`
	}

	if err := json.Unmarshal(msg, &frame); err != nil {

		return

	}

	switch frame.Type {

	case "pong", "heartbeat":

		return

	case "harness_register":

		workerID := conn.WorkerID

		if frame.WorkerID != "" {

			workerID = frame.WorkerID

		}

		s.Hub.UpdateHarnessCapabilities(workerID, frame.Capabilities.Tier, frame.Capabilities.Providers, frame.Capabilities.MaxConcurrent)

	case "harness_complete":

		s.Hub.IncHarnessActiveJobs(conn.WorkerID, -1)

		log.Printf("relay: harness run %s completed status=%s", frame.RunID, frame.Status)

		if s.Config.OrchestratorCallback != nil {

			cb := s.Config.OrchestratorCallback

			go cb.NotifyRunComplete(context.Background(), frame.RunID, frame.Status, frame.Result, frame.Error)

		}

	}

}

func (s *Server) handleMCPForward(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodPost {

		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return

	}

	path := strings.TrimPrefix(r.URL.Path, MCPInstancePrefix)

	instanceID := strings.Trim(strings.Split(path, "/")[0], "/")

	if instanceID == "" {

		http.Error(w, "instance_id required", http.StatusBadRequest)

		return

	}

	conn, ok := s.Hub.GetMCP(instanceID)

	if !ok {
		// Another router task may hold the instance (classic_registry.go).

		if s.forwardInstanceMCPRemote(w, r, instanceID) {

			return

		}

		// Not a self-hosted instance: it may be an mcp_server resource of a connected Edge endpoint (ar connect).
		if s.forwardEdgeMCP(w, r, instanceID) {
			return
		}

		http.Error(w, "connector not connected", http.StatusServiceUnavailable)

		return

	}

	s.forwardMCPInstance(w, r, instanceID, conn)

}

// forwardMCPInstance forwards to a self-hosted instance this task holds: the route's own call, or one carried

// from another router task.

func (s *Server) forwardMCPInstance(w http.ResponseWriter, r *http.Request, instanceID string, conn *Conn) {

	body, err := io.ReadAll(r.Body)

	if err != nil {

		http.Error(w, "read body", http.StatusBadRequest)

		return

	}

	reqID := uuid.NewString()
	if conn.Mux == nil { // RegisterMCP always sets one
		http.Error(w, "connector not connected", http.StatusServiceUnavailable)
		return
	}
	respCh := conn.Mux.RegisterResponse(reqID)
	frame := map[string]any{

		"type": "mcp_request",

		"id": reqID,

		"body": json.RawMessage(body),

		"headers": map[string]string{

			"authorization": s.downstreamAuthorization(r),

			"x-mcp-instance-id": instanceID,
		},
	}

	if err := conn.Send(mustJSON(frame)); err != nil {

		conn.Mux.Cancel(reqID)

		http.Error(w, "forward failed", http.StatusBadGateway)

		return

	}

	if wait := strings.TrimSpace(r.Header.Get("X-Relay-Async")); wait == "1" || strings.EqualFold(wait, "true") {

		writeJSON(w, http.StatusAccepted, map[string]any{"status": "forwarded", "id": reqID})

		return

	}

	resp, timedOut := conn.Mux.WaitResponse(respCh)
	if timedOut {
		conn.Mux.Cancel(reqID)
		http.Error(w, "relay response timeout", http.StatusGatewayTimeout)
		return
	}
	if resp.Err != nil {
		http.Error(w, "connector disconnected before it answered", http.StatusBadGateway)
		return
	}
	status, ok := forwardStatus(resp.Status)
	if !ok {
		log.Printf("relay: MCP instance %s answered with invalid status %d", instanceID, resp.Status)
		http.Error(w, "connector answered with an invalid status", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(resp.Body)
}

// forwardStatus is the HTTP status to answer with for the status an mcp_response frame carried: 200 when the
// connector sent none, the connector's own when it is a final status (200-599), and not ok otherwise.
func forwardStatus(status int) (int, bool) {
	if status == 0 {
		return http.StatusOK, true
	}
	if status < 200 || status > 599 {
		return 0, false
	}
	return status, true
}

func (s *Server) handleHarnessPick(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodGet {

		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return

	}

	tenantID := strings.TrimSpace(r.URL.Query().Get("tenant_id"))

	if tenantID == "" {

		http.Error(w, "tenant_id required", http.StatusBadRequest)

		return

	}

	provider := strings.TrimSpace(r.URL.Query().Get("provider"))

	tier := strings.TrimSpace(r.URL.Query().Get("tier"))

	conn, ok := s.pickHarnessWorker(r.Context(), tenantID, provider, tier)

	if !ok {

		http.Error(w, "no shared worker available", http.StatusServiceUnavailable)

		return

	}

	writeJSON(w, http.StatusOK, map[string]any{

		"worker_id": conn.WorkerID,

		"tier": conn.Tier,

		"active_jobs": conn.ActiveJobs,

		"max_concurrent": conn.MaxConcurrent,
	})

}

func (s *Server) handleHarnessRun(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodPost {

		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return

	}

	path := strings.TrimPrefix(r.URL.Path, HarnessWorkerPrefix)

	parts := strings.Split(strings.Trim(path, "/"), "/")

	if len(parts) == 0 || parts[0] == "" {

		http.Error(w, "worker_id required", http.StatusBadRequest)

		return

	}

	workerID := parts[0]

	conn, ok := s.Hub.GetHarness(workerID)

	if !ok {

		if s.dispatchHarnessRunRemote(w, r, workerID) {

			return

		}

		http.Error(w, "harness worker not connected", http.StatusServiceUnavailable)

		return

	}

	body, err := io.ReadAll(r.Body)

	if err != nil {

		http.Error(w, "read body", http.StatusBadRequest)

		return

	}

	s.dispatchHarnessRun(w, workerID, conn, body)

}

// dispatchHarnessRun sends a run to a worker this task holds: the route's own call, or one carried from another

// router task.

func (s *Server) dispatchHarnessRun(w http.ResponseWriter, workerID string, conn *Conn, body []byte) {

	var job map[string]any

	if err := json.Unmarshal(body, &job); err != nil {

		http.Error(w, "invalid json", http.StatusBadRequest)

		return

	}

	runID, _ := job["run_id"].(string)

	if runID == "" {

		runID = uuid.NewString()

		job["run_id"] = runID

	}

	job["type"] = "harness_run"

	job["id"] = uuid.NewString()

	s.Hub.IncHarnessActiveJobs(workerID, 1)

	if err := conn.Send(mustJSON(job)); err != nil {

		s.Hub.IncHarnessActiveJobs(workerID, -1)

		http.Error(w, "forward failed", http.StatusBadGateway)

		return

	}

	writeJSON(w, http.StatusAccepted, map[string]any{"status": "dispatched", "run_id": runID})

}

func writeJSON(w http.ResponseWriter, code int, v any) {

	w.Header().Set("Content-Type", "application/json")

	w.WriteHeader(code)

	_ = json.NewEncoder(w).Encode(v)

}

func mustJSON(v any) []byte {

	b, err := json.Marshal(v)

	if err != nil {

		return []byte("{}")

	}

	return b

}

func AuthTokenFromEnv(getenv func(string) string) string {

	if getenv == nil {

		return ""

	}

	return strings.TrimSpace(getenv("RELAY_AUTH_TOKEN"))

}

func PublicBaseURLFromEnv(getenv func(string) string) string {

	if getenv == nil {

		return strings.TrimRight(strings.TrimSpace(os.Getenv("RELAY_PUBLIC_BASE_URL")), "/")

	}

	return strings.TrimRight(strings.TrimSpace(getenv("RELAY_PUBLIC_BASE_URL")), "/")

}
