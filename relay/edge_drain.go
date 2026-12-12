package relay

// Router drain (monorepo docs/architecture/EDGE_RELIABILITY_SPEC.md section 7). On SIGTERM or SIGINT the router
// (agentruntime-mcp-go RunWithRouter) calls Server.Drain:
//
//	t=0      Draining() turns true. Device connects answer 503 with Retry-After; MQTT CONNECT "server unavailable";
//	         the registry releases this task's claims. New dispatch stops: SendEdgeCommand answers not_connected
//	         (router_draining); welcome, desired, OTA, rekey, recheck and journal_ack pushes are not delivered;
//	         recheck batches stop.
//	0-W      In-flight window (RELAY_EDGE_DRAIN_WINDOW_S, default 10 s, at most 20 s): sent commands keep waiting for
//	         their acks and MCP calls finish; events, stages and outcomes keep flowing, so acks still go out. The
//	         window ends early when nothing is in flight.
//	W        Waiting commands end unknown (router_shutdown, keeping the last stage). Every connection gets close
//	         server_shutdown with reconnect_after_ms drawn uniformly from [1000, RELAY_EDGE_RECONNECT_SPREAD_S × 1000],
//	         then the 1 s close grace, in parallel.
//	W+1..+6  Flush: each connection's job queue (event batches, reports, offline with reason server_shutdown) runs
//	         to empty or for at most FlushTimeout (5 s); then the jobs' contexts end.
//
// The caller then runs its shutdown hooks, closes the MQTT broker and shuts the HTTP server down.

import (
	"context"
	"log"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// EdgeDefaultDrainWindow, EdgeMaxDrainWindow, EdgeDefaultReconnectSpread and EdgeDefaultFlushTimeout are the
	// drain's defaults and bounds (section 7.1): with them a drain ends within the Fargate default stop timeout.
	EdgeDefaultDrainWindow     = 10 * time.Second
	EdgeMaxDrainWindow         = 20 * time.Second
	EdgeDefaultReconnectSpread = 20 * time.Second
	EdgeDefaultFlushTimeout    = 5 * time.Second

	edgeMinReconnectAfter = time.Second
	edgeDrainPoll         = 25 * time.Millisecond
)

// EdgeDrainOptions bound a drain. Zero values take the server's config (EdgeDrainWindow, EdgeReconnectSpread), then
// the defaults.
type EdgeDrainOptions struct {
	Window          time.Duration
	ReconnectSpread time.Duration
	FlushTimeout    time.Duration
}

// EdgeDrainReport says what a drain did.
type EdgeDrainReport struct {
	// Connections is how many device connections were closed with server_shutdown.
	Connections int
	// InFlightAtWindowEnd counts commands still waiting (ended unknown, router_shutdown) and MCP calls still running
	// when the window ended; CommandsUnknown the commands among them.
	InFlightAtWindowEnd int
	CommandsUnknown     int
	// Flushed and Unflushed count the connections whose job queue ran to empty within the flush timeout, and the
	// ones still running when it ended.
	Flushed   int
	Unflushed int
	Took      time.Duration
}

type edgeDrainState struct {
	on      atomic.Bool
	mu      sync.Mutex
	started time.Time
	window  time.Duration
	spread  time.Duration

	baseOnce   sync.Once
	baseCtx    context.Context
	baseCancel context.CancelFunc
}

// Draining reports whether the router drains (section 7): no new sessions, no new dispatch.
func (s *Server) Draining() bool { return s.drain.on.Load() }

// edgeJobBase is the parent context of every connection job: it ends when a drain's flush window ends.
func (s *Server) edgeJobBase() context.Context {
	s.drain.baseOnce.Do(func() { s.drain.baseCtx, s.drain.baseCancel = context.WithCancel(context.Background()) })
	return s.drain.baseCtx
}

func (s *Server) drainSettings(opt EdgeDrainOptions) EdgeDrainOptions {
	if opt.Window <= 0 {
		opt.Window = s.Config.EdgeDrainWindow
	}
	if opt.Window <= 0 {
		opt.Window = EdgeDefaultDrainWindow
	}
	opt.Window = min(opt.Window, EdgeMaxDrainWindow)
	if opt.ReconnectSpread <= 0 {
		opt.ReconnectSpread = s.Config.EdgeReconnectSpread
	}
	if opt.ReconnectSpread <= 0 {
		opt.ReconnectSpread = EdgeDefaultReconnectSpread
	}
	opt.ReconnectSpread = max(opt.ReconnectSpread, edgeMinReconnectAfter)
	if opt.FlushTimeout <= 0 {
		opt.FlushTimeout = EdgeDefaultFlushTimeout
	}
	return opt
}

// edgeReconnectHint draws a close frame's reconnect_after_ms uniformly from [1 s, the spread].
func (s *Server) edgeReconnectHint() time.Duration {
	s.drain.mu.Lock()
	spread := s.drain.spread
	s.drain.mu.Unlock()
	if spread <= 0 {
		spread = s.drainSettings(EdgeDrainOptions{}).ReconnectSpread
	}
	if spread <= edgeMinReconnectAfter {
		return edgeMinReconnectAfter
	}
	return edgeMinReconnectAfter + time.Duration(rand.Int64N(int64(spread-edgeMinReconnectAfter)+1))
}

// drainRetryAfterSeconds is a refused connect's Retry-After: the seconds left until the end of the reconnect spread
// that follows the in-flight window, at least 1.
func (s *Server) drainRetryAfterSeconds() int {
	s.drain.mu.Lock()
	end := s.drain.started.Add(s.drain.window + s.drain.spread)
	s.drain.mu.Unlock()
	return max(1, int(math.Ceil(time.Until(end).Seconds())))
}

// Drain runs the edge part of a graceful stop (section 7.1) and returns when every connection was closed and its
// job queue flushed (or the flush timeout passed). ctx cuts the in-flight window short. A second call does nothing.
// Classic relay sessions (MCP instances, harness workers) are left to the caller.
func (s *Server) Drain(ctx context.Context, opt EdgeDrainOptions) EdgeDrainReport {
	opt = s.drainSettings(opt)
	start := time.Now()
	s.drain.mu.Lock()
	if s.drain.on.Load() {
		s.drain.mu.Unlock()
		return EdgeDrainReport{}
	}
	s.drain.started, s.drain.window, s.drain.spread = start, opt.Window, opt.ReconnectSpread
	s.drain.on.Store(true)
	s.drain.mu.Unlock()
	_ = s.edgeJobBase()
	t := s.edgeTable()
	first := t.all()
	log.Printf("relay: draining: %d edge connections; in-flight window %s, reconnect spread %s", len(first), opt.Window, opt.ReconnectSpread)
	for _, ec := range first {
		s.edgeRelease(ec) // other tasks stop sending here at once
	}

	// In-flight window.
	window := time.NewTimer(opt.Window)
	defer window.Stop()
	poll := time.NewTicker(edgeDrainPoll)
	defer poll.Stop()
wait:
	for {
		n := 0
		for _, ec := range t.all() {
			n += ec.inFlight()
		}
		if n == 0 {
			break
		}
		select {
		case <-window.C:
			break wait
		case <-ctx.Done():
			break wait
		case <-poll.C:
		}
	}

	conns := t.all()
	seen := map[*edgeConn]bool{}
	all := make([]*edgeConn, 0, len(first)+len(conns))
	for _, ec := range append(first, conns...) {
		if !seen[ec] {
			seen[ec] = true
			all = append(all, ec)
		}
	}
	rep := EdgeDrainReport{Connections: len(conns)}
	for _, ec := range all {
		rep.InFlightAtWindowEnd += ec.inFlight()
		rep.CommandsUnknown += ec.endWaiters(EdgeUnknownRouterShutdown, "the router shut down before the ack came")
	}
	closeAllEdge(conns, EdgeCloseServerShutdown, s.edgeReconnectHint)

	// Flush.
	deadline := time.NewTimer(opt.FlushTimeout)
	defer deadline.Stop()
	expired := false
	for _, ec := range all {
		if !expired {
			select {
			case <-ec.jobsDone:
				rep.Flushed++
				continue
			case <-deadline.C:
				expired = true
			}
		}
		select {
		case <-ec.jobsDone:
			rep.Flushed++
		default:
			rep.Unflushed++
		}
	}
	s.drain.baseCancel()
	rep.Took = time.Since(start)
	log.Printf("relay: drained: %d connections closed, %d commands ended unknown (router_shutdown), %d queues flushed, %d not, in %s",
		rep.Connections, rep.CommandsUnknown, rep.Flushed, rep.Unflushed, rep.Took.Round(time.Millisecond))
	return rep
}

// CloseClassicSessions closes the classic relay's sessions (self-hosted MCP instances and harness workers) at the end
// of a graceful stop, after Drain.
func (s *Server) CloseClassicSessions() {
	if s.Hub == nil {
		return
	}
	if n := s.Hub.CloseAll(); n > 0 {
		log.Printf("relay: closed %d classic relay sessions", n)
	}
}
