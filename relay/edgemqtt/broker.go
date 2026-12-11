// Package edgemqtt is the Edge MQTT transport (Phase 4 part A, monorepo docs/architecture/EDGE_PHASE4_SPEC.md):
// an MQTT broker (mochi-mqtt server v2) embedded in the router. A device connects with a standard MQTT client
// instead of a WebSocket and speaks the same frames (protocol v2 since the reliability spec; the topics keep
// edge/v1, which names the topic layout, not the frame version):
//
//   - CONNECT: client id = the endpoint id, password = the endpoint key (are_…), username ignored. The key is
//     checked with relay.Server.VerifyEdgeKey (same 60 s cache, fail closed). A bad key is refused "not
//     authorized", a client id that is not the key's endpoint "identifier rejected", a platform that cannot answer
//     "server unavailable".
//   - The device publishes frames on edge/v1/{endpoint_id}/up and subscribes to edge/v1/{endpoint_id}/down. Any
//     other topic, any wildcard and any retained publish is refused: MQTT 3.1.1 clients are disconnected, MQTT 5
//     clients get a reason code.
//   - Frames to the device are QoS 1 publishes on its down topic, written to that client only (never routed by
//     topic), at most 16 unacknowledged.
//   - Clean sessions only: no broker-held state, no offline queue, no retained messages, no will. Durable delivery
//     is the Phase 3 command queue (commands are delivered on the next online).
//   - MQTT keepalive replaces ping frames: the session sends none, and the broker drops a client silent for 1.5 ×
//     keepalive. Keepalive is clamped to 30..300 s (MQTT 5 clients are told the value).
//
// Each MQTT client is one relay.EdgeWire served by relay.Server.ServeEdgeWire: the same session, limits, connection
// registry, commands, events, state and close routes as /v1/edge/connect.
//
// Adapted endpoints (reliability spec section 14, protocol "adapted" in the verify answer) are third-party devices
// (Shelly, Tasmota, generic MQTT) that the relay's adapter speaks for (adapter.go, package relay/edgeadapt):
//
//   - CONNECT: username = the endpoint id, password = the endpoint key, client id anything up to 128 characters
//     (the broker rewrites it to the endpoint id, so a takeover replaces only the same endpoint's session).
//   - Topics: everything under edge/ext/{endpoint_id}/, wildcard filters included when they stay inside. A publish
//     outside is dropped (counted, logged once a minute), never disconnected; a subscription outside is granted at
//     QoS 0 and never delivered to. Retained publishes are accepted and read as current state, never stored. The
//     will is kept only for the adapter to read "offline"; it is never published.
//   - An adapted endpoint can never use edge/v1/..., and a native endpoint never edge/ext/....
package edgemqtt

import (
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
)

const (
	// MaxPacketBytes is the largest MQTT packet the broker reads: a 64 KB frame plus MQTT overhead (D11). A larger
	// packet disconnects the client.
	MaxPacketBytes = 66 * 1024
	// MaxUnackedDown is how many QoS 1 frames to a device may wait for their PUBACK (D11).
	MaxUnackedDown = 16
	// MinKeepalive and MaxKeepalive bound the MQTT keepalive in seconds (D7).
	MinKeepalive = 30
	MaxKeepalive = 300

	topicPrefix      = "edge/v1/"
	upSuffix         = "/up"
	downSuffix       = "/down"
	inboundQueue     = 16
	registerWait     = 10 * time.Second
	takeoverWait     = 3 * time.Second
	wsReadLimitBytes = 2 * MaxPacketBytes

	listenerWS  = "edge-mqtt-ws"
	listenerTCP = "edge-mqtt-tcp"
)

// UpTopic is the topic a device publishes its frames on.
func UpTopic(endpointID string) string { return topicPrefix + endpointID + upSuffix }

// DownTopic is the topic a device subscribes to for frames from the platform.
func DownTopic(endpointID string) string { return topicPrefix + endpointID + downSuffix }

// Options configures a Broker.
type Options struct {
	// TCPAddr opens a plain MQTT listener (e.g. ":1883") for a network load balancer that terminates TLS. Empty: no
	// TCP listener. Never expose it directly: the device key would travel in clear text.
	TCPAddr string
	// WebSocket serves MQTT over WebSocket through Handler (mounted at relay.EdgeMQTTPath).
	WebSocket bool
	// Logger receives the broker library's own log lines; nil logs warnings and errors to stderr.
	Logger *slog.Logger
}

// Broker is the embedded MQTT broker of one relay server.
type Broker struct {
	relay *relay.Server
	mq    *mqtt.Server
	ws    *wsListener

	mu      sync.Mutex
	pending map[*mqtt.Client]pendingLogin // verified in OnConnect, waiting for the session
	wires   map[*mqtt.Client]*wire
	current map[string]*wire // endpoint id -> the newest wire
}

// New builds a broker on srv. srv must have an EdgeBackend. Call Start to serve.
func New(srv *relay.Server, opts Options) (*Broker, error) {
	if srv == nil {
		return nil, errors.New("edgemqtt: no relay server")
	}
	if srv.Config.EdgeBackend == nil {
		return nil, errors.New("edgemqtt: the relay server has no Edge backend")
	}
	if opts.TCPAddr == "" && !opts.WebSocket {
		return nil, errors.New("edgemqtt: no listener: set TCPAddr or WebSocket")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	}
	caps := mqtt.NewDefaultServerCapabilities()
	caps.MaximumPacketSize = MaxPacketBytes
	caps.MaximumQos = 1
	// Retain is "available" only so mochi accepts a retained will at CONNECT (Tasmota's and Shelly's LWT are
	// retained). Nothing is ever stored: every client publish is ignored by OnPublish (pk.Ignore skips the retained
	// store), native retained publishes are refused in OnPacketRead, and wills are cleared in OnConnect.
	caps.RetainAvailable = 1
	caps.WildcardSubAvailable = 1 // adapted devices subscribe with wildcards inside their space; native ACLs refuse them
	caps.SharedSubAvailable = 0
	caps.SubIDAvailable = 0
	caps.TopicAliasMaximum = 0
	caps.MaximumSessionExpiryInterval = 0
	caps.MaximumInflight = MaxUnackedDown
	caps.ReceiveMaximum = 64
	caps.MinimumProtocolVersion = 4 // 3.1.1
	mq := mqtt.New(&mqtt.Options{Capabilities: caps, Logger: logger, SysTopicResendInterval: 3600})
	b := &Broker{relay: srv, mq: mq, pending: map[*mqtt.Client]pendingLogin{}, wires: map[*mqtt.Client]*wire{}, current: map[string]*wire{}}
	if err := mq.AddHook(&hook{b: b}, nil); err != nil {
		return nil, err
	}
	if opts.WebSocket {
		b.ws = newWSListener(listenerWS)
		if err := mq.AddListener(b.ws); err != nil {
			return nil, err
		}
	}
	if opts.TCPAddr != "" {
		if err := mq.AddListener(listeners.NewTCP(listeners.Config{ID: listenerTCP, Address: opts.TCPAddr})); err != nil {
			return nil, fmt.Errorf("edgemqtt: tcp listener %s: %w", opts.TCPAddr, err)
		}
	}
	return b, nil
}

// Start starts the listeners. It returns at once.
func (b *Broker) Start() error { return b.mq.Serve() }

// Close stops the listeners and drops every MQTT client. When the router stops, drain the relay first
// (relay.Server.Drain): it closes every edge session politely, MQTT ones included, and refuses new CONNECTs.
func (b *Broker) Close() error { return b.mq.Close() }

// Handler serves MQTT over WebSocket; nil when Options.WebSocket is off.
func (b *Broker) Handler() http.Handler {
	if b.ws == nil {
		return nil
	}
	return b.ws
}

// Attach starts the broker srv's config asks for (ServerConfig.EdgeMQTTWebSocket, EdgeMQTTAddr) and mounts the
// WebSocket handler at relay.EdgeMQTTPath. Call it after the Edge backend is set and before srv.RegisterRoutes. It
// returns nil, nil when both settings are off.
func Attach(srv *relay.Server) (*Broker, error) {
	if srv == nil || (!srv.Config.EdgeMQTTWebSocket && srv.Config.EdgeMQTTAddr == "") {
		return nil, nil
	}
	b, err := New(srv, Options{TCPAddr: srv.Config.EdgeMQTTAddr, WebSocket: srv.Config.EdgeMQTTWebSocket})
	if err != nil {
		return nil, err
	}
	if err := b.Start(); err != nil {
		return nil, err
	}
	if h := b.Handler(); h != nil {
		srv.SetEdgeMQTTHandler(h)
		log.Printf("edgemqtt: MQTT over WebSocket on %s", relay.EdgeMQTTPath)
	}
	if srv.Config.EdgeMQTTAddr != "" {
		log.Printf("edgemqtt: MQTT TCP listener on %s (behind a TLS-terminating load balancer only)", srv.Config.EdgeMQTTAddr)
	}
	return b, nil
}

// ---------------------------------------------------------------------------------------------------------------
// Client bookkeeping.

func (b *Broker) setPending(cl *mqtt.Client, p pendingLogin) {
	b.mu.Lock()
	b.pending[cl] = p
	b.mu.Unlock()
}

func (b *Broker) takePending(cl *mqtt.Client) (pendingLogin, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.pending[cl]
	delete(b.pending, cl)
	return p, ok
}

func (b *Broker) isPending(cl *mqtt.Client) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.pending[cl]
	return ok
}

func (b *Broker) wireOf(cl *mqtt.Client) *wire {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.wires[cl]
}

// startSession makes the client's wire and starts its relay session. It waits until the relay has registered the
// session, so the endpoint's previous connection is replaced by the relay (it gets the close frame "replaced") and
// never reports offline; and, on a takeover, until the previous MQTT client has had its close frame and gone, so
// the broker's own takeover finds nothing left to cut short.
func (b *Broker) startSession(cl *mqtt.Client, p pendingLogin) {
	id := p.id
	w := newWire(b, cl, id.EndpointID)
	if p.mapping != nil {
		w.ad = newAdapter(w, p.mapping, p.will)
	}
	b.mu.Lock()
	old := b.current[id.EndpointID]
	b.current[id.EndpointID] = w
	b.wires[cl] = w
	b.mu.Unlock()
	go func() {
		b.relay.ServeEdgeWire(w, id)
		w.end(errSessionEnded)
		cl.Stop(errSessionEnded)
	}()
	select {
	case <-w.registered:
	case <-w.closed:
	case <-time.After(registerWait):
		log.Printf("edgemqtt: endpoint %s: session not registered within %s", id.EndpointID, registerWait)
	}
	if old != nil {
		// Wait until the old client has left the broker's client list too: the broker's takeover then finds
		// nothing, and the old client's cleanup (which removes its id from that list) cannot remove this one.
		deadline := time.Now().Add(takeoverWait)
		select {
		case <-old.closed:
		case <-time.After(takeoverWait):
		}
		for time.Now().Before(deadline) {
			if cur, ok := b.mq.Clients.Get(id.EndpointID); !ok || cur != old.cl {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func (b *Broker) dropClient(cl *mqtt.Client, cause error) {
	b.mu.Lock()
	delete(b.pending, cl)
	w := b.wires[cl]
	delete(b.wires, cl)
	if w != nil && b.current[w.endpoint] == w {
		delete(b.current, w.endpoint)
	}
	b.mu.Unlock()
	if w != nil {
		if w.ad != nil {
			w.ad.disconnected(cause)
		}
		w.end(endError(cause))
	}
}

// endError is what the session's ReadFrame returns when the client is gone: a keepalive drop reads as a timeout
// (the session reports heartbeat_timeout), anything else as the end of the stream (disconnect).
func endError(cause error) error {
	var ne net.Error
	if errors.As(cause, &ne) && ne.Timeout() {
		return errKeepalive
	}
	if errors.Is(cause, packets.ErrKeepAliveTimeout) {
		return errKeepalive
	}
	return errDisconnected
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "edgemqtt: keepalive timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return false }

var (
	errKeepalive    net.Error = timeoutError{}
	errDisconnected           = errors.New("edgemqtt: client disconnected")
	errSessionEnded           = errors.New("edgemqtt: edge session ended")
	errWireClosed             = errors.New("edgemqtt: connection closed")
	errTooManyUnack           = errors.New("edgemqtt: too many unacknowledged frames to the device")
)
