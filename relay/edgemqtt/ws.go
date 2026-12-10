package edgemqtt

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/mochi-mqtt/server/v2/listeners"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
)

// wsListener is a broker listener fed by an http.Handler, so MQTT over WebSocket shares the router's own HTTP
// listener and path (relay.EdgeMQTTPath) instead of opening a port of its own.
type wsListener struct {
	id       string
	upgrader websocket.Upgrader

	mu        sync.RWMutex
	establish listeners.EstablishFn
	stopped   bool
	stop      chan struct{}
}

var _ listeners.Listener = (*wsListener)(nil)

func newWSListener(id string) *wsListener {
	return &wsListener{id: id, stop: make(chan struct{}), upgrader: websocket.Upgrader{
		Subprotocols: []string{"mqtt"},
		// Devices are not browsers and the key travels in the MQTT CONNECT, not in a cookie: any origin may connect.
		CheckOrigin: func(*http.Request) bool { return true },
	}}
}

func (l *wsListener) ID() string              { return l.id }
func (l *wsListener) Address() string         { return "router:" + relay.EdgeMQTTPath }
func (l *wsListener) Protocol() string        { return "ws" }
func (l *wsListener) Init(*slog.Logger) error { return nil }

// Serve records the broker's establish callback and waits until Close.
func (l *wsListener) Serve(establish listeners.EstablishFn) {
	l.mu.Lock()
	l.establish = establish
	l.mu.Unlock()
	<-l.stop
}

func (l *wsListener) Close(closeClients listeners.CloseFn) {
	l.mu.Lock()
	if !l.stopped {
		l.stopped = true
		close(l.stop)
	}
	l.mu.Unlock()
	closeClients(l.id)
}

func (l *wsListener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	l.mu.RLock()
	establish, stopped := l.establish, l.stopped
	l.mu.RUnlock()
	if establish == nil || stopped {
		w.Header().Set("Retry-After", "5")
		http.Error(w, "edge MQTT unavailable", http.StatusServiceUnavailable)
		return
	}
	c, err := l.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer c.Close()
	c.SetReadLimit(wsReadLimitBytes)
	_ = establish(l.id, &wsConn{Conn: c.UnderlyingConn(), c: c})
}

// wsConn is a WebSocket as the byte stream MQTT expects: binary messages in, one binary message per write out.
// Deadlines go to the underlying connection, so the broker's keepalive deadline applies.
type wsConn struct {
	net.Conn
	c *websocket.Conn
	r io.Reader
}

var errNotBinary = errors.New("edgemqtt: MQTT over WebSocket uses binary messages only")

func (ws *wsConn) Read(p []byte) (int, error) {
	for {
		if ws.r == nil {
			op, r, err := ws.c.NextReader()
			if err != nil {
				return 0, err
			}
			if op != websocket.BinaryMessage {
				return 0, errNotBinary
			}
			ws.r = r
		}
		n, err := ws.r.Read(p)
		if errors.Is(err, io.EOF) {
			ws.r = nil
			if n == 0 {
				continue // empty or finished message: take the next one
			}
			err = nil
		}
		return n, err
	}
}

func (ws *wsConn) Write(p []byte) (int, error) {
	if err := ws.c.WriteMessage(websocket.BinaryMessage, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (ws *wsConn) Close() error { return ws.c.Close() }
