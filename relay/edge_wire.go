package relay

// The transport under one edge session. The session (edge_conn.go) speaks the protocol v2 frames; a wire only moves them.
// The WebSocket wire is /v1/edge/connect. Other transports (MQTT, Phase 4) implement EdgeWire in their own package.

import (
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// EdgeWire carries the frames of one device connection.
type EdgeWire interface {
	// ReadFrame blocks for the next frame from the device. text is false for a frame the protocol does not use
	// (a binary WebSocket frame). An error ends the session; an error whose Timeout() is true (net.Error) reads as
	// heartbeat_timeout.
	ReadFrame() (data []byte, text bool, err error)
	// WriteFrame sends one frame to the device. Safe for concurrent use.
	WriteFrame(b []byte) error
	// SendClose ends the transport politely after the protocol's close frame (WebSocket: close 1000 <reason>).
	SendClose(reason string)
	// Close drops the transport at once; a ReadFrame in progress returns an error.
	Close() error
	// SetReadLimit sets the largest frame ReadFrame accepts. Called only from the read loop.
	SetReadLimit(n int64)
	// SetReadDeadline bounds the next ReadFrame. Called only from the read loop, and only when OwnsKeepalive is
	// false.
	SetReadDeadline(t time.Time) error
	// OwnsKeepalive reports that the transport keeps the connection alive and drops a silent device itself (MQTT
	// keepalive). The session then sends no ping frames and sets no read deadline.
	OwnsKeepalive() bool
	// Transport names the transport in connectivity reports: EdgeTransportWS or EdgeTransportMQTT. Only a WebSocket
	// connection may serve local MCP servers (mcp_server resources).
	Transport() string
}

// EdgeBinaryWire is an optional EdgeWire extension for a transport that tells text from binary frames (WebSocket):
// a compact session's frames go out with WriteBinaryFrame. A wire without it carries compact frames with
// WriteFrame (MQTT payloads are bytes).
type EdgeBinaryWire interface {
	WriteBinaryFrame(b []byte) error
}

// EdgeWireRegistrar is an optional EdgeWire extension. EdgeRegistered is called once, when the session is in the
// connection table (and claimed in the registry) and before it reads a frame: from then on the endpoint's previous
// connection is being replaced by this one. The MQTT broker waits for it before its own client takeover.
type EdgeWireRegistrar interface {
	EdgeRegistered()
}

// EdgeWireSession is an optional EdgeWire extension for a wire that speaks for the device (the adapter wire of
// relay/edgemqtt, reliability spec 14.1). EdgeSessionStarted is called once, before the first ReadFrame.
type EdgeWireSession interface {
	EdgeSessionStarted(h EdgeSessionHandle)
}

// EdgeSessionHandle lets such a wire end a command with an outcome no v2 frame carries.
type EdgeSessionHandle struct{ ec *edgeConn }

// CommandUnknown ends command id unknown with reason (EdgeUnknownNotConfirmable or EdgeUnknownNoAck): a waiting
// SendEdgeCommand gets that answer (the router reports it); when nobody waits, the relay reports no_answer itself.
func (h EdgeSessionHandle) CommandUnknown(id string, seq int64, reason, msg string) {
	ec := h.ec
	if ec == nil || id == "" {
		return
	}
	if seq == 0 {
		seq = ec.seqOf(id)
	}
	if ec.deliver(id, EdgeCommandResult{ID: id, Status: EdgeCommandUnknown, UnknownReason: reason, Error: msg}) {
		return
	}
	ec.report(EdgeCommandReport{ID: id, Seq: seq, Report: EdgeReportNoAnswer, UnknownReason: reason, Error: msg}, "adapter")
}

// wsEdgeWire is the WebSocket wire. gorilla/websocket allows one writer at a time, so writes take one lock and
// carry the relay's write deadline.
type wsEdgeWire struct {
	ws *websocket.Conn
	mu sync.Mutex
}

func newWSEdgeWire(ws *websocket.Conn) *wsEdgeWire { return &wsEdgeWire{ws: ws} }

func (w *wsEdgeWire) ReadFrame() ([]byte, bool, error) {
	mt, data, err := w.ws.ReadMessage()
	return data, mt == websocket.TextMessage, err
}

func (w *wsEdgeWire) WriteFrame(b []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.ws.SetWriteDeadline(time.Now().Add(relayWriteTimeout))
	return w.ws.WriteMessage(websocket.TextMessage, b)
}

// WriteBinaryFrame sends one binary frame (a compact codec session, monorepo docs/architecture/
// EDGE_COMPACT_PROTOCOL_SPEC.md section 3).
func (w *wsEdgeWire) WriteBinaryFrame(b []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.ws.SetWriteDeadline(time.Now().Add(relayWriteTimeout))
	return w.ws.WriteMessage(websocket.BinaryMessage, b)
}

func (w *wsEdgeWire) SendClose(reason string) {
	_ = w.ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, reason), time.Now().Add(time.Second))
}

func (w *wsEdgeWire) Close() error                      { return w.ws.Close() }
func (w *wsEdgeWire) SetReadLimit(n int64)              { w.ws.SetReadLimit(n) }
func (w *wsEdgeWire) SetReadDeadline(t time.Time) error { return w.ws.SetReadDeadline(t) }
func (w *wsEdgeWire) OwnsKeepalive() bool               { return false }
func (w *wsEdgeWire) Transport() string                 { return EdgeTransportWS }

// attachEdgeWire wires c to an edge wire: a failed write leaves the wire unusable, so it closes the session.
func attachEdgeWire(c *Conn, w EdgeWire) {
	c.Send = func(b []byte) error {
		err := w.WriteFrame(b)
		if err != nil {
			c.Close()
		}
		return err
	}
	c.closer = w.Close
}
