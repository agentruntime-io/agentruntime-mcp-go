package edgemqtt

import (
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
)

// wire is one MQTT client as a relay.EdgeWire: frames published on up are read, frames written go out as QoS 1
// publishes on down to this client only.
type wire struct {
	b        *Broker
	cl       *mqtt.Client
	endpoint string
	down     string

	in         chan []byte
	closed     chan struct{}
	closeOnce  sync.Once
	endErr     atomic.Value // error, set before closed is closed
	registered chan struct{}
	regOnce    sync.Once

	wmu    sync.Mutex // one down publish at a time: packet ids and the unacknowledged count stay consistent
	nextID uint16     // the last packet id this wire used (guarded by wmu)

	ad *adapter // set for an adapted endpoint (adapter.go): the wire then speaks for the device
}

var (
	_ relay.EdgeWire          = (*wire)(nil)
	_ relay.EdgeWireSession   = (*wire)(nil)
	_ relay.EdgeWireRegistrar = (*wire)(nil)
)

func newWire(b *Broker, cl *mqtt.Client, endpoint string) *wire {
	return &wire{b: b, cl: cl, endpoint: endpoint, down: DownTopic(endpoint),
		in: make(chan []byte, inboundQueue), closed: make(chan struct{}), registered: make(chan struct{})}
}

// end marks the client gone; ReadFrame returns err once the frames already read are taken.
func (w *wire) end(err error) {
	w.closeOnce.Do(func() {
		w.endErr.Store(err)
		close(w.closed)
		if w.ad != nil {
			w.ad.end()
		}
	})
}

// deliver queues a frame from the device, waiting while the session is busy; dropped once the wire is closed.
func (w *wire) deliver(frame []byte) {
	select {
	case w.in <- frame:
	case <-w.closed:
	}
}

func (w *wire) ReadFrame() ([]byte, bool, error) {
	if w.ad != nil {
		return w.ad.read()
	}
	select {
	case f := <-w.in:
		return f, true, nil
	default:
	}
	select {
	case f := <-w.in:
		return f, true, nil
	case <-w.closed:
		select {
		case f := <-w.in: // frames that arrived before the disconnect (a sleep frame, say) come first
			return f, true, nil
		default:
		}
		err, _ := w.endErr.Load().(error)
		if err == nil {
			err = errDisconnected
		}
		return nil, false, err
	}
}

// WriteFrame publishes one frame on the device's down topic at QoS 1. It is written to this client directly, so a
// frame of a replaced connection can never reach its successor. On an adapted endpoint the frame goes to the
// adapter instead, which publishes on the device's own topics.
func (w *wire) WriteFrame(b []byte) error {
	if w.ad != nil {
		return w.ad.write(b)
	}
	return w.publish(w.down, b, 1)
}

// publish writes one publish to this client only, never retained: QoS 1 counts against the unacknowledged limit,
// QoS 0 has no packet id.
func (w *wire) publish(topic string, payload []byte, qos byte) error {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	select {
	case <-w.closed:
		return errWireClosed
	default:
	}
	cl := w.cl
	if cl.Closed() {
		return errWireClosed
	}
	limit := MaxUnackedDown
	if rm := int(cl.Properties.Props.ReceiveMaximum); rm > 0 && rm < limit {
		limit = rm // an MQTT 5 client's own Receive Maximum
	}
	if qos == 0 {
		return cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish}, TopicName: topic,
			Payload: payload, Created: time.Now().Unix()})
	}
	if cl.State.Inflight.Len() >= limit {
		return errTooManyUnack
	}
	id, ok := w.packetID()
	if !ok {
		return errTooManyUnack
	}
	pk := packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
		TopicName:   topic,
		Payload:     payload,
		PacketID:    uint16(id),
		Created:     time.Now().Unix(),
	}
	if cl.State.Inflight.Set(pk) { // removed by the broker when the PUBACK arrives
		atomic.AddInt64(&w.b.mq.Info.Inflight, 1)
	}
	if err := cl.WritePacket(pk); err != nil {
		if cl.State.Inflight.Delete(pk.PacketID) {
			atomic.AddInt64(&w.b.mq.Info.Inflight, -1)
		}
		return err
	}
	return nil
}

// SendClose tells an MQTT 5 client why it is being dropped (DISCONNECT with a reason code). MQTT 3.1.1 has no
// server DISCONNECT; the close frame said it already.
func (w *wire) SendClose(reason string) {
	if w.cl.Properties.ProtocolVersion < 5 || w.cl.Closed() {
		return
	}
	code := packets.ErrNotAuthorized // revoked, rotated
	switch reason {
	case relay.EdgeCloseReplaced:
		code = packets.ErrSessionTakenOver
	case relay.EdgeCloseServerShutdown:
		code = packets.ErrServerShuttingDown
	case relay.EdgeReasonSleep:
		code = packets.CodeDisconnect
	case relay.EdgeCloseReconfigured:
		code = packets.ErrAdministrativeAction
	}
	_ = w.b.mq.DisconnectClient(w.cl, code)
}

func (w *wire) Close() error {
	w.end(errWireClosed)
	w.cl.Stop(errWireClosed)
	return nil
}

func (w *wire) SetReadLimit(int64)              {} // the broker's packet limit applies (MaxPacketBytes)
func (w *wire) SetReadDeadline(time.Time) error { return nil }
func (w *wire) OwnsKeepalive() bool             { return true }
func (w *wire) Transport() string               { return relay.EdgeTransportMQTT }
func (w *wire) EdgeRegistered()                 { w.regOnce.Do(func() { close(w.registered) }) }

// EdgeSessionStarted keeps the session's handle: an adapted command that cannot be confirmed ends unknown through it.
func (w *wire) EdgeSessionStarted(h relay.EdgeSessionHandle) {
	if w.ad != nil {
		w.ad.handle.Store(&h)
	}
}

// Packet ids of the broker's publishes to a device come from the upper half of the id space. mochi keeps one
// in-flight table per client for both directions, so an id the broker uses while the device still owes its PUBACK
// makes the device's own packet with that id fail (a SUBSCRIBE gets 0x91 "packet identifier in use"). Device MQTT
// stacks count their ids up from 1, and adapted devices subscribe while the adapter's on_connect publishes go out.
const (
	firstDownPacketID = 32768
	lastDownPacketID  = 65535
)

// packetID picks the next free id in the upper half; called with wmu held.
func (w *wire) packetID() (uint16, bool) {
	id := w.nextID
	for range lastDownPacketID - firstDownPacketID + 1 {
		if id < firstDownPacketID || id == lastDownPacketID {
			id = firstDownPacketID
		} else {
			id++
		}
		if _, used := w.cl.State.Inflight.Get(id); !used {
			w.nextID = id
			return id, true
		}
	}
	return 0, false
}
