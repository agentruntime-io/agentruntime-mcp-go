package edgemqtt

// Adapted devices (monorepo docs/architecture/EDGE_RELIABILITY_SPEC.md section 14): a third-party MQTT device
// (Shelly, Tasmota, generic) whose endpoint is protocol "adapted". The relay's adapter (package relay/edgeadapt)
// plays the device's part in an ordinary relay session: the wire hands the core a synthesized hello, turns the
// device's publishes into protocol frames and the core's frames into publishes to the device.

import (
	"encoding/json"
	"log"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/agentruntime-io/agentruntime-mcp-go/relay/edgeadapt"
)

const (
	// MaxAdaptedClientID bounds an adapted device's MQTT client id (spec 14.2); the broker keys the session on the
	// endpoint id instead.
	MaxAdaptedClientID = 128
	// adapterQueue is how many frames from the device may wait for the session before a device publish waits.
	// Frames the core's own writes produce never wait (the core may write from its read loop).
	adapterQueue = 64
	// adapterTickSlack delays the adapter's timer past NextTick: the core allows state frames 100 ms early only, and
	// queueing may put two coalesced states closer together than the adapter sent them.
	adapterTickSlack = 50 * time.Millisecond
	// dropLogEvery bounds the log of out-of-space publishes per client (spec 14.2: counted, logged once a minute).
	dropLogEvery = time.Minute
	// voidSuffix is where an out-of-space subscription is moved: a topic nothing ever publishes or retains on.
	voidSuffix = "/$void"
)

// adapterWill is an adapted device's last will, kept only to read "offline" (spec 14.2); it is never published.
type adapterWill struct {
	topic   string
	payload []byte
}

// pendingLogin is a CONNECT that OnConnect verified, waiting for OnSessionEstablish.
type pendingLogin struct {
	id      relay.EdgeIdentity
	mapping *edgeadapt.Mapping // adapted endpoints only
	will    *adapterWill
}

// adapter is the adapted half of a wire.
type adapter struct {
	w    *wire
	sess *edgeadapt.Session
	base string // edge/ext/{endpoint id}
	will *adapterWill

	helloOut  bool          // read loop only
	connacked chan struct{} // closed once the broker has sent CONNACK
	connOnce  sync.Once

	mu     sync.Mutex
	queue  [][]byte
	notify chan struct{} // a frame was queued
	space  chan struct{} // the queue shrank
	timer  *time.Timer
	stop   bool

	handle atomic.Pointer[relay.EdgeSessionHandle]

	dropped atomic.Uint64 // out-of-space publishes
	dropLog atomic.Int64  // unix nanos of the last drop log line
}

func newAdapter(w *wire, m *edgeadapt.Mapping, will *adapterWill) *adapter {
	return &adapter{w: w, sess: edgeadapt.NewSession(m), base: m.Base, will: will,
		notify: make(chan struct{}, 1), space: make(chan struct{}, 1), connacked: make(chan struct{})}
}

// connackSent lets the session start: nothing may reach the device before its CONNACK, and the synthesized hello
// would otherwise race it (the welcome's on_connect publishes follow the hello at once).
func (a *adapter) connackSent() { a.connOnce.Do(func() { close(a.connacked) }) }

// inSpace reports whether topic (or filter) lies under the endpoint's edge/ext/{id}/.
func (a *adapter) inSpace(topic string) bool {
	return strings.HasPrefix(topic, a.base+"/") && len(topic) > len(a.base)+1
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// read is the adapted wire's ReadFrame: the synthesized hello first, then the frames the adapter produced.
func (a *adapter) read() ([]byte, bool, error) {
	if !a.helloOut {
		select {
		case <-a.connacked:
		case <-a.w.closed:
			err, _ := a.w.endErr.Load().(error)
			if err == nil {
				err = errDisconnected
			}
			return nil, false, err
		}
		a.helloOut = true
		return a.sess.Hello(), true, nil
	}
	for {
		if f, ok := a.pop(); ok {
			return f, true, nil
		}
		select {
		case <-a.notify:
		case <-a.w.closed:
			if f, ok := a.pop(); ok { // frames made before the end (a will's state) come first
				return f, true, nil
			}
			err, _ := a.w.endErr.Load().(error)
			if err == nil {
				err = errDisconnected
			}
			return nil, false, err
		}
	}
}

func (a *adapter) pop() ([]byte, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.queue) == 0 {
		return nil, false
	}
	f := a.queue[0]
	a.queue[0] = nil
	a.queue = a.queue[1:]
	signal(a.space)
	return f, true
}

// push queues frames for the session. Device-sourced frames wait while the queue is full (a flooding device slows
// down, as on the native wire); frames from the core's own writes never wait.
func (a *adapter) push(frames [][]byte, fromDevice bool) {
	if len(frames) == 0 {
		return
	}
	for {
		a.mu.Lock()
		if !fromDevice || len(a.queue) < adapterQueue {
			a.queue = append(a.queue, frames...)
			a.mu.Unlock()
			signal(a.notify)
			return
		}
		a.mu.Unlock()
		select {
		case <-a.space:
		case <-a.w.closed:
			return
		}
	}
}

// write is the adapted wire's WriteFrame: the core's frame goes to the adapter.
func (a *adapter) write(b []byte) error {
	select {
	case <-a.w.closed:
		return errWireClosed
	default:
	}
	var head struct {
		Type   string `json:"type"`
		Epoch  int64  `json:"epoch"`
		Reason string `json:"reason"`
	}
	if json.Unmarshal(b, &head) == nil && head.Type == "welcome" && head.Epoch > math.MaxUint32 {
		// Record ids are "<generation>.<epoch>.<n>" and the core allows a boot up to 2^32-1 (spec 14.1).
		log.Printf("edgemqtt: endpoint %s: session epoch %d is too large for adapter record ids; closing", a.w.endpoint, head.Epoch)
		a.w.end(errDisconnected)
		return errWireClosed
	}
	out := a.sess.FromCore(b, time.Now())
	if out.Close {
		// The device does not read close frames: tell an MQTT 5 client why now (DISCONNECT with a reason code),
		// before the read side ends and the core drops the client.
		a.w.SendClose(head.Reason)
	}
	a.apply(out, false)
	return nil
}

// fromDevice takes one publish of the device inside its space (retained ones too).
func (a *adapter) fromDevice(topic string, payload []byte) {
	a.apply(a.sess.FromDevice(topic, payload, time.Now()), true)
}

// dropOutside counts a publish outside the space and logs at most once a minute.
func (a *adapter) dropOutside(topic string) {
	n := a.dropped.Add(1)
	now := time.Now().UnixNano()
	last := a.dropLog.Load()
	if now-last >= int64(dropLogEvery) && a.dropLog.CompareAndSwap(last, now) {
		log.Printf("edgemqtt: endpoint %s: publish on %q outside %s/ dropped (%d so far)", a.w.endpoint, truncate(topic, 128), a.base, n)
	}
}

// apply carries out one adapter output.
func (a *adapter) apply(out edgeadapt.Output, fromDevice bool) {
	a.push(out.Frames, fromDevice)
	for _, p := range out.Publishes {
		if err := a.w.publish(p.Topic, p.Payload, p.QoS); err != nil {
			log.Printf("edgemqtt: endpoint %s: publish to the device on %s failed: %v", a.w.endpoint, truncate(p.Topic, 128), err)
		}
	}
	if len(out.Unconfirmed) > 0 {
		if h := a.handle.Load(); h != nil {
			for _, u := range out.Unconfirmed {
				msg := "the device's mapping cannot confirm this command"
				if u.Reason == edgeadapt.ReasonNoAck {
					msg = "no reply or state from the device within the mapping's timeout_s"
				}
				go h.CommandUnknown(u.ID, u.Seq, u.Reason, msg) // never under a lock the core's write may hold
			}
		}
	}
	switch {
	case out.Close:
		// The core sent close: end the read side now; the core then sends DISCONNECT (MQTT 5) and drops the client.
		a.w.end(errWireClosed)
	case out.End != "":
		// The device said it is offline (the mapped online topic or its will): the session ends as a disconnect.
		a.w.end(errDisconnected)
	}
	a.arm()
}

// arm sets the timer to the adapter's next tick.
func (a *adapter) arm() {
	next := a.sess.NextTick()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stop {
		return
	}
	if next.IsZero() {
		if a.timer != nil {
			a.timer.Stop()
		}
		return
	}
	d := time.Until(next) + adapterTickSlack
	if a.timer == nil {
		a.timer = time.AfterFunc(d, a.tick)
		return
	}
	a.timer.Reset(d)
}

func (a *adapter) tick() {
	select {
	case <-a.w.closed:
		return
	default:
	}
	a.apply(a.sess.Tick(time.Now()), false)
}

// end stops the timer; called once when the wire ends.
func (a *adapter) end() {
	a.mu.Lock()
	a.stop = true
	if a.timer != nil {
		a.timer.Stop()
	}
	a.mu.Unlock()
	if n := a.dropped.Load(); n > 0 {
		log.Printf("edgemqtt: endpoint %s: %d publishes outside %s/ dropped in this session", a.w.endpoint, n, a.base)
	}
}

// disconnected handles the client leaving: a will (the client dropped without DISCONNECT) goes to the adapter,
// which reads it as the device going offline; it is never published.
func (a *adapter) disconnected(cause error) {
	if cause != nil && a.will != nil {
		a.fromDevice(a.will.topic, a.will.payload)
	}
}

// subscribe rewrites an adapted client's SUBSCRIBE (spec 14.2): filters inside the space stay; any other filter
// is granted at QoS 0 and moved to a topic nothing publishes on, so it is never delivered to. No subscription gets
// retained messages (the broker keeps none of the devices', but it does keep its own $SYS ones).
func (a *adapter) subscribe(pk packets.Packet) packets.Packet {
	filters := make(packets.Subscriptions, len(pk.Filters))
	for i, f := range pk.Filters {
		if !a.inSpace(f.Filter) {
			f.Filter = a.base + voidSuffix
			f.Qos = 0
			f.Identifier = 0
		}
		f.RetainHandling = 2
		filters[i] = f
	}
	pk.Filters = filters
	return pk
}
