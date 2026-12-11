package edgemqtt

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strings"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/agentruntime-io/agentruntime-mcp-go/relay/edgeadapt"
)

const verifyTimeout = 15 * time.Second

// keepaliveFloor is MinKeepalive; tests lower it to see a keepalive drop without waiting 45 s.
var keepaliveFloor uint16 = MinKeepalive

// hook is the broker's whole policy: authentication (D4), clean sessions and keepalive (D7, D8), the topic ACL (D3)
// and the hand-off of device frames to the relay session.
type hook struct {
	mqtt.HookBase
	b *Broker
}

func (h *hook) ID() string { return "agentruntime-edge" }

func (h *hook) Provides(b byte) bool {
	return bytes.Contains([]byte{
		mqtt.OnConnect,
		mqtt.OnConnectAuthenticate,
		mqtt.OnSessionEstablish,
		mqtt.OnDisconnect,
		mqtt.OnPacketRead,
		mqtt.OnACLCheck,
		mqtt.OnPublish,
		mqtt.OnSubscribe,
		mqtt.OnSessionEstablished,
	}, []byte{b})
}

// OnConnect checks the key and the client id, answers the refusals itself (the broker's own refusal would always
// say "bad username or password"), and sets the session up: clean, no will, keepalive clamped.
func (h *hook) OnConnect(cl *mqtt.Client, pk packets.Packet) error {
	v5 := cl.Properties.ProtocolVersion >= 5
	refuse := func(code packets.Code, why string) error {
		log.Printf("edgemqtt: connect refused from %s (client id %.64q): %s", cl.Net.Remote, cl.ID, why)
		_ = h.b.mq.SendConnack(cl, code, false, nil)
		return code
	}
	notAuthorized := packets.ErrBadUsernameOrPassword // 3.1.1: return code 5 "not authorized"
	if v5 {
		notAuthorized = packets.ErrNotAuthorized
	}
	if h.b.relay.Draining() {
		// Reliability spec section 7.1: the router drains; the device comes back after its backoff, on another task.
		return refuse(packets.ErrServerUnavailable, "the router is draining")
	}
	if !pk.Connect.PasswordFlag || len(pk.Connect.Password) == 0 {
		return refuse(notAuthorized, "no password (the endpoint key)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), verifyTimeout)
	id, err := h.b.relay.VerifyEdgeKey(ctx, string(pk.Connect.Password))
	cancel()
	switch {
	case errors.Is(err, relay.ErrEdgeInvalidKey):
		return refuse(notAuthorized, err.Error())
	case errors.Is(err, relay.ErrEdgeEnrollmentPending):
		// Phase 5 D10: the key is right, the device waits for an admin. MQTT has no "pending" code: not authorized,
		// with the reason in the log; the device retries slowly as for any refusal.
		return refuse(notAuthorized, "enrollment_pending")
	case err != nil:
		return refuse(packets.ErrServerUnavailable, err.Error()) // fail closed
	}
	login := pendingLogin{id: id}
	if id.Adapted() {
		// Spec 14.2: the username names the endpoint; the client id is the device's own (rewritten below).
		if !pk.Connect.UsernameFlag || string(pk.Connect.Username) != id.EndpointID {
			return refuse(notAuthorized, "adapted endpoint: the username is not the key's endpoint id")
		}
		if len(cl.ID) > MaxAdaptedClientID {
			return refuse(packets.ErrClientIdentifierNotValid, "client id over 128 characters")
		}
		m, cerr := edgeadapt.Compile(id.Adapter, id.EndpointID)
		if cerr != nil {
			return refuse(notAuthorized, "adapted endpoint: the mapping does not compile: "+truncate(cerr.Error(), 300))
		}
		login.mapping = m
		if will := cl.Properties.Will; will.Flag == 1 && strings.HasPrefix(will.TopicName, m.Base+"/") {
			login.will = &adapterWill{topic: will.TopicName, payload: append([]byte(nil), will.Payload...)}
		}
		// mochi v2.7.9 runs OnConnect before the session takeover and Clients.Add: keyed on the endpoint id, a
		// takeover replaces only this endpoint's session.
		cl.ID = id.EndpointID
	} else if cl.ID != id.EndpointID {
		return refuse(packets.ErrClientIdentifierNotValid, "client id is not the key's endpoint id")
	}

	// Clean sessions only (D8): nothing outlives the connection. No will: a native device has no topic to leave one
	// on, and an adapted device's will is kept above for the adapter only (never published).
	cl.Properties.Clean = true
	cl.Properties.Props.SessionExpiryInterval = 0
	cl.Properties.Props.SessionExpiryIntervalFlag = false
	cl.Properties.Will = mqtt.Will{}
	// Keepalive (D7): 30..300 s. 0 (none) becomes the most we allow, so a silent client is still dropped.
	ka := cl.State.Keepalive
	switch {
	case ka == 0 || ka > MaxKeepalive:
		ka = MaxKeepalive
	case ka < keepaliveFloor:
		ka = keepaliveFloor
	}
	if ka != cl.State.Keepalive {
		cl.State.Keepalive = ka
		cl.State.ServerKeepalive = v5 // MQTT 5 clients are told; 3.1.1 has no way to say it
	}
	h.b.setPending(cl, login)
	return nil
}

func (h *hook) OnConnectAuthenticate(cl *mqtt.Client, _ packets.Packet) bool {
	return h.b.isPending(cl)
}

// OnSessionEstablish runs after authentication and before the broker's takeover of an older client with the same
// id and its CONNACK: the relay session starts here, so frames read after CONNACK find it.
func (h *hook) OnSessionEstablish(cl *mqtt.Client, _ packets.Packet) {
	id, ok := h.b.takePending(cl)
	if !ok {
		return
	}
	h.b.startSession(cl, id)
}

// OnSessionEstablished runs after CONNACK: an adapted session may now say hello (and so publish to the device).
func (h *hook) OnSessionEstablished(cl *mqtt.Client, _ packets.Packet) {
	if w := h.b.wireOf(cl); w != nil && w.ad != nil {
		w.ad.connackSent()
	}
}

func (h *hook) OnDisconnect(cl *mqtt.Client, err error, _ bool) { h.b.dropClient(cl, err) }

// OnACLCheck allows a device its own two topics, by exact name: publish on up, subscribe to down. A wildcard
// filter is never equal to either, so it is refused too.
//
// An adapted client may publish anywhere (OnPublish drops what is outside its space without disconnecting) and
// subscribe to anything OnSubscribe left it: its own space, or the void topic an outside filter was moved to.
func (h *hook) OnACLCheck(cl *mqtt.Client, topic string, write bool) bool {
	if cl.Net.Inline {
		return true
	}
	if w := h.b.wireOf(cl); w != nil && w.ad != nil {
		return write || w.ad.inSpace(topic)
	}
	if write {
		return topic == UpTopic(cl.ID)
	}
	return topic == DownTopic(cl.ID)
}

// OnPacketRead refuses what MQTT 3.1.1 cannot refuse politely, by disconnecting: a publish on any topic but up, a
// subscription to anything but down, any retained publish. MQTT 5 clients get reason codes: a retained publish and
// a QoS 0 publish on a wrong topic disconnect with a reason code; a QoS 1 publish on a wrong topic gets PUBACK "not
// authorized" and a bad filter SUBACK "not authorized" from the ACL.
func (h *hook) OnPacketRead(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	if w := h.b.wireOf(cl); w != nil && w.ad != nil {
		return pk, nil // adapted: nothing is refused by disconnecting (spec 14.2)
	}
	v5 := cl.Properties.ProtocolVersion >= 5
	switch pk.FixedHeader.Type {
	case packets.Publish:
		if pk.FixedHeader.Retain {
			return pk, h.disconnect(cl, packets.ErrRetainNotSupported, "retained publish")
		}
		if pk.TopicName != UpTopic(cl.ID) && (!v5 || pk.FixedHeader.Qos == 0) {
			return pk, h.disconnect(cl, packets.ErrNotAuthorized, "publish on "+truncate(pk.TopicName, 128))
		}
	case packets.Subscribe:
		if v5 {
			break
		}
		for _, f := range pk.Filters {
			if f.Filter != DownTopic(cl.ID) {
				return pk, h.disconnect(cl, packets.ErrNotAuthorized, "subscribe to "+truncate(f.Filter, 128))
			}
		}
	}
	return pk, nil
}

func (h *hook) disconnect(cl *mqtt.Client, code packets.Code, why string) error {
	log.Printf("edgemqtt: endpoint %.64s refused: %s", cl.ID, why)
	if cl.Properties.ProtocolVersion >= 5 {
		_ = h.b.mq.DisconnectClient(cl, code)
	}
	return packets.ErrRejectPacket // the only OnPacketRead error the broker acts on: it drops the client
}

// OnPublish hands a frame published on up to the relay session and keeps it from the broker's routing (QoS 1 is
// still acknowledged). It blocks while the session is busy, which slows a flooding device down.
func (h *hook) OnPublish(cl *mqtt.Client, pk packets.Packet) (packets.Packet, error) {
	if cl.Net.Inline {
		return pk, nil
	}
	w := h.b.wireOf(cl)
	if w != nil && w.ad != nil {
		// Adapted: inside the space (retained included) to the adapter; outside dropped. Never routed or stored.
		if w.ad.inSpace(pk.TopicName) {
			w.ad.fromDevice(pk.TopicName, append([]byte(nil), pk.Payload...))
		} else {
			w.ad.dropOutside(pk.TopicName)
		}
		return pk, packets.CodeSuccessIgnore
	}
	if w == nil || pk.TopicName != UpTopic(cl.ID) {
		return pk, packets.ErrRejectPacket
	}
	w.deliver(append([]byte(nil), pk.Payload...))
	return pk, packets.CodeSuccessIgnore
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// OnSubscribe moves an adapted client's out-of-space filters to its void topic (granted QoS 0, never delivered to)
// and asks for no retained messages on any of its filters. Native clients pass through to the ACL.
func (h *hook) OnSubscribe(cl *mqtt.Client, pk packets.Packet) packets.Packet {
	if w := h.b.wireOf(cl); w != nil && w.ad != nil {
		return w.ad.subscribe(pk)
	}
	return pk
}
