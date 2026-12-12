// Package edgeadapt is the device protocol adapter engine of AgentRuntime Edge (monorepo
// docs/architecture/EDGE_RELIABILITY_SPEC.md section 14): third-party MQTT devices (Shelly Gen2/Gen3, Tasmota,
// generic switches and sensors) join by configuration, not firmware, and are marked best effort.
//
// An adapter plays the device's part in an ordinary relay session. It turns the device's MQTT publishes into the
// protocol v2 frames a native device would send (event, state, ack, error, outcome) and the core's frames into the
// device's publishes. The package is self-contained: it imports nothing of the relay, speaks frames as JSON bytes,
// and takes time from the caller.
//
// # Pieces
//
//   - Mapping format (spec 14.3): Compile validates a stored mapping and binds it to an endpoint's topic space
//     edge/ext/{endpoint_id}/; Validate gives control's save-time answer (every problem as {path, message}).
//     Placeholders, the JSONPath subset, coercion, payload templates ($map) and the reply, state and none
//     confirmations are all here.
//   - Templates (spec 14.4): six embedded JSON templates and Render (vars, computed vars, $for, $if). The vectors in
//     testdata/adapter_templates/ are copied to control so its renderer and validator give the same answers.
//   - Session: one per connection. Hello gives the synthesized hello; FromCore takes frames the core writes;
//     FromDevice takes device publishes; Tick/NextTick drive state coalescing (one state per resource per second,
//     latest wins) and confirmation timeouts. Events are deduped by topic and payload hash inside dedupe_window_s.
//
// # How the relay wires it in (relay/edgemqtt adapter.go, hook.go, wire.go; relay/edge.go)
//
// Built in part A3 step 2. Notes on the built form: the hello waits for CONNACK (mochi's OnSessionEstablished), so
// nothing reaches the device before it; the broker's packet ids to a device come from 32768..65535, because mochi
// shares one in-flight table for both directions and device stacks count from 1; retain is advertised so mochi
// accepts a retained will at CONNECT, but nothing is ever stored.
//
//  1. Verify: the verify answer gains protocol "adapted" and the mapping; Compile it with the endpoint id (a compile
//     error refuses the login as not authorized and is logged; control already validated it).
//  2. Login: the CONNECT username must be the endpoint id and the password its key. mochi v2.7.9 runs OnConnect after
//     ParseConnect set cl.ID and before session takeover (inheritClientSession) and Clients.Add, so the hook may set
//     cl.ID = endpoint id there: a takeover then replaces only the same endpoint's session.
//  3. ACL (spec 14.2): publishes and subscribes only under Base(endpoint)+"/"; out-of-space publishes are dropped (not
//     disconnected), out-of-space subscribes granted QoS 0 and never delivered to; retained publishes accepted but
//     not stored; native edge/v1/... topics refused for adapted endpoints and edge/ext/... for native ones.
//  4. Wire: an EdgeWire with OwnsKeepalive() true and Transport() mqtt. ReadFrame returns Session.Hello() first,
//     then Output.Frames. WriteFrame passes the core's frame to Session.FromCore. Every Output's Publishes are
//     written to that client only (QoS per Publish, never retained), like wire.go's down frames.
//  5. Device publishes inside the space go to Session.FromDevice (retained ones too). The will, when the client
//     drops without DISCONNECT, goes to FromDevice as well and is never published. Output.End ("disconnect") ends
//     the session as a disconnect; Output.Close (the core sent close) drops the client.
//  6. A timer runs Session.Tick at Session.NextTick() (re-armed after every call that returns output).
//  7. Output.Unconfirmed: the relay ends that command unknown with the reason (not_confirmable for confirm_by none,
//     final; no_ack when no reply or state came within timeout_s) and reports it as it reports its own timeouts. A
//     waiting SendEdgeCommand gets unknown with that UnknownReason. This needs a small relay hook (no v2 frame
//     carries "unknown").
//  8. Record ids are "<generation>.<epoch>.<n>" with the session epoch as boot; the relay's record id check allows
//     boot up to 2^32-1, so epochs must stay below that (they are per-endpoint counters).
//  9. The close route gains reason "reconfigured" (a saved mapping applies on the next connect).
package edgeadapt
