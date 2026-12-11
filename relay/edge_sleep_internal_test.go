package relay

import (
	"context"
	"testing"
	"time"
)

// Phase 4 D9 on the WebSocket transport: welcome.queued and the sleep frame.

func TestEdgeWelcomeQueued(t *testing.T) {
	b := newFakeEdgeBackend()
	b.queued = 3
	_, ts := newEdgeServer(t, b)
	_, w := connectReady(t, ts)
	if w["queued"] != float64(3) {
		t.Fatalf("welcome.queued = %v, want 3", w["queued"])
	}
}

func TestEdgeSleepFrame(t *testing.T) {
	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	ws, _ := connectReady(t, ts)
	edgeWaitFor(t, "online", func() bool { c, _, _, _ := b.snapshot(); return len(c) == 1 })
	if c, _, _, _ := b.snapshot(); c[0].Transport != EdgeTransportWS {
		t.Fatalf("online transport %q, want ws", c[0].Transport)
	}

	for _, bad := range []string{`{"v":2,"type":"sleep"}`, `{"v":2,"type":"sleep","for_s":0}`, `{"v":2,"type":"sleep","for_s":1.5}`,
		`{"v":2,"type":"sleep","for_s":"60"}`, `{"v":2,"type":"sleep","for_s":604801}`} {
		sendJSON(t, ws, bad)
		expectError(t, ws, "invalid_sleep")
	}

	before := time.Now()
	sendJSON(t, ws, `{"v":2,"type":"sleep","for_s":120}`)
	// After the sleep frame the endpoint takes no new commands: callers get not_connected and queue.
	edgeWaitFor(t, "not ready", func() bool { return !srv.EdgeConnected("ep_1") })
	res := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Epoch: srv.EdgeEpoch("ep_1"), ID: "cmd_1", Resource: "relay1", Command: "set_relay", Args: []byte(`{"on":true}`)})
	if res.Status != EdgeCommandNotConnected {
		t.Fatalf("command to a sleeping device: %+v", res)
	}
	_ = ws.Close()
	edgeWaitFor(t, "offline", func() bool { c, _, _, _ := b.snapshot(); return len(c) == 2 })
	c, _, _, _ := b.snapshot()
	off := c[1]
	if off.Status != EdgeOffline || off.Reason != EdgeReasonSleep || off.Transport != EdgeTransportWS {
		t.Fatalf("offline report %+v", off)
	}
	if d := off.WakeAt.Sub(before); d < 119*time.Second || d > 125*time.Second {
		t.Fatalf("wake_at %s is %s after the sleep frame, want about 120 s", off.WakeAt, d)
	}
}

func TestEdgeSleepBeforeWelcomeRefused(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)
	ws, _, err := dialEdge(t, ts, edgeTestKey)
	if err != nil {
		t.Fatal(err)
	}
	sendJSON(t, ws, `{"v":2,"type":"sleep","for_s":60}`)
	expectError(t, ws, "not_ready")
}
