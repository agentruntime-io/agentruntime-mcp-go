package edgeredis_test

// Registry fencing by session epoch (monorepo docs/architecture/EDGE_RELIABILITY_SPEC.md section 8.4), with two relay
// servers on one Redis.

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
	"github.com/gorilla/websocket"
)

func TestEpochFencingAcrossTasks(t *testing.T) {
	c := redisClient(t)
	p := prefix()
	b := &backend{}
	ttl := 600 * time.Millisecond
	a := newTask(t, c, p, "task-a", ttl, b)
	bb := newTask(t, c, p, "task-b", ttl, b)
	ctx := context.Background()

	// The claim carries the session's epoch, and the endpoint's epoch mark follows it.
	d1 := connect(t, a, "d1")
	o1, _ := a.reg.Owner(ctx, "ep_1")
	e1 := a.srv.EdgeEpoch("ep_1")
	if o1.TaskID != "task-a" || o1.Epoch == 0 || o1.Epoch != e1 || bb.srv.EdgeEpoch("ep_1") != e1 {
		t.Fatalf("owner %+v epoch %d", o1, e1)
	}
	if mark, _ := c.Get(ctx, p+"epoch:ep_1").Result(); mark != strconv.FormatInt(e1, 10) {
		t.Fatalf("mark %q, want %d", mark, e1)
	}

	// The device reconnects to task b: a newer epoch, the old session is replaced.
	d2 := connect(t, bb, "d2")
	d1.expect(t, "close", relay.EdgeCloseReplaced)
	e2 := bb.srv.EdgeEpoch("ep_1")
	if o, _ := a.reg.Owner(ctx, "ep_1"); o.TaskID != "task-b" || o.Epoch != e2 || e2 <= e1 {
		t.Fatalf("owner after reconnect %+v (e1 %d e2 %d)", o, e1, e2)
	}

	// An older session can no longer claim the endpoint.
	if _, err := a.reg.Claim(ctx, "ep_1", "zombie", e1); !errors.Is(err, relay.ErrEdgeStaleClaim) {
		t.Fatalf("stale claim: %v", err)
	}
	if o, _ := a.reg.Owner(ctx, "ep_1"); o.TaskID != "task-b" || o.Epoch != e2 {
		t.Fatalf("owner after the stale claim %+v", o)
	}

	// A command for the old epoch, forwarded to the holder, is not sent (the holder answers Held: false).
	if r := a.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{ID: "cmd_old", Resource: "relay1", Command: "set_relay", Epoch: e1}); r.Status != relay.EdgeCommandNotConnected {
		t.Fatalf("old-epoch command: %+v", r)
	}
	if r := a.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{ID: "cmd_new", Resource: "relay1", Command: "set_relay", Epoch: e2}); r.Status != relay.EdgeCommandDone {
		t.Fatalf("current-epoch command: %+v", r)
	}
	if f := d2.expect(t, "command", ""); f["id"] != "cmd_new" || f["epoch"] != float64(e2) {
		t.Fatalf("d2 got %v; the old-epoch command must never reach it", f)
	}
	// journal_ack crosses tasks too, to the session the owner value names.
	if !a.srv.SendEdgeJournalAck("ep_1", []int64{5}) {
		t.Fatal("journal_ack via the other task")
	}
	d2.expect(t, "journal_ack", "")

	// Refresh: an expired owner key is claimed again only while the epoch mark is still the holder's.
	c.Del(ctx, p+"conn:ep_1")
	waitFor(t, "re-claimed by refresh", 3*time.Second, func() bool {
		o, _ := a.reg.Owner(ctx, "ep_1")
		return o.TaskID == "task-b" && o.Epoch == e2
	})
	c.Set(ctx, p+"epoch:ep_1", strconv.FormatInt(e2+100, 10), time.Hour) // a newer session claimed elsewhere
	c.Del(ctx, p+"conn:ep_1")
	time.Sleep(3 * ttl)
	if o, _ := a.reg.Owner(ctx, "ep_1"); !o.Empty() {
		t.Fatalf("refresh re-claimed under a newer epoch mark: %+v", o)
	}

	// A new session whose epoch is below the mark is refused at its claim and closed (replaced), with no welcome.
	ws, _, err := dial(a)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"v":2,"type":"hello","fw":"t","capabilities":`+testCaps+`}`)); err != nil {
		t.Fatal(err)
	}
	_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			t.Fatalf("no close frame: %v", err)
		}
		var m map[string]any
		_ = json.Unmarshal(data, &m)
		if m["type"] == "welcome" {
			t.Fatalf("a session below the epoch mark got a welcome: %s", data)
		}
		if m["type"] == "close" {
			if m["reason"] != relay.EdgeCloseReplaced {
				t.Fatalf("close %s", data)
			}
			break
		}
	}
}

// TestDrainReleasesClaims: a draining task gives up its claims at once, so other tasks stop routing to it.
func TestDrainReleasesClaims(t *testing.T) {
	c := redisClient(t)
	p := prefix()
	b := &backend{}
	a := newTask(t, c, p, "task-a", 30*time.Second, b)
	bb := newTask(t, c, p, "task-b", 30*time.Second, b)
	ctx := context.Background()
	d := connect(t, a, "d1")
	done := make(chan relay.EdgeDrainReport, 1)
	go func() {
		done <- a.srv.Drain(ctx, relay.EdgeDrainOptions{Window: 300 * time.Millisecond, ReconnectSpread: time.Second})
	}()
	waitFor(t, "claim released", 3*time.Second, func() bool { o, _ := a.reg.Owner(ctx, "ep_1"); return o.Empty() })
	if r := bb.srv.SendEdgeCommand(ctx, "ep_1", relay.EdgeCommand{Resource: "relay1", Command: "set_relay", Epoch: 1}); r.Status != relay.EdgeCommandNotConnected {
		t.Fatalf("command to a draining task: %+v", r)
	}
	d.expect(t, "close", relay.EdgeCloseServerShutdown)
	if rep := <-done; rep.Connections != 1 {
		t.Fatalf("report %+v", rep)
	}
}
