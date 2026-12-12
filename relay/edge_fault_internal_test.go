//go:build edgefault

package relay

import (
	"sync/atomic"
	"testing"
	"time"
)

// TestEdgeFaultHook drives the edgefault hooks at boundaries 2 (dispatch) and 8 (ack): a drop at 2 loses the
// connection before the frame goes out; a kill at 8 ends the process before anyone hears of the ack.
func TestEdgeFaultHook(t *testing.T) {
	var killed atomic.Int32
	edgeFaultExit = func() { killed.Add(1) }
	t.Cleanup(func() { FaultHook = nil })

	b := newFakeEdgeBackend()
	srv, ts := newEdgeServer(t, b)
	ws, w := connectReady(t, ts)
	FaultHook = func(p EdgeFaultPoint, ep, cmd string) EdgeFaultAction {
		if p == EdgeFaultAck && cmd == "cmd_k" {
			return EdgeFaultKill
		}
		if p == EdgeFaultDispatch && cmd == "cmd_d" {
			return EdgeFaultDrop
		}
		return EdgeFaultNone
	}
	res := make(chan EdgeCommandResult, 1)
	go func() {
		res <- srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: "cmd_k", Resource: "relay1", Command: "set_relay", Epoch: wsEpoch(w), Timeout: 300 * time.Millisecond})
	}()
	readUntil(t, ws, "command")
	sendJSON(t, ws, `{"v":2,"type":"ack","id":"cmd_k","status":"done"}`)
	<-res
	if killed.Load() != 1 {
		t.Fatal("no kill at boundary 8")
	}
	r := srv.SendEdgeCommand(t.Context(), "ep_1", EdgeCommand{ID: "cmd_d", Resource: "relay1", Command: "set_relay", Epoch: wsEpoch(w), Timeout: time.Second})
	if r.Status != EdgeCommandUnknown && r.Status != EdgeCommandNotConnected {
		t.Fatalf("drop at boundary 2: %+v", r)
	}
	expectClosed(t, ws)
}
