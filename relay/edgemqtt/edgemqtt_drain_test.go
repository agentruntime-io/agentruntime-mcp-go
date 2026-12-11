package edgemqtt

import (
	"context"
	"testing"
	"time"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
)

// TestDrainMQTT is section 7.1 on the MQTT wire: the drain closes MQTT sessions with server_shutdown and a reconnect
// hint (MQTT 5 clients also get DISCONNECT "server shutting down"), and refuses new CONNECTs with "server
// unavailable" while it runs.
func TestDrainMQTT(t *testing.T) {
	for _, v := range []byte{4, 5} {
		e := newEnv(t, "")
		c, _ := ready(t, e, v)
		waitFor(t, "online", func() bool { cs, _, _ := e.be.snapshot(); return len(cs) == 1 })
		reports := make(chan relay.EdgeDrainReport, 1)
		go func() {
			reports <- e.srv.Drain(context.Background(), relay.EdgeDrainOptions{Window: 300 * time.Millisecond, ReconnectSpread: 2 * time.Second, FlushTimeout: time.Second})
		}()
		waitFor(t, "draining", e.srv.Draining)
		late := newClient(t, dialWS(t, e), v)
		want := byte(0x03)
		if v == 5 {
			want = 0x88
		}
		if ack := late.connect("ep_2", key2, true, 60); ack.ReasonCode != want {
			t.Fatalf("v%d connect while draining: connack %#x, want %#x", v, ack.ReasonCode, want)
		}
		f := c.frameOf("close")
		if after, _ := f["reconnect_after_ms"].(float64); f["reason"] != relay.EdgeCloseServerShutdown || after < 1000 || after > 2000 {
			t.Fatalf("v%d close frame %v", v, f)
		}
		d := c.expectEnd()
		if v == 5 && (d == nil || d.ReasonCode != 0x8B) {
			t.Fatalf("v5 disconnect %+v, want 0x8B", d)
		}
		if rep := <-reports; rep.Connections != 1 || rep.Flushed != 1 {
			t.Fatalf("v%d report %+v", v, rep)
		}
		cs, _, _ := e.be.snapshot()
		if last := cs[len(cs)-1]; last.Status != relay.EdgeOffline || last.Reason != relay.EdgeCloseServerShutdown || last.Transport != relay.EdgeTransportMQTT {
			t.Fatalf("v%d offline %+v", v, last)
		}
	}
}
