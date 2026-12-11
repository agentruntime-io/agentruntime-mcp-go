package relay

// Runs the edge-arduino library's host build (test/host/host_client.cpp: the protocol core over a desktop socket)
// against this relay. Skipped unless EDGE_HOST_CLIENT names the built host_client binary, for example
//
//	EDGE_HOST_CLIENT=C:/agentruntime/edge-arduino/build/host_client.exe go test ./relay -run EdgeHostClient -v

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestEdgeHostClientConformance(t *testing.T) {
	bin := os.Getenv("EDGE_HOST_CLIENT")
	if bin == "" {
		t.Skip("EDGE_HOST_CLIENT not set")
	}
	const key = "are_ep_conformance_localtest"
	b := newFakeEdgeBackend()
	b.keys = map[string]EdgeIdentity{key: {EndpointID: "ep_conformance", TenantID: "t1", Status: "active"}}
	srv, ts := newEdgeServer(t, b)
	srv.edgePing = 2 * time.Second
	_, port, _ := net.SplitHostPort(strings.TrimPrefix(ts.URL, "http://"))

	var out lockedBuffer
	cmd := exec.Command(bin, "--host", "127.0.0.1", "--port", port, "--key", key, "--seconds", "60")
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		t.Logf("client log:\n%s", out.String())
	})

	wait := func(what string, d time.Duration, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(d)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	wait("online", 15*time.Second, func() bool { c, _, _, _ := b.snapshot(); return len(c) > 0 })
	c, _, _, _ := b.snapshot()
	if c[0].Status != EdgeOnline || c[0].FirmwareVersion != "host-demo-1.0" {
		t.Fatalf("connectivity %+v", c[0])
	}

	first := srv.SendEdgeCommand(context.Background(), "ep_conformance", EdgeCommand{Epoch: srv.EdgeEpoch("ep_conformance"), ID: "cmd_host_1", Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"on":true}`)})
	if first.Status != EdgeCommandDone || string(first.Result) != `{"relay":true}` {
		t.Fatalf("set_relay: %+v", first)
	}
	again := srv.SendEdgeCommand(context.Background(), "ep_conformance", EdgeCommand{Epoch: srv.EdgeEpoch("ep_conformance"), ID: "cmd_host_1", Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"on":true}`)})
	if again.Status != first.Status || string(again.Result) != string(first.Result) {
		t.Fatalf("repeated id answered differently: %+v vs %+v", again, first)
	}
	off := srv.SendEdgeCommand(context.Background(), "ep_conformance", EdgeCommand{Epoch: srv.EdgeEpoch("ep_conformance"), Resource: "relay1", Command: "set_relay", Args: json.RawMessage(`{"on":false}`)})
	if off.Status != EdgeCommandDone || string(off.Result) != `{"relay":false}` {
		t.Fatalf("set_relay off: %+v", off)
	}

	// After welcome the client reports state, presses the button and sends a burst of 100 events, of which its
	// own limiter lets about 50 through. Wait until no new event arrives for a second.
	wait("events and state", 10*time.Second, func() bool {
		_, ev, st, _ := b.snapshot()
		return len(ev) >= 40 && len(st) >= 1
	})
	for last := -1; ; {
		_, ev, _, _ := b.snapshot()
		if len(ev) == last {
			break
		}
		last = len(ev)
		time.Sleep(time.Second)
	}
	_, ev, st, _ := b.snapshot()
	keys := map[string]bool{}
	for _, e := range ev {
		if keys[e.EventKey] {
			t.Fatalf("duplicate event key %s", e.EventKey)
		}
		keys[e.EventKey] = true
	}
	t.Logf("relay accepted %d events and %d state reports; event key example %s", len(ev), len(st), ev[0].EventKey)

	// Pings over a few periods are answered (the socket would be evicted otherwise: stale after 90 s is too long
	// to wait here, so check the client stayed connected through several pings).
	time.Sleep(5 * time.Second)
	if !srv.EdgeConnected("ep_conformance") {
		t.Fatal("client dropped during pings")
	}

	// Revoke: the key stops working and the client must stop reconnecting.
	b.mu.Lock()
	b.keys = map[string]EdgeIdentity{}
	b.mu.Unlock()
	if !srv.CloseEdgeEndpoint("ep_conformance", EdgeCloseRevoked) {
		t.Fatal("close found no connection")
	}
	select {
	case <-exited:
	case <-time.After(15 * time.Second):
		t.Fatal("client did not stop after close revoked")
	}
	// The client's stdout is block-buffered, so its log is complete only now.
	log := out.String()
	if !strings.Contains(log, "revoked") {
		t.Fatalf("client log does not mention revoked")
	}
	if n := strings.Count(log, "set_relay on="); n != 2 {
		t.Fatalf("the handler ran %d times for two distinct commands and one repeated id; want 2", n)
	}
	m := regexp.MustCompile(`burst: (\d+) of 100 events sent`).FindStringSubmatch(log)
	if m == nil {
		t.Fatal("no burst line in the client log")
	}
	sent, _ := strconv.Atoi(m[1])
	if len(ev) != sent+1 {
		t.Fatalf("client sent %d events (1 press + %d burst), relay accepted %d", sent+1, sent, len(ev))
	}
	if strings.Contains(log, "server error") {
		t.Fatalf("the relay refused a frame from the conforming client (an error frame is in the client log)")
	}
	_, _, _, verifies := b.snapshot()
	if verifies != 1 {
		t.Fatalf("client reconnected after revoked: %d verify calls", verifies)
	}
}
