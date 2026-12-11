package relay

import (
	"net/http"
	"testing"

	"github.com/gorilla/websocket"
)

// connectors#266: a device client that sends an Origin header (arduinoWebSockets sends "Origin: file://" by
// default) must connect with a good key, and a bad key must still be a plain 401, whatever the Origin.
func TestEdgeConnectIgnoresOrigin(t *testing.T) {
	b := newFakeEdgeBackend()
	_, ts := newEdgeServer(t, b)

	dial := func(key, origin string) (*websocket.Conn, *http.Response, error) {
		h := http.Header{}
		if key != "" {
			h.Set("Authorization", "Bearer "+key)
		}
		h.Set("Origin", origin)
		ws, resp, err := websocket.DefaultDialer.Dial(edgeURL(ts, ""), h)
		if ws != nil {
			t.Cleanup(func() { _ = ws.Close() })
		}
		return ws, resp, err
	}

	for _, origin := range []string{"file://", "null", "https://attacker.example", "http://192.168.4.1"} {
		ws, resp, err := dial(edgeTestKey, origin)
		if err != nil || resp == nil || resp.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("Origin %q with a valid key: want 101, got resp=%v err=%v", origin, resp, err)
		}
		_ = ws.Close()

		for _, bad := range []string{"are_ep_1_wrong", ""} {
			_, resp, err = dial(bad, origin)
			if err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("Origin %q with key %q: want 401, got resp=%v err=%v", origin, bad, resp, err)
			}
			if got := resp.Header.Get("WWW-Authenticate"); got != `Bearer realm="edge"` {
				t.Fatalf("Origin %q with key %q: WWW-Authenticate %q", origin, bad, got)
			}
		}
	}
}
