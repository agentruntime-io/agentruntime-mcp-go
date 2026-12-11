package relay

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

// fakeRegistry says another task holds every endpoint and answers Forward with err.
type fakeRegistry struct {
	localEdgeRegistry
	err error
}

func (fakeRegistry) TaskID() string { return "me" }
func (fakeRegistry) Owner(context.Context, string) (EdgeOwner, error) {
	return EdgeOwner{TaskID: "other", ConnID: "c1", Epoch: 1}, nil
}
func (fakeRegistry) MCPEndpoint(context.Context, string) (string, error) { return "ep_1", nil }
func (f fakeRegistry) Forward(context.Context, string, EdgeForwardRequest) (EdgeForwardReply, error) {
	return EdgeForwardReply{}, f.err
}

// A request that never reached the holder answers not_connected (nothing sent); one that reached it and got no
// reply answers unknown (it may have run), as a local command does.
func TestEdgeRemoteOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		status  string
		mcpCode int
	}{
		{"task gone", ErrEdgeTaskGone, EdgeCommandNotConnected, http.StatusServiceUnavailable},
		{"not delivered", fmt.Errorf("%w: publish: dial tcp: i/o timeout", ErrEdgeNotDelivered), EdgeCommandNotConnected, http.StatusServiceUnavailable},
		{"no reply", context.DeadlineExceeded, EdgeCommandUnknown, http.StatusGatewayTimeout},
		{"reply lost", errors.New("edgeredis: registry closed"), EdgeCommandUnknown, http.StatusGatewayTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, ts := newEdgeServer(t, newFakeEdgeBackend())
			if err := srv.SetEdgeRegistry(fakeRegistry{err: tc.err}); err != nil {
				t.Fatal(err)
			}
			if r := srv.SendEdgeCommand(context.Background(), "ep_1", EdgeCommand{Epoch: srv.EdgeEpoch("ep_1"), Resource: "relay1", Command: "set_relay"}); r.Status != tc.status {
				t.Fatalf("command: want %s, got %+v", tc.status, r)
			}
			req, _ := http.NewRequest(http.MethodPost, ts.URL+MCPInstancePrefix+"res_local", strings.NewReader(`{}`))
			req.Header.Set(RelayTokenHeader, edgeTestRelayTok)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.mcpCode {
				t.Fatalf("mcp: want %d, got %d", tc.mcpCode, resp.StatusCode)
			}
			if srv.EdgeConnected("ep_1") || srv.CloseEdgeEndpoint("ep_1", EdgeCloseRevoked) || srv.PushEdgeWelcome("ep_1", EdgeWelcome{}) {
				t.Fatal("no reply must not read as connected, closed or pushed")
			}
		})
	}
}
