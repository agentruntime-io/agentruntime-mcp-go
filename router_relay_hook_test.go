package agentruntimemcp

import (
	"context"
	"testing"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
)

type nopEdgeBackend struct{}

func (nopEdgeBackend) Verify(context.Context, string) (relay.EdgeIdentity, error) {
	return relay.EdgeIdentity{}, relay.ErrEdgeInvalidKey
}
func (nopEdgeBackend) Announce(context.Context, relay.EdgeEndpoint, relay.EdgeAnnouncement) (relay.EdgeWelcome, error) {
	return relay.EdgeWelcome{}, nil
}
func (nopEdgeBackend) Connectivity(context.Context, relay.EdgeEndpoint, relay.EdgeConnectivity) error {
	return nil
}
func (nopEdgeBackend) Event(context.Context, relay.EdgeEndpoint, relay.EdgeEvent) error { return nil }
func (nopEdgeBackend) State(context.Context, relay.EdgeEndpoint, relay.EdgeState) error { return nil }

func TestOnRelayServer_hooksRunOnTheRouterRelayInOrder(t *testing.T) {
	relayHooksMu.Lock()
	saved := relayHooks
	relayHooks = nil
	relayHooksMu.Unlock()
	t.Cleanup(func() {
		relayHooksMu.Lock()
		relayHooks = saved
		relayHooksMu.Unlock()
	})
	t.Setenv("RELAY_AUTH_TOKEN", "tok")

	var order []string
	var seen *relay.Server
	OnRelayServer(nil) // ignored
	OnRelayServer(func(s *relay.Server) {
		order = append(order, "first")
		seen = s
		s.Config.EdgeBackend = nopEdgeBackend{}
	})
	OnRelayServer(func(s *relay.Server) { order = append(order, "second") })

	srv := newRouterRelayServer()
	if seen != srv || len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Fatalf("hooks: order %v, same server %v", order, seen == srv)
	}
	if srv.Config.EdgeBackend == nil || srv.Config.AuthToken != "tok" {
		t.Fatalf("hook changes and env config must both hold: %+v", srv.Config)
	}
}
