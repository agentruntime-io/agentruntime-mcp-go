package agentruntimemcp

import "testing"

func TestOAuthScopesIncludeEdgeAndHaveNoDuplicates(t *testing.T) {
	seen := map[string]bool{}
	for _, s := range OAuthScopesSupported {
		if seen[s] {
			t.Fatalf("scope %q listed twice", s)
		}
		seen[s] = true
	}
	for _, s := range []string{"edge:read", "edge:command", "edge:write"} {
		if !seen[s] {
			t.Errorf("scope %q is not advertised", s)
		}
	}
}

// authdMCPResourceScopes is the scope list of the MCP resource (https://mcp.agentruntime.io) in authd's ar-users seed
// (auth cmd/authd/ar-users.example.json, claude/switch-d23b, D41.1), copied here in the seed's order. The advertised list
// is these plus the three OpenID scopes, which belong to the sign-in and are on no resource. When the seed changes, this
// list and OAuthScopesSupported change together.
var authdMCPResourceScopes = []string{
	"mcp:execute", "workflow:read", "workflow:run", "workflow:edit", "mcp:read", "mcp:write", "webhook:manage",
	"vault:read", "vault:write", "pat:read", "llm:read", "llm:write", "analytics:read", "billing:read",
	"agent:read", "agent:write", "memory:read", "memory:write", "chat:read", "chat:write", "work:read", "work:write",
	"edge:read", "edge:command", "edge:write",
}

func TestOAuthScopesSupportedEqualAuthdsMCPResourceScopes(t *testing.T) {
	openid := map[string]bool{"openid": true, "profile": true, "email": true}
	got := map[string]bool{}
	for _, s := range OAuthScopesSupported {
		if !openid[s] {
			got[s] = true
		}
	}
	want := map[string]bool{}
	for _, s := range authdMCPResourceScopes {
		want[s] = true
		if !got[s] {
			t.Errorf("authd's MCP resource has %q but OAuthScopesSupported does not", s)
		}
	}
	for s := range got {
		if !want[s] {
			t.Errorf("OAuthScopesSupported has %q but authd's MCP resource does not", s)
		}
	}
	for s := range openid {
		found := false
		for _, o := range OAuthScopesSupported {
			found = found || o == s
		}
		if !found {
			t.Errorf("%q is not advertised", s)
		}
	}
}
