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
