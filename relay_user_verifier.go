package agentruntimemcp

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/agentruntime-io/agentruntime-mcp-go/relay"
)

// relayUserVerifier lets an IDE connect its harness worker to the relay with the platform access token it already
// holds, so the relay's shared secret never has to ship in a client. It checks the token with the same JWKS
// verifier as MCP OAuth (signature, issuer, audience, expiry) and reads the user and tenants from the platform
// claims: user_id, tenant_ids and default_tenant. authd writes them under a namespace ("agentruntime.io/user_id");
// the bare names (as Keycloak's mappers wrote them) are still read when the namespaced one is absent.
type relayUserVerifier struct {
	jwt *jwtVerifier
	// namespace is the claims prefix; empty means bare names only.
	namespace string
}

// newRelayUserVerifier returns nil, not a typed-nil interface, when there is no verifier to wrap.
func newRelayUserVerifier(v *jwtVerifier) relay.UserTokenVerifier {
	if v == nil {
		return nil
	}
	return relayUserVerifier{jwt: v, namespace: ClaimsNamespaceFromEnv()}
}

func (a relayUserVerifier) VerifyUserToken(ctx context.Context, token string) (relay.UserIdentity, error) {
	claims, err := a.jwt.Verify(ctx, token)
	if err != nil {
		return relay.UserIdentity{}, err
	}
	userID := firstClaimString(claims, a.names("user_id", "userId")...)
	if userID == "" {
		return relay.UserIdentity{}, fmt.Errorf("token has no user_id claim")
	}
	tenants := claimStringList(claims, a.names("tenant_ids")...)
	if one := firstClaimString(claims, a.names("tenant_id", "tenantId", "tid", "default_tenant")...); one != "" && !slices.Contains(tenants, one) {
		tenants = append(tenants, one)
	}
	if len(tenants) == 0 {
		return relay.UserIdentity{}, fmt.Errorf("token has no tenant claim")
	}
	return relay.UserIdentity{UserID: userID, TenantIDs: tenants}, nil
}

// names lists the claim names to try for each key: the namespaced form first, then the bare name.
func (a relayUserVerifier) names(keys ...string) []string {
	if a.namespace == "" {
		return keys
	}
	out := make([]string, 0, 2*len(keys))
	for _, k := range keys {
		out = append(out, a.namespace+"/"+k)
	}
	return append(out, keys...)
}

func firstClaimString(claims map[string]any, keys ...string) string {
	for _, key := range keys {
		if s := claimString(claims, key); s != "" {
			return s
		}
	}
	return ""
}

// claimStringList reads the first of the named claims that is a JSON array of strings (how tenant_ids is
// written). Anything else yields nothing.
func claimStringList(claims map[string]any, keys ...string) []string {
	var arr []any
	for _, key := range keys {
		if a, ok := claims[key].([]any); ok {
			arr = a
			break
		}
	}
	out := make([]string, 0, len(arr))
	for _, v := range arr {
		if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
			out = append(out, strings.TrimSpace(s))
		}
	}
	return out
}
