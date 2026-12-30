package auth

import (
	"context"
	"net/http"
	"strings"

	"github.com/simiooo/kimimi-gateway/internal/tenancy"
)

type principalContextKey struct{}

// WithPrincipal stores an authenticated tenancy.Principal in ctx.
func WithPrincipal(ctx context.Context, p tenancy.Principal) context.Context {
	return context.WithValue(ctx, principalContextKey{}, p)
}

// UserFromContext extracts the authenticated principal injected by the auth
// middleware.
func UserFromContext(ctx context.Context) (tenancy.Principal, bool) {
	p, ok := ctx.Value(principalContextKey{}).(tenancy.Principal)
	return p, ok
}

// RequireAuth returns a middleware that validates `Authorization: Bearer
// <jwt>` against an HS256 access token and injects tenancy.Principal into the
// request context. Missing/invalid tokens get HTTP 401 + code 40101.
func RequireAuth(tokens *TokenService) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token := bearerToken(r.Header.Get("Authorization"))
			if token == "" || tokens == nil {
				writeUnauthorized(w, r)
				return
			}
			claims, err := tokens.ParseAccessToken(token)
			if err != nil || claims.UserID == "" {
				writeUnauthorized(w, r)
				return
			}
			principal := tenancy.Principal{UserID: claims.UserID, SystemRole: claims.SystemRole}
			next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), principal)))
		})
	}
}

// AuthMiddleware is the Service-bound version of RequireAuth.
func (s *Service) AuthMiddleware(next http.Handler) http.Handler {
	return RequireAuth(s.tokens)(next)
}

// LiveUserAuthMiddleware must be mounted after AuthMiddleware. It reloads the
// authenticated user from storage on every request so role changes and
// account disabling take effect immediately, before the JWT expires. Missing
// or disabled accounts get HTTP 401 + code 40101.
func (s *Service) LiveUserAuthMiddleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			principal, ok := UserFromContext(r.Context())
			if !ok || principal.UserID == "" {
				writeUnauthorized(w, r)
				return
			}
			user, err := s.repo.GetUserByID(r.Context(), principal.UserID)
			if err != nil || user == nil || user.Disabled {
				writeUnauthorized(w, r)
				return
			}
			live := tenancy.Principal{UserID: user.UserID, SystemRole: user.SystemRole}
			next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), live)))
		})
	}
}

func bearerToken(header string) string {
	header = strings.TrimSpace(header)
	if header == "" {
		return ""
	}
	parts := strings.SplitN(header, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return ""
	}
	return strings.TrimSpace(parts[1])
}

func writeUnauthorized(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="kimi-gateway"`)
	writeEnvelope(w, r, http.StatusUnauthorized, CodeInvalidCredentials, "unauthorized", nil, nil)
}
