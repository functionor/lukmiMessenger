package middleware

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/lukmi/messaging-service/internal/config"
	"github.com/lukmi/messaging-service/internal/response"
)

type contextKey string

const (
	UserIDKey    contextKey = "user_id"
	RequestIDKey contextKey = "request_id"
)

var validUserIDRegex = regexp.MustCompile(`^[a-zA-Z0-9_\-\.\@]{1,64}$`)

func Auth(cfg *config.Config, _ *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
				next.ServeHTTP(w, r)
				return
			}

			// Identity headers from the public client are never trusted. The
			// gateway must provide a signed, short-lived assertion instead.
			if r.Header.Get("X-User-ID") != "" || r.Header.Get("X-Gateway-Secret") != "" {
				response.Error(w, http.StatusUnauthorized, "unauthorized: unsigned identity headers are not accepted")
				return
			}

			userID := parseIdentityAssertion(r.Header.Get("X-Gateway-Assertion"), cfg)
			if userID == "" {
				authHeader := r.Header.Get("Authorization")
				tokenStr := ""
				if strings.HasPrefix(authHeader, "Bearer ") {
					tokenStr = strings.TrimPrefix(authHeader, "Bearer ")
				} else if queryToken := r.URL.Query().Get("token"); queryToken != "" {
					tokenStr = queryToken
				}
				userID = parseUserToken(tokenStr, cfg)
			}
			if userID == "" {
				response.Error(w, http.StatusUnauthorized, "unauthorized: valid authentication credentials required")
				return
			}

			ctx := context.WithValue(r.Context(), UserIDKey, userID)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func parseIdentityAssertion(tokenStr string, cfg *config.Config) string {
	if tokenStr == "" || cfg.GatewaySecret == "" {
		return ""
	}
	parsed, err := parseSignedToken(tokenStr, cfg.GatewaySecret)
	if err != nil || !parsed.Valid {
		return ""
	}
	claims, ok := parsed.Claims.(jwt.MapClaims)
	if !ok {
		return ""
	}
	issuer, issuerOK := claims["iss"].(string)
	audience, audienceOK := claims["aud"].(string)
	sub, _ := claims["sub"].(string)
	if !issuerOK || issuer != cfg.GatewayIssuer || !audienceOK || audience != cfg.JWTAudience {
		return ""
	}
	if !validUserIDRegex.MatchString(sub) {
		return ""
	}
	return sub
}

func parseUserToken(tokenStr string, cfg *config.Config) string {
	if tokenStr == "" {
		return ""
	}
	parsed, err := parseSignedToken(tokenStr, cfg.JWTSecret)
	if err != nil || !parsed.Valid {
		return ""
	}
	claims, ok := parsed.Claims.(jwt.MapClaims)
	if !ok {
		return ""
	}
	issuer, issuerOK := claims["iss"].(string)
	audience, audienceOK := claims["aud"].(string)
	if !issuerOK || issuer != cfg.JWTIssuer || !audienceOK || audience != cfg.JWTAudience {
		return ""
	}
	sub, _ := claims["sub"].(string)
	if sub == "" {
		sub, _ = claims["user_id"].(string)
	}
	if !validUserIDRegex.MatchString(sub) {
		return ""
	}
	return sub
}

func parseSignedToken(tokenStr, secret string) (*jwt.Token, error) {
	return jwt.Parse(tokenStr, func(token *jwt.Token) (interface{}, error) {
		if token.Method.Alg() != jwt.SigningMethodHS256.Alg() {
			return nil, fmt.Errorf("unsupported signing algorithm: %s", token.Method.Alg())
		}
		return []byte(secret), nil
	}, jwt.WithExpirationRequired())
}

func GetUserID(ctx context.Context) string {
	if val, ok := ctx.Value(UserIDKey).(string); ok {
		return val
	}
	return ""
}

func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := r.Header.Get("X-Request-ID")
		if reqID == "" {
			bytes := make([]byte, 8)
			_, _ = rand.Read(bytes)
			reqID = fmt.Sprintf("%d-%s", time.Now().UnixNano(), hex.EncodeToString(bytes))
		}
		w.Header().Set("X-Request-ID", reqID)
		ctx := context.WithValue(r.Context(), RequestIDKey, reqID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func Logging(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			wrapped := &responseWriterWrapper{ResponseWriter: w, statusCode: http.StatusOK}
			next.ServeHTTP(wrapped, r)
			logger.Info("http request",
				"method", r.Method,
				"path", sanitizeURLPath(r.URL),
				"status", wrapped.statusCode,
				"duration_ms", time.Since(start).Milliseconds(),
				"request_id", r.Context().Value(RequestIDKey),
				"user_id", r.Context().Value(UserIDKey),
			)
		})
	}
}

func sanitizeURLPath(u *url.URL) string {
	if u == nil {
		return ""
	}
	query := u.Query()
	if query.Has("token") {
		query.Set("token", "[REDACTED]")
		return u.Path + "?" + query.Encode()
	}
	return u.RequestURI()
}

type responseWriterWrapper struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriterWrapper) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}
