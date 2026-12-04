package middleware

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/lukmi/messaging-service/internal/config"
)

func testConfig() *config.Config {
	return &config.Config{
		Env:           "development",
		JWTSecret:     "test-jwt-secret-32bytes-minimum-key!!",
		JWTIssuer:     "lukmi-auth",
		JWTAudience:   "lukmi-messaging",
		GatewayIssuer: "lukmi-gateway",
		GatewaySecret: "test-gateway-secret-key-16bytes!",
	}
}

func TestAuthMiddlewareGatewayAssertionSuccess(t *testing.T) {
	cfg := testConfig()
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": "valid-user-123",
		"iss": cfg.GatewayIssuer,
		"aud": cfg.JWTAudience,
		"exp": time.Now().Add(time.Minute).Unix(),
	})
	assertion, _ := token.SignedString([]byte(cfg.GatewaySecret))
	authHandler := Auth(cfg, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uid := GetUserID(r.Context())
		if uid != "valid-user-123" {
			t.Fatalf("expected valid-user-123, got %s", uid)
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/api/v1/conversations", nil)
	req.Header.Set("X-Gateway-Assertion", assertion)
	rec := httptest.NewRecorder()

	authHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

}

func TestAuthMiddlewareRS256GatewayAssertion(t *testing.T) {
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	publicDER, err := x509.MarshalPKIXPublicKey(&privateKey.PublicKey)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	cfg := testConfig()
	cfg.GatewayPublicKey = string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicDER}))
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"sub": "rsa-user", "iss": cfg.GatewayIssuer, "aud": cfg.JWTAudience,
		"exp": time.Now().Add(time.Minute).Unix(),
	})
	assertion, err := token.SignedString(privateKey)
	if err != nil {
		t.Fatalf("sign assertion: %v", err)
	}
	handler := Auth(cfg, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := GetUserID(r.Context()); got != "rsa-user" {
			t.Fatalf("user id = %q, want rsa-user", got)
		}
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/conversations", nil)
	req.Header.Set("X-Gateway-Assertion", assertion)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestAuthMiddlewareUnsignedIdentityHeadersRejected(t *testing.T) {
	cfg := testConfig()
	authHandler := Auth(cfg, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/conversations", nil)
	req.Header.Set("X-User-ID", "attacker")
	req.Header.Set("X-Gateway-Secret", cfg.GatewaySecret)
	rec := httptest.NewRecorder()
	authHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 for unsigned identity headers", rec.Code)
	}
}

func TestAuthMiddlewareForgedHeaderRejected(t *testing.T) {
	cfg := testConfig()
	authHandler := Auth(cfg, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/api/v1/conversations", nil)
	req.Header.Set("X-User-ID", "attacker")
	req.Header.Set("X-Gateway-Secret", "wrong-secret")
	rec := httptest.NewRecorder()

	authHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 Unauthorized for forged header", rec.Code)
	}
}

func TestMiddlewareOrderPropagatesRequestAndUserIDsToLogs(t *testing.T) {
	cfg := testConfig()
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": "logged-user", "iss": cfg.JWTIssuer, "aud": cfg.JWTAudience,
		"exp": time.Now().Add(time.Minute).Unix(),
	})
	signed, err := token.SignedString([]byte(cfg.JWTSecret))
	if err != nil {
		t.Fatal(err)
	}

	var logOutput bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logOutput, nil))
	handler := RequestID(Logging(logger)(Auth(cfg, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := GetUserID(r.Context()); got != "logged-user" {
			t.Errorf("handler user ID = %q, want logged-user", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))))

	req := httptest.NewRequest(http.MethodGet, "/api/v1/conversations", nil)
	req.Header.Set("X-Request-ID", "request-audit-123")
	req.Header.Set("Authorization", "Bearer "+signed)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
	if got := rec.Header().Get("X-Request-ID"); got != "request-audit-123" {
		t.Fatalf("response request ID = %q, want consistent request ID", got)
	}

	var record map[string]any
	if err := json.Unmarshal(logOutput.Bytes(), &record); err != nil {
		t.Fatalf("decode request log: %v", err)
	}
	if record["request_id"] != "request-audit-123" || record["user_id"] != "logged-user" {
		t.Fatalf("request log missing propagated identity context: %#v", record)
	}
}

func TestAuthMiddlewareJWTValid(t *testing.T) {
	cfg := testConfig()
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": "jwt-user-456",
		"iss": cfg.JWTIssuer,
		"aud": cfg.JWTAudience,
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	tokenStr, _ := token.SignedString([]byte(cfg.JWTSecret))

	authHandler := Auth(cfg, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uid := GetUserID(r.Context())
		if uid != "jwt-user-456" {
			t.Fatalf("expected jwt-user-456, got %s", uid)
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/api/v1/conversations", nil)
	req.Header.Set("Authorization", "Bearer "+tokenStr)
	rec := httptest.NewRecorder()

	authHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestAuthMiddlewareExpiredJWT(t *testing.T) {
	cfg := testConfig()
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": "jwt-user-456",
		"iss": cfg.JWTIssuer,
		"aud": cfg.JWTAudience,
		"exp": time.Now().Add(-time.Hour).Unix(), // Expired
	})
	tokenStr, _ := token.SignedString([]byte(cfg.JWTSecret))

	authHandler := Auth(cfg, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/api/v1/conversations", nil)
	req.Header.Set("Authorization", "Bearer "+tokenStr)
	rec := httptest.NewRecorder()

	authHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 for expired token", rec.Code)
	}
}

func TestAuthMiddlewareNoneAlgorithmRejected(t *testing.T) {
	cfg := testConfig()
	authHandler := Auth(cfg, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	token := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{
		"sub": "attacker",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	tokenStr, _ := token.SignedString(jwt.UnsafeAllowNoneSignatureType)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/conversations", nil)
	req.Header.Set("Authorization", "Bearer "+tokenStr)
	rec := httptest.NewRecorder()

	authHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 for 'none' alg", rec.Code)
	}
}

func TestAuthMiddlewareMissingCredentials(t *testing.T) {
	cfg := testConfig()
	authHandler := Auth(cfg, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/api/v1/conversations", nil)
	rec := httptest.NewRecorder()

	authHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 for missing credentials", rec.Code)
	}
}

func TestAuthMiddlewareRejectsQueryTokenOnHTTP(t *testing.T) {
	cfg := testConfig()
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": "query-user", "iss": cfg.JWTIssuer, "aud": cfg.JWTAudience,
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	signed, _ := token.SignedString([]byte(cfg.JWTSecret))
	handler := Auth(cfg, nil)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/conversations?token="+signed, nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 for query token on HTTP endpoint", rec.Code)
	}
}
