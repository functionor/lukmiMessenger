package config

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"os"
	"testing"
)

func testPublicKey(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
}

func setProductionBase(t *testing.T) {
	t.Helper()
	os.Clearenv()
	_ = os.Setenv("ENV", "production")
	_ = os.Setenv("APP_DATABASE_URL", "postgres://db.prod.internal:5432/lukmi_prod?sslmode=verify-full")
	_ = os.Setenv("JWT_SECRET", "super-secret-production-jwt-key-32bytes-minimum!!")
	_ = os.Setenv("GATEWAY_PUBLIC_KEY", testPublicKey(t))
	_ = os.Setenv("REDIS_URL", "rediss://redis.prod.internal:6379")
	_ = os.Setenv("REDPANDA_BROKERS", "kafka.prod.internal:9092")
	_ = os.Setenv("KAFKA_TLS_ENABLED", "true")
	_ = os.Setenv("ALLOWED_ORIGINS", "https://app.lukmi.com")
	_ = os.Setenv("METRICS_BEARER_TOKEN", "production-metrics-token-with-at-least-32-bytes")
}

func TestConfigLoadDevelopmentDefaults(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("ENV", "development")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected valid load in development, got error: %v", err)
	}
	if cfg.Port != "8080" || cfg.JWTSecret == "" || cfg.GatewaySecret == "" {
		t.Fatalf("unexpected dev config: %+v", cfg)
	}
}

func TestConfigLoadProductionValid(t *testing.T) {
	setProductionBase(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("expected valid production config, got error: %v", err)
	}
	if !cfg.IsProduction() {
		t.Fatal("expected IsProduction() to be true")
	}
}

func TestConfigLoadProductionRequiresDatabaseURL(t *testing.T) {
	setProductionBase(t)
	_ = os.Unsetenv("APP_DATABASE_URL")
	if _, err := Load(); err == nil {
		t.Fatal("expected production Load to fail without APP_DATABASE_URL")
	}
}

func TestConfigLoadProductionRejectsWildcardOrigin(t *testing.T) {
	setProductionBase(t)
	_ = os.Setenv("ALLOWED_ORIGINS", "*")
	if _, err := Load(); err == nil {
		t.Fatal("expected production Load to reject wildcard origins")
	}
}

func TestConfigLoadProductionRejectsMalformedOrigin(t *testing.T) {
	setProductionBase(t)
	_ = os.Setenv("ALLOWED_ORIGINS", "https://app.lukmi.com/path")
	if _, err := Load(); err == nil {
		t.Fatal("expected production Load to reject malformed origins")
	}
}

func TestConfigLoadProductionRejectsLoopbackOrigin(t *testing.T) {
	setProductionBase(t)
	_ = os.Setenv("ALLOWED_ORIGINS", "https://localhost")
	if _, err := Load(); err == nil {
		t.Fatal("expected production Load to reject loopback origins")
	}
}

func TestConfigLoadProductionRejectsGatewaySecret(t *testing.T) {
	setProductionBase(t)
	_ = os.Setenv("GATEWAY_SECRET", "development-only-secret")
	if _, err := Load(); err == nil {
		t.Fatal("expected production Load to reject GATEWAY_SECRET")
	}
}

func TestConfigLoadProductionRequiresMetricsToken(t *testing.T) {
	setProductionBase(t)
	_ = os.Unsetenv("METRICS_BEARER_TOKEN")
	if _, err := Load(); err == nil {
		t.Fatal("expected production Load to require METRICS_BEARER_TOKEN")
	}

	setProductionBase(t)
	_ = os.Setenv("METRICS_BEARER_TOKEN", "short")
	if _, err := Load(); err == nil {
		t.Fatal("expected production Load to reject a short metrics token")
	}
}

func TestConfigLoadProductionRejectsInsecureTransport(t *testing.T) {
	setProductionBase(t)
	_ = os.Setenv("REDIS_URL", "redis://redis.prod.internal:6379")
	if _, err := Load(); err == nil {
		t.Fatal("expected production config to reject insecure Redis transport")
	}

	setProductionBase(t)
	_ = os.Setenv("KAFKA_TLS_ENABLED", "false")
	if _, err := Load(); err == nil {
		t.Fatal("expected production config to reject insecure Kafka transport")
	}

	setProductionBase(t)
	_ = os.Setenv("APP_DATABASE_URL", "postgres://db.prod.internal:5432/lukmi_prod?sslmode=require")
	if _, err := Load(); err == nil {
		t.Fatal("expected production config to require sslmode=verify-full")
	}

	setProductionBase(t)
	_ = os.Setenv("APP_DATABASE_URL", "postgres://db.prod.internal:5432/lukmi_prod?sslmode=verify-full&sslmode=disable")
	if _, err := Load(); err == nil {
		t.Fatal("expected production config to reject duplicate sslmode parameters")
	}
}

func TestConfigLoadRejectsIncompleteKafkaSASL(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("ENV", "development")
	_ = os.Setenv("KAFKA_SASL_USERNAME", "service-user")
	if _, err := Load(); err == nil {
		t.Fatal("expected incomplete Kafka SASL configuration to fail")
	}

	os.Clearenv()
	_ = os.Setenv("ENV", "development")
	_ = os.Setenv("KAFKA_SASL_MECHANISM", "plain")
	_ = os.Setenv("KAFKA_SASL_USERNAME", "service-user")
	_ = os.Setenv("KAFKA_SASL_PASSWORD", "service-password")
	if _, err := Load(); err == nil {
		t.Fatal("expected Kafka SASL configuration without TLS to fail")
	}
}

func TestConfigLoadRejectsInvalidGatewayPublicKeyAtLoad(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("ENV", "development")
	_ = os.Setenv("GATEWAY_PUBLIC_KEY", "not a PEM key")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid gateway key to fail configuration loading")
	}
}

func TestValidateEndpoint(t *testing.T) {
	for _, endpoint := range []string{
		"127.0.0.1:9092",
		"[::1]:9092",
		"kafka..internal:9092",
		"kafka.internal:70000",
		"https://kafka.internal:9092",
	} {
		if err := validateEndpoint(endpoint); err == nil {
			t.Errorf("validateEndpoint(%q) unexpectedly succeeded", endpoint)
		}
	}
	for _, endpoint := range []string{"kafka.prod.internal:9092", "[fd00::10]:9092"} {
		if err := validateEndpoint(endpoint); err != nil {
			t.Errorf("validateEndpoint(%q) failed: %v", endpoint, err)
		}
	}
}

func TestConfigLoadInvalidPoolSizes(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("ENV", "development")
	_ = os.Setenv("DB_MAX_OPEN_CONNS", "10")
	_ = os.Setenv("DB_MAX_IDLE_CONNS", "20")
	if _, err := Load(); err == nil {
		t.Fatal("expected error when DB_MAX_IDLE_CONNS > DB_MAX_OPEN_CONNS")
	}
}

func TestConfigLoadInvalidPort(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("ENV", "development")
	_ = os.Setenv("PORT", "999999")
	if _, err := Load(); err == nil {
		t.Fatal("expected error when PORT is invalid")
	}
}

func TestConfigLoadRejectsInvalidBoolean(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("ENV", "development")
	_ = os.Setenv("ALLOW_DEGRADED_REDIS", "sometimes")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid boolean to fail configuration loading")
	}
}

func TestConfigRedact(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("ENV", "development")
	_ = os.Setenv("DATABASE_URL", "postgres://user:password@localhost:5432/lukmi")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}
	redacted := cfg.Redact()
	dbURLStr := redacted["database_url"].(string)
	if dbURLStr == "" || dbURLStr == cfg.DatabaseURL {
		t.Fatalf("expected database_url password to be redacted, got: %s", dbURLStr)
	}
}
