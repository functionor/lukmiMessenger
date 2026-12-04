package config

import (
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Env                      string
	Port                     string
	DatabaseURL              string
	RedisURL                 string
	KafkaTLSEnabled          bool
	KafkaSASLUsername        string
	KafkaSASLPassword        string
	KafkaSASLMechanism       string
	KafkaTLSCACert           string
	RedisTLSCACert           string
	RedpandaBrokers          []string
	KafkaTopic               string
	KafkaGroupID             string
	JWTSecret                string
	JWTIssuer                string
	JWTAudience              string
	GatewayIssuer            string
	GatewaySecret            string
	GatewayPublicKey         string
	MetricsBearerToken       string
	AllowedOrigins           []string
	AllowDegradedRedis       bool
	RateLimitIPPerMinute     int
	RateLimitUserPerMinute   int
	ReadTimeout              time.Duration
	WriteTimeout             time.Duration
	IdleTimeout              time.Duration
	ShutdownTimeout          time.Duration
	DBMaxOpenConns           int
	DBMaxIdleConns           int
	DBConnMaxLifetime        time.Duration
	OutboxPollInterval       time.Duration
	OutboxLeaseDuration      time.Duration
	OutboxBatchSize          int
	OutboxMaxAttempts        int
	OutboxRetryBase          time.Duration
	ConsumerRetryMaxAttempts int
	ConsumerRetryBase        time.Duration
}

func (c *Config) IsProduction() bool {
	env := strings.ToLower(strings.TrimSpace(c.Env))
	return env == "production" || env == "prod"
}

func (c *Config) IsTest() bool {
	env := strings.ToLower(strings.TrimSpace(c.Env))
	return env == "test" || env == "testing"
}

func (c *Config) IsDevelopment() bool {
	return !c.IsProduction() && !c.IsTest()
}

func Load() (*Config, error) {
	env := getEnv("ENV", "development")
	portStr := getEnv("PORT", "8080")

	appDBURL := os.Getenv("APP_DATABASE_URL")
	dbURL := appDBURL
	if dbURL == "" && (env == "development" || env == "test" || env == "testing") {
		dbURL = getEnv("DATABASE_URL", "postgres://lukmi_app:lukmi_app@localhost:5432/lukmi?sslmode=disable")
	}

	redisURL := getEnv("REDIS_URL", "redis://localhost:6379")
	brokersStr := getEnv("REDPANDA_BROKERS", getEnv("KAFKA_BROKERS", "localhost:9092"))
	kafkaTopic := getEnv("KAFKA_TOPIC", "messaging.events")
	kafkaGroupID := getEnv("KAFKA_GROUP_ID", "messaging-service-group")
	jwtSecret := os.Getenv("JWT_SECRET")
	jwtIssuer := getEnv("JWT_ISSUER", "lukmi-auth")
	jwtAudience := getEnv("JWT_AUDIENCE", "lukmi-messaging")
	gatewayIssuer := getEnv("GATEWAY_ISSUER", "lukmi-gateway")
	gatewaySecret := os.Getenv("GATEWAY_SECRET")
	gatewayPublicKey := os.Getenv("GATEWAY_PUBLIC_KEY")
	kafkaTLSEnabled, err := getBoolEnv("KAFKA_TLS_ENABLED", false)
	if err != nil {
		return nil, fmt.Errorf("invalid KAFKA_TLS_ENABLED: must be true or false")
	}
	originsStr := os.Getenv("ALLOWED_ORIGINS")
	if gatewayPublicKey != "" {
		if err := validateGatewayPublicKey(gatewayPublicKey); err != nil {
			return nil, fmt.Errorf("invalid GATEWAY_PUBLIC_KEY: %w", err)
		}
	}
	allowDegradedRedis, err := getBoolEnv("ALLOW_DEGRADED_REDIS", false)
	if err != nil {
		return nil, fmt.Errorf("invalid ALLOW_DEGRADED_REDIS: must be true or false")
	}

	brokers := parseCommaList(brokersStr)
	origins := parseCommaList(originsStr)

	readTimeoutSec, err := getIntEnv("READ_TIMEOUT_SECONDS", 15)
	if err != nil || readTimeoutSec <= 0 {
		return nil, fmt.Errorf("invalid READ_TIMEOUT_SECONDS: must be positive integer")
	}

	writeTimeoutSec, err := getIntEnv("WRITE_TIMEOUT_SECONDS", 15)
	if err != nil || writeTimeoutSec <= 0 {
		return nil, fmt.Errorf("invalid WRITE_TIMEOUT_SECONDS: must be positive integer")
	}

	idleTimeoutSec, err := getIntEnv("IDLE_TIMEOUT_SECONDS", 60)
	if err != nil || idleTimeoutSec <= 0 {
		return nil, fmt.Errorf("invalid IDLE_TIMEOUT_SECONDS: must be positive integer")
	}

	shutdownTimeoutSec, err := getIntEnv("SHUTDOWN_TIMEOUT_SECONDS", 10)
	if err != nil || shutdownTimeoutSec <= 0 {
		return nil, fmt.Errorf("invalid SHUTDOWN_TIMEOUT_SECONDS: must be positive integer")
	}

	dbMaxOpenConns, err := getIntEnv("DB_MAX_OPEN_CONNS", 25)
	if err != nil || dbMaxOpenConns <= 0 {
		return nil, fmt.Errorf("invalid DB_MAX_OPEN_CONNS: must be positive integer")
	}

	dbMaxIdleConns, err := getIntEnv("DB_MAX_IDLE_CONNS", 10)
	if err != nil || dbMaxIdleConns <= 0 {
		return nil, fmt.Errorf("invalid DB_MAX_IDLE_CONNS: must be positive integer")
	}

	if dbMaxIdleConns > dbMaxOpenConns {
		return nil, fmt.Errorf("invalid DB pool config: DB_MAX_IDLE_CONNS (%d) cannot exceed DB_MAX_OPEN_CONNS (%d)", dbMaxIdleConns, dbMaxOpenConns)
	}

	dbConnLifetimeMin, err := getIntEnv("DB_CONN_MAX_LIFETIME_MINUTES", 15)
	if err != nil || dbConnLifetimeMin <= 0 {
		return nil, fmt.Errorf("invalid DB_CONN_MAX_LIFETIME_MINUTES: must be positive integer")
	}
	outboxPollMS, err := getIntEnv("OUTBOX_POLL_INTERVAL_MS", 500)
	if err != nil || outboxPollMS <= 0 || outboxPollMS > 60000 {
		return nil, errors.New("invalid OUTBOX_POLL_INTERVAL_MS: must be positive integer")
	}
	outboxLeaseSeconds, err := getIntEnv("OUTBOX_LEASE_SECONDS", 120)
	if err != nil || outboxLeaseSeconds <= 0 || outboxLeaseSeconds > 86400 {
		return nil, errors.New("invalid OUTBOX_LEASE_SECONDS: must be positive integer")
	}
	outboxBatchSize, err := getIntEnv("OUTBOX_BATCH_SIZE", 1)
	if err != nil || outboxBatchSize <= 0 || outboxBatchSize > 100 {
		return nil, errors.New("invalid OUTBOX_BATCH_SIZE: must be positive integer")
	}
	outboxMaxAttempts, err := getIntEnv("OUTBOX_MAX_ATTEMPTS", 5)
	if err != nil || outboxMaxAttempts <= 0 || outboxMaxAttempts > 10 {
		return nil, errors.New("invalid OUTBOX_MAX_ATTEMPTS: must be between 1 and 10")
	}
	outboxRetryBaseMS, err := getIntEnv("OUTBOX_RETRY_BASE_MS", 100)
	if err != nil || outboxRetryBaseMS <= 0 || outboxRetryBaseMS > 60000 {
		return nil, errors.New("invalid OUTBOX_RETRY_BASE_MS: must be positive integer")
	}
	consumerRetryAttempts, err := getIntEnv("KAFKA_CONSUMER_RETRY_ATTEMPTS", 5)
	if err != nil || consumerRetryAttempts <= 0 || consumerRetryAttempts > 10 {
		return nil, errors.New("invalid KAFKA_CONSUMER_RETRY_ATTEMPTS: must be between 1 and 10")
	}
	consumerRetryBaseMS, err := getIntEnv("KAFKA_CONSUMER_RETRY_BASE_MS", 250)
	if err != nil || consumerRetryBaseMS <= 0 || consumerRetryBaseMS > 60000 {
		return nil, errors.New("invalid KAFKA_CONSUMER_RETRY_BASE_MS: must be positive integer")
	}
	rateLimitIP, err := getIntEnv("RATE_LIMIT_IP_PER_MINUTE", 600)
	if err != nil || rateLimitIP <= 0 || rateLimitIP > 100000 {
		return nil, errors.New("invalid RATE_LIMIT_IP_PER_MINUTE: must be between 1 and 100000")
	}
	rateLimitUser, err := getIntEnv("RATE_LIMIT_USER_PER_MINUTE", 1200)
	if err != nil || rateLimitUser <= 0 || rateLimitUser > 100000 {
		return nil, errors.New("invalid RATE_LIMIT_USER_PER_MINUTE: must be between 1 and 100000")
	}
	retryBudget := time.Duration(outboxMaxAttempts)*10*time.Second +
		time.Duration((1<<outboxMaxAttempts)-2)*time.Duration(outboxRetryBaseMS)*time.Millisecond +
		time.Duration(outboxMaxAttempts-1)*100*time.Millisecond
	if time.Duration(outboxLeaseSeconds)*time.Second <= retryBudget*time.Duration(outboxBatchSize) {
		return nil, errors.New("OUTBOX_LEASE_SECONDS must exceed the maximum publish retry budget for the configured batch size")
	}

	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum < 1 || portNum > 65535 {
		return nil, fmt.Errorf("invalid PORT (%s): must be integer between 1 and 65535", portStr)
	}

	cfg := &Config{
		Env:                      env,
		Port:                     portStr,
		DatabaseURL:              dbURL,
		RedisURL:                 redisURL,
		KafkaTLSEnabled:          kafkaTLSEnabled,
		KafkaSASLUsername:        os.Getenv("KAFKA_SASL_USERNAME"),
		KafkaSASLPassword:        os.Getenv("KAFKA_SASL_PASSWORD"),
		KafkaSASLMechanism:       getEnv("KAFKA_SASL_MECHANISM", ""),
		KafkaTLSCACert:           os.Getenv("KAFKA_TLS_CA_CERT"),
		RedisTLSCACert:           os.Getenv("REDIS_TLS_CA_CERT"),
		RedpandaBrokers:          brokers,
		KafkaTopic:               kafkaTopic,
		KafkaGroupID:             kafkaGroupID,
		JWTSecret:                jwtSecret,
		JWTIssuer:                jwtIssuer,
		JWTAudience:              jwtAudience,
		GatewayIssuer:            gatewayIssuer,
		GatewaySecret:            gatewaySecret,
		GatewayPublicKey:         gatewayPublicKey,
		MetricsBearerToken:       os.Getenv("METRICS_BEARER_TOKEN"),
		AllowedOrigins:           origins,
		AllowDegradedRedis:       allowDegradedRedis,
		RateLimitIPPerMinute:     rateLimitIP,
		RateLimitUserPerMinute:   rateLimitUser,
		ReadTimeout:              time.Duration(readTimeoutSec) * time.Second,
		WriteTimeout:             time.Duration(writeTimeoutSec) * time.Second,
		IdleTimeout:              time.Duration(idleTimeoutSec) * time.Second,
		ShutdownTimeout:          time.Duration(shutdownTimeoutSec) * time.Second,
		DBMaxOpenConns:           dbMaxOpenConns,
		DBMaxIdleConns:           dbMaxIdleConns,
		DBConnMaxLifetime:        time.Duration(dbConnLifetimeMin) * time.Minute,
		OutboxPollInterval:       time.Duration(outboxPollMS) * time.Millisecond,
		OutboxLeaseDuration:      time.Duration(outboxLeaseSeconds) * time.Second,
		OutboxBatchSize:          outboxBatchSize,
		OutboxMaxAttempts:        outboxMaxAttempts,
		OutboxRetryBase:          time.Duration(outboxRetryBaseMS) * time.Millisecond,
		ConsumerRetryMaxAttempts: consumerRetryAttempts,
		ConsumerRetryBase:        time.Duration(consumerRetryBaseMS) * time.Millisecond,
	}
	if cfg.KafkaSASLMechanism != "" && cfg.KafkaSASLMechanism != "plain" {
		return nil, errors.New("invalid KAFKA_SASL_MECHANISM: only plain is supported")
	}
	saslCredentialsConfigured := cfg.KafkaSASLUsername != "" || cfg.KafkaSASLPassword != ""
	if cfg.KafkaSASLMechanism != "" && (cfg.KafkaSASLUsername == "" || cfg.KafkaSASLPassword == "") ||
		cfg.KafkaSASLMechanism == "" && saslCredentialsConfigured {
		return nil, errors.New("Kafka SASL mechanism, username, and password must be configured together")
	}
	if cfg.KafkaSASLMechanism != "" && !cfg.KafkaTLSEnabled {
		return nil, errors.New("KAFKA_SASL_MECHANISM requires KAFKA_TLS_ENABLED=true")
	}
	if cfg.KafkaSASLMechanism != "" && cfg.KafkaSASLMechanism != "plain" {
		return nil, errors.New("KAFKA_SASL_MECHANISM must be plain when configured")
	}
	if (cfg.KafkaSASLUsername != "" || cfg.KafkaSASLPassword != "") &&
		(cfg.KafkaSASLMechanism == "" || cfg.KafkaSASLUsername == "" || cfg.KafkaSASLPassword == "") {
		return nil, errors.New("Kafka SASL mechanism, username, and password must be configured together")
	}
	if cfg.KafkaTLSCACert != "" && !cfg.KafkaTLSEnabled {
		return nil, errors.New("KAFKA_TLS_CA_CERT requires KAFKA_TLS_ENABLED=true")
	}
	if cfg.RedisTLSCACert != "" && !strings.HasPrefix(strings.ToLower(cfg.RedisURL), "rediss://") {
		return nil, errors.New("REDIS_TLS_CA_CERT requires a rediss:// REDIS_URL")
	}

	// Default fallback values for development/testing mode ONLY
	if cfg.IsDevelopment() || cfg.IsTest() {
		if cfg.JWTSecret == "" {
			cfg.JWTSecret = "development-only-jwt-secret-key-32bytes-min"
		}
		if cfg.GatewaySecret == "" {
			cfg.GatewaySecret = "development-only-gateway-secret-16bytes"
		}
		if len(cfg.AllowedOrigins) == 0 {
			cfg.AllowedOrigins = []string{"*"}
		}
	}

	// Strict Production Validation Rules
	if cfg.IsProduction() {
		if appDBURL == "" {
			return nil, errors.New("production configuration error: APP_DATABASE_URL must be explicitly configured in production")
		}

		if cfg.JWTSecret == "" || len(cfg.JWTSecret) < 32 || strings.Contains(cfg.JWTSecret, "change-in-production") {
			return nil, errors.New("production configuration error: JWT_SECRET must be explicitly configured with at least 32 characters in production")
		}
		if cfg.GatewaySecret != "" {
			return nil, errors.New("production configuration error: GATEWAY_SECRET is development-only; use GATEWAY_PUBLIC_KEY")
		}
		if len(cfg.MetricsBearerToken) < 32 {
			return nil, errors.New("production configuration error: METRICS_BEARER_TOKEN must be explicitly configured with at least 32 characters")
		}

		if strings.TrimSpace(cfg.GatewayPublicKey) == "" {
			return nil, errors.New("production configuration error: GATEWAY_PUBLIC_KEY must be explicitly configured in production")
		}
		if err := validateGatewayPublicKey(cfg.GatewayPublicKey); err != nil {
			return nil, fmt.Errorf("production configuration error: invalid GATEWAY_PUBLIC_KEY: %w", err)
		}

		if cfg.DatabaseURL == "" {
			return nil, errors.New("production configuration error: APP_DATABASE_URL must be set to a valid production database endpoint")
		}
		if err := validateServiceURL(cfg.DatabaseURL, []string{"postgres", "postgresql"}, "APP_DATABASE_URL"); err != nil {
			return nil, fmt.Errorf("production configuration error: %w", err)
		}
		if cfg.RedisURL == "" {
			return nil, errors.New("production configuration error: REDIS_URL must be set to a production endpoint")
		}
		if !cfg.KafkaTLSEnabled {
			return nil, errors.New("production configuration error: KAFKA_TLS_ENABLED must be true")
		}
		if len(cfg.RedpandaBrokers) == 0 {
			return nil, errors.New("production configuration error: REDPANDA_BROKERS must be set to a production broker")
		}
		for _, broker := range cfg.RedpandaBrokers {
			if err := validateEndpoint(broker); err != nil {
				return nil, fmt.Errorf("production configuration error: invalid REDPANDA_BROKERS entry: %w", err)
			}
		}
		if strings.HasPrefix(strings.ToLower(cfg.RedisURL), "redis://") {
			return nil, errors.New("production configuration error: REDIS_URL must use rediss://")
		}
		if err := validateServiceURL(cfg.RedisURL, []string{"rediss"}, "REDIS_URL"); err != nil {
			return nil, fmt.Errorf("production configuration error: %w", err)
		}
		dbURL, err := url.Parse(cfg.DatabaseURL)
		if err != nil || len(dbURL.Query()["sslmode"]) != 1 || dbURL.Query().Get("sslmode") != "verify-full" {
			return nil, errors.New("production configuration error: APP_DATABASE_URL must use sslmode=verify-full")
		}

		if len(cfg.AllowedOrigins) == 0 {
			return nil, errors.New("production configuration error: ALLOWED_ORIGINS must be explicitly configured in production")
		}

		for _, origin := range cfg.AllowedOrigins {
			if origin == "*" {
				return nil, errors.New("production configuration error: ALLOWED_ORIGINS cannot contain wildcard '*' in production")
			}
			if err := validateOrigin(origin); err != nil {
				return nil, fmt.Errorf("production configuration error: invalid ALLOWED_ORIGINS entry %q: %w", origin, err)
			}
			parsedOrigin, _ := url.Parse(origin)
			if isLoopbackHost(parsedOrigin.Hostname()) {
				return nil, fmt.Errorf("production configuration error: ALLOWED_ORIGINS entry %q cannot use a loopback host", origin)
			}
		}
	}

	return cfg, nil
}

func (c *Config) Redact() map[string]any {
	return map[string]any{
		"env":                  c.Env,
		"port":                 c.Port,
		"database_url":         redactURL(c.DatabaseURL),
		"redis_url":            redactURL(c.RedisURL),
		"kafka_tls_enabled":    c.KafkaTLSEnabled,
		"kafka_sasl_mechanism": c.KafkaSASLMechanism,
		"brokers":              c.RedpandaBrokers,
		"kafka_topic":          c.KafkaTopic,
		"kafka_group_id":       c.KafkaGroupID,
		"jwt_issuer":           c.JWTIssuer,
		"jwt_audience":         c.JWTAudience,
		"gateway_issuer":       c.GatewayIssuer,
		"allowed_origins":      c.AllowedOrigins,
		"allow_degraded_redis": c.AllowDegradedRedis,
		"db_max_open_conns":    c.DBMaxOpenConns,
		"db_max_idle_conns":    c.DBMaxIdleConns,
	}
}

func redactURL(rawURL string) string {
	if rawURL == "" {
		return ""
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "[redacted-invalid-url]"
	}
	if u.User != nil {
		u.User = url.UserPassword(u.User.Username(), "*****")
	}
	return u.String()
}

func getEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func getBoolEnv(key string, fallback bool) (bool, error) {
	val := os.Getenv(key)
	if val == "" {
		return fallback, nil
	}
	b, err := strconv.ParseBool(val)
	if err != nil {
		return false, err
	}
	return b, nil
}

func validateOrigin(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Hostname() == "" {
		return errors.New("origin must include a scheme and hostname")
	}

	if !strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https") {
		return errors.New("origin scheme must be http or https")
	}
	if u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("origin must not contain credentials, path, query, or fragment")
	}
	if u.Port() == "" {
		return nil
	}

	port, err := strconv.Atoi(u.Port())
	if err != nil || port < 1 || port > 65535 {
		return errors.New("origin port must be between 1 and 65535")
	}
	return nil
}

func getIntEnv(key string, fallback int) (int, error) {
	value := os.Getenv(key)
	if value == "" {
		return fallback, nil
	}

	i, err := strconv.Atoi(value)
	if err != nil {
		return 0, err
	}
	return i, nil
}

func parseCommaList(raw string) []string {
	if raw == "" {
		return []string{}
	}
	parts := strings.Split(raw, ",")
	res := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			res = append(res, trimmed)
		}
	}
	return res
}

func validateEndpoint(raw string) error {
	value := strings.TrimSpace(raw)
	if value == "" || strings.Contains(value, "://") {
		return errors.New("endpoint must be host:port")
	}
	host, port, err := net.SplitHostPort(value)
	if err != nil {
		return errors.New("endpoint must be host:port")
	}
	if host == "" || port == "" {
		return errors.New("endpoint host is required")
	}
	if isLoopbackHost(host) {
		return errors.New("loopback endpoints are not allowed")
	}
	if net.ParseIP(host) == nil && !validDNSName(host) {
		return errors.New("endpoint hostname is invalid")
	}
	portNum, err := strconv.Atoi(port)
	if err != nil || portNum < 1 || portNum > 65535 {
		return errors.New("endpoint port is invalid")
	}
	return nil
}

func validateGatewayPublicKey(raw string) error {
	block, _ := pem.Decode([]byte(raw))
	if block == nil {
		return errors.New("PEM data is required")
	}

	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return errors.New("unsupported public key format")
	}
	rsaKey, ok := key.(*rsa.PublicKey)
	if !ok || rsaKey.N.BitLen() < 2048 {
		return errors.New("an RSA public key of at least 2048 bits is required")
	}
	return nil
}

func validateServiceURL(raw string, schemes []string, name string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.Fragment != "" {
		return fmt.Errorf("%s must be a valid service URL", name)
	}
	allowed := false
	for _, scheme := range schemes {
		if strings.EqualFold(u.Scheme, scheme) {
			allowed = true
			break
		}
	}
	if !allowed || isLoopbackHost(u.Hostname()) || (net.ParseIP(u.Hostname()) == nil && !validDNSName(u.Hostname())) {
		return fmt.Errorf("%s must use a supported non-loopback endpoint", name)
	}
	if u.Port() != "" {
		port, err := strconv.Atoi(u.Port())
		if err != nil || port < 1 || port > 65535 {
			return fmt.Errorf("%s has an invalid endpoint port", name)
		}
	}
	return nil
}

func isLoopbackHost(host string) bool {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	return host == "localhost" || strings.HasSuffix(host, ".localhost") ||
		strings.HasSuffix(host, ".localdomain") || net.ParseIP(host).IsLoopback()
}

func validDNSName(host string) bool {
	host = strings.TrimSuffix(host, ".")
	if host == "" || len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-') {
				return false
			}
		}
	}
	return true
}
