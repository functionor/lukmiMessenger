package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Env                string
	Port               string
	DatabaseURL        string
	RedisURL           string
	RedpandaBrokers    []string
	KafkaTopic         string
	KafkaGroupID       string
	JWTSecret          string
	JWTIssuer          string
	JWTAudience        string
	GatewayIssuer      string
	GatewaySecret      string
	GatewayPublicKey   string
	AllowedOrigins     []string
	AllowDegradedRedis bool
	ReadTimeout        time.Duration
	WriteTimeout       time.Duration
	IdleTimeout        time.Duration
	ShutdownTimeout    time.Duration
	DBMaxOpenConns     int
	DBMaxIdleConns     int
	DBConnMaxLifetime  time.Duration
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
	originsStr := os.Getenv("ALLOWED_ORIGINS")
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

	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum < 1 || portNum > 65535 {
		return nil, fmt.Errorf("invalid PORT (%s): must be integer between 1 and 65535", portStr)
	}

	cfg := &Config{
		Env:                env,
		Port:               portStr,
		DatabaseURL:        dbURL,
		RedisURL:           redisURL,
		RedpandaBrokers:    brokers,
		KafkaTopic:         kafkaTopic,
		KafkaGroupID:       kafkaGroupID,
		JWTSecret:          jwtSecret,
		JWTIssuer:          jwtIssuer,
		JWTAudience:        jwtAudience,
		GatewayIssuer:      gatewayIssuer,
		GatewaySecret:      gatewaySecret,
		GatewayPublicKey:   gatewayPublicKey,
		AllowedOrigins:     origins,
		AllowDegradedRedis: allowDegradedRedis,
		ReadTimeout:        time.Duration(readTimeoutSec) * time.Second,
		WriteTimeout:       time.Duration(writeTimeoutSec) * time.Second,
		IdleTimeout:        time.Duration(idleTimeoutSec) * time.Second,
		ShutdownTimeout:    time.Duration(shutdownTimeoutSec) * time.Second,
		DBMaxOpenConns:     dbMaxOpenConns,
		DBMaxIdleConns:     dbMaxIdleConns,
		DBConnMaxLifetime:  time.Duration(dbConnLifetimeMin) * time.Minute,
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

		if strings.TrimSpace(cfg.GatewayPublicKey) == "" {
			return nil, errors.New("production configuration error: GATEWAY_PUBLIC_KEY must be explicitly configured in production")
		}

		if cfg.DatabaseURL == "" || strings.Contains(cfg.DatabaseURL, "localhost:5432") {
			return nil, errors.New("production configuration error: APP_DATABASE_URL must be set to a valid production database endpoint")
		}
		if cfg.RedisURL == "" || strings.Contains(cfg.RedisURL, "localhost") {
			return nil, errors.New("production configuration error: REDIS_URL must be set to a production endpoint")
		}
		if len(cfg.RedpandaBrokers) == 0 || (len(cfg.RedpandaBrokers) == 1 && strings.Contains(cfg.RedpandaBrokers[0], "localhost")) {
			return nil, errors.New("production configuration error: REDPANDA_BROKERS must be set to a production broker")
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
