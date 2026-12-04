package tests

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lukmi/messaging-service/internal/cache"
	"github.com/lukmi/messaging-service/internal/config"
	"github.com/lukmi/messaging-service/internal/kafka"
	"github.com/lukmi/messaging-service/internal/model"
	"github.com/lukmi/messaging-service/internal/repository"
)

func TestInfrastructureConnectivity(t *testing.T) {
	databaseURL := os.Getenv("INTEGRATION_POSTGRES_URL")
	redisURL := os.Getenv("INTEGRATION_REDIS_URL")
	brokers := os.Getenv("INTEGRATION_KAFKA_BROKERS")
	if databaseURL == "" || redisURL == "" || brokers == "" {
		t.Skip("set INTEGRATION_POSTGRES_URL, INTEGRATION_REDIS_URL, and INTEGRATION_KAFKA_BROKERS to run infrastructure smoke tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("PostgreSQL connection", func(t *testing.T) {
		repo, err := repository.NewPostgresRepository(&config.Config{
			DatabaseURL:       databaseURL,
			DBMaxOpenConns:    2,
			DBMaxIdleConns:    1,
			DBConnMaxLifetime: time.Minute,
		})
		if err != nil {
			t.Fatalf("connect to PostgreSQL: %v", err)
		}
		defer repo.Close()
		if err := repo.Ping(ctx); err != nil {
			t.Fatalf("ping PostgreSQL: %v", err)
		}
	})

	t.Run("Redis commands", func(t *testing.T) {
		redisCache, err := cache.NewRedisCache(redisURL, nil)
		if err != nil {
			t.Fatalf("connect to Redis: %v", err)
		}
		defer redisCache.Close()
		userID := fmt.Sprintf("ci-%d", time.Now().UnixNano())
		if err := redisCache.SetPresence(ctx, userID, "online", time.Minute); err != nil {
			t.Fatalf("write Redis presence: %v", err)
		}
		status, err := redisCache.GetPresence(ctx, userID)
		if err != nil || status != "online" {
			t.Fatalf("read Redis presence = %q, err = %v; want online", status, err)
		}
	})

	t.Run("Kafka publish", func(t *testing.T) {
		topic := os.Getenv("INTEGRATION_KAFKA_TOPIC")
		if topic == "" {
			topic = "messaging-integration"
		}
		producer, err := kafka.NewProducer(strings.Split(brokers, ","), topic, nil)
		if err != nil {
			t.Fatalf("configure Kafka producer: %v", err)
		}
		defer producer.Close()
		if err := producer.Ready(ctx); err != nil {
			t.Fatalf("connect to Kafka broker: %v", err)
		}
		event := model.Event{
			ID:             fmt.Sprintf("ci-%d", time.Now().UnixNano()),
			Type:           model.EventMessageSent,
			OccurredAt:     time.Now().UTC(),
			ConversationID: "integration-test",
		}
		if err := producer.Publish(ctx, event); err != nil {
			t.Fatalf("publish Kafka integration event: %v", err)
		}
	})
}
