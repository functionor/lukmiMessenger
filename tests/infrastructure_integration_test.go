package tests

import (
	"context"
	"errors"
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
	kafkago "github.com/segmentio/kafka-go"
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
		brokerList := strings.Split(brokers, ",")
		if err := ensureKafkaTopic(ctx, brokerList, topic); err != nil {
			t.Fatalf("create Kafka integration topic: %v", err)
		}
		producer, err := kafka.NewProducer(brokerList, topic, nil)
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

func ensureKafkaTopic(ctx context.Context, brokers []string, topic string) error {
	if len(brokers) == 0 {
		return fmt.Errorf("no Kafka brokers configured")
	}

	client := &kafkago.Client{
		Addr:    kafkago.TCP(brokers[0]),
		Timeout: 5 * time.Second,
	}
	response, err := client.CreateTopics(ctx, &kafkago.CreateTopicsRequest{
		Topics: []kafkago.TopicConfig{{
			Topic:             topic,
			NumPartitions:     1,
			ReplicationFactor: 1,
		}},
	})
	if err != nil {
		return fmt.Errorf("create Kafka topic %q: %w", topic, err)
	}
	if err := response.Errors[topic]; err != nil && !errors.Is(err, kafkago.TopicAlreadyExists) {
		return fmt.Errorf("create Kafka topic %q: %w", topic, err)
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		metadata, err := client.Metadata(ctx, &kafkago.MetadataRequest{Topics: []string{topic}})
		if err == nil && len(metadata.Topics) == 1 {
			topicMetadata := metadata.Topics[0]
			if topicMetadata.Error == nil && len(topicMetadata.Partitions) > 0 {
				ready := true
				for _, partition := range topicMetadata.Partitions {
					if partition.Error != nil || partition.Leader.ID < 0 {
						ready = false
						break
					}
				}
				if ready {
					return nil
				}
			}
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for Kafka topic %q: %w", topic, ctx.Err())
		case <-ticker.C:
		}
	}
}
