package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/lukmi/messaging-service/internal/model"
	"github.com/segmentio/kafka-go"
)

type EventPublisher interface {
	Publish(ctx context.Context, event model.Event) error
	Close() error
}

type ReadinessChecker interface {
	Ready(ctx context.Context) error
}

type DeadLetterPublisher interface {
	PublishDeadLetter(ctx context.Context, payload []byte, cause error) error
}

type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

type Deduplicator interface {
	IsEventProcessed(ctx context.Context, eventID string) (bool, error)
	MarkEventProcessed(ctx context.Context, eventID string, eventType string) error
}

type Producer struct {
	writer  *kafka.Writer
	logger  *slog.Logger
	topic   string
	brokers []string
	dlq     *kafka.Writer
}

func NewProducer(brokers []string, topic string, logger *slog.Logger) (*Producer, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("no kafka/redpanda brokers provided")
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		MaxAttempts:  5,
		WriteTimeout: 10 * time.Second,
		RequiredAcks: kafka.RequireAll,
		Async:        false,
	}

	return &Producer{
		writer:  writer,
		logger:  logger,
		topic:   topic,
		brokers: brokers,
		dlq: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic + ".dlq",
			MaxAttempts:  5,
			WriteTimeout: 10 * time.Second,
			RequiredAcks: kafka.RequireAll,
			Async:        false,
		},
	}, nil
}

func (p *Producer) Ready(ctx context.Context) error {
	if len(p.brokers) == 0 {
		return fmt.Errorf("no kafka brokers configured")
	}
	dialer := &kafka.Dialer{Timeout: 2 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", p.brokers[0])
	if err != nil {
		return fmt.Errorf("kafka broker unavailable: %w", err)
	}
	return conn.Close()
}

func (p *Producer) Publish(ctx context.Context, event model.Event) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal kafka event: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(event.ConversationID),
		Value: payload,
		Time:  event.OccurredAt,
		Headers: []kafka.Header{
			{Key: "event_type", Value: []byte(event.Type)},
			{Key: "event_id", Value: []byte(event.ID)},
		},
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := p.writer.WriteMessages(ctxTimeout, msg); err != nil {
		if p.logger != nil {
			p.logger.Error("failed to publish kafka event", "event_type", event.Type, "event_id", event.ID, "error", err)
		}
		return fmt.Errorf("kafka write failure: %w", err)
	}

	if p.logger != nil {
		p.logger.Debug("published kafka event", "event_type", event.Type, "event_id", event.ID, "topic", p.topic)
	}
	return nil
}

func (p *Producer) PublishDeadLetter(ctx context.Context, payload []byte, cause error) error {
	if p.dlq == nil {
		return fmt.Errorf("dead-letter writer is not configured")
	}
	ctxTimeout, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := p.dlq.WriteMessages(ctxTimeout, kafka.Message{
		Value:   payload,
		Headers: []kafka.Header{{Key: "dead_letter_cause", Value: []byte(cause.Error())}},
	}); err != nil {
		return fmt.Errorf("dead-letter write failure: %w", err)
	}
	return nil
}

func (p *Producer) Close() error {
	if p.writer != nil {
		err := p.writer.Close()
		if p.dlq != nil {
			if dlqErr := p.dlq.Close(); err == nil {
				err = dlqErr
			}
		}
		return err
	}
	return nil
}

type Consumer struct {
	reader *kafka.Reader
	dedup  Deduplicator
	dlq    DeadLetterPublisher
	logger *slog.Logger
}

func NewConsumer(brokers []string, topic, groupID string, dedup Deduplicator, logger *slog.Logger) *Consumer {
	return NewConsumerWithDLQ(brokers, topic, groupID, dedup, nil, logger)
}

func NewConsumerWithDLQ(brokers []string, topic, groupID string, dedup Deduplicator, dlq DeadLetterPublisher, logger *slog.Logger) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       10,
		MaxBytes:       10 * 1024 * 1024, // 10 MB
		CommitInterval: 1 * time.Second,
		StartOffset:    kafka.FirstOffset,
	})

	return &Consumer{
		reader: reader,
		dedup:  dedup,
		dlq:    dlq,
		logger: logger,
	}
}

func (c *Consumer) Start(ctx context.Context, handler func(ctx context.Context, event model.Event) error) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				_ = c.reader.Close()
				return
			default:
				msg, err := c.reader.FetchMessage(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					if !sleepWithContext(ctx, time.Second) {
						return
					}
					continue
				}

				var event model.Event
				if err := json.Unmarshal(msg.Value, &event); err != nil {
					if !c.deadLetterAndCommit(ctx, msg, err) {
						return
					}
					continue
				}
				if event.ID == "" || event.Type == "" {
					if !c.deadLetterAndCommit(ctx, msg, &PermanentError{Err: fmt.Errorf("event id and type are required")}) {
						return
					}
					continue
				}

				// Durable idempotency check
				if c.dedup != nil {
					processed, checkErr := c.dedup.IsEventProcessed(ctx, event.ID)
					if checkErr != nil {
						if c.logger != nil {
							c.logger.Error("failed deduplication check, offset NOT committed for retry", "event_id", event.ID, "error", checkErr)
						}
						return
					}
					if processed {
						if c.logger != nil {
							c.logger.Info("ignoring duplicate kafka event via durable deduplicator", "event_id", event.ID)
						}
						if err := c.reader.CommitMessages(ctx, msg); err != nil {
							if c.logger != nil {
								c.logger.Error("failed to commit duplicate event offset", "event_id", event.ID, "error", err)
							}
							return
						}
						continue
					}
				}

				if err := c.processWithRetry(ctx, handler, event); err != nil {
					if c.deadLetterAndCommit(ctx, msg, err) {
						continue
					}
					if c.logger != nil {
						c.logger.Error("error processing kafka event; offset remains uncommitted", "event_id", event.ID, "error", err)
					}
					return
				}
				{
					if c.dedup != nil {
						if markErr := c.dedup.MarkEventProcessed(ctx, event.ID, string(event.Type)); markErr != nil {
							if c.logger != nil {
								c.logger.Error("failed to mark event processed, offset NOT committed for retry", "event_id", event.ID, "error", markErr)
							}
							return
						}
					}
					if commitErr := c.reader.CommitMessages(ctx, msg); commitErr != nil {
						if c.logger != nil {
							c.logger.Error("failed to commit kafka message offset", "event_id", event.ID, "error", commitErr)
						}
						return
					}
				}
			}

		}
	}()
}

func (c *Consumer) processWithRetry(ctx context.Context, handler func(context.Context, model.Event) error, event model.Event) error {
	const maxAttempts = 5
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := handler(ctx, event)
		if err == nil {
			return nil
		}
		var permanentErr *PermanentError
		if errors.As(err, &permanentErr) || attempt == maxAttempts {
			return err
		}
		if !sleepWithContext(ctx, time.Duration(1<<(attempt-1))*250*time.Millisecond) {
			return ctx.Err()
		}
	}
	return fmt.Errorf("handler retry exhausted")
}

func (c *Consumer) deadLetterAndCommit(ctx context.Context, msg kafka.Message, cause error) bool {
	if c.dlq == nil {
		if c.logger != nil {
			c.logger.Error("message cannot be acknowledged because DLQ is not configured", "error", cause)
		}
		return false
	}
	if err := c.dlq.PublishDeadLetter(ctx, msg.Value, cause); err != nil {
		if c.logger != nil {
			c.logger.Error("dead-letter publication failed; offset remains uncommitted", "error", err)
		}
		return false
	}
	if err := c.reader.CommitMessages(ctx, msg); err != nil {
		if c.logger != nil {
			c.logger.Error("dead-letter published but offset commit failed", "error", err)
		}
		return false
	}
	return true
}

func sleepWithContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

// MemoryPublisher is an in-memory event publisher for unit testing and local development
type MemoryPublisher struct {
	mu     sync.RWMutex
	Events []model.Event
	logger *slog.Logger
}

func NewMemoryPublisher(logger *slog.Logger) *MemoryPublisher {
	return &MemoryPublisher{logger: logger}
}

func (m *MemoryPublisher) Publish(_ context.Context, event model.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Events = append(m.Events, event)
	if m.logger != nil {
		m.logger.Info("memory publisher recorded event", "event_type", event.Type, "event_id", event.ID)
	}
	return nil
}

func (m *MemoryPublisher) Close() error {
	return nil
}

func (m *MemoryPublisher) Ready(_ context.Context) error {
	return nil
}

func (m *MemoryPublisher) GetEvents() []model.Event {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp := make([]model.Event, len(m.Events))
	copy(cp, m.Events)
	return cp
}
