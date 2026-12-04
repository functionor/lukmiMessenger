package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/lukmi/messaging-service/internal/model"
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

type TransportConfig struct {
	TLS           bool
	SASLMechanism string
	SASLUsername  string
	SASLPassword  string
	TLSCACert     string
}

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
	dialer  *kafka.Dialer
}

func NewProducer(brokers []string, topic string, logger *slog.Logger, transport ...TransportConfig) (*Producer, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("no kafka/redpanda brokers provided")
	}

	var tc TransportConfig
	if len(transport) > 0 {
		tc = transport[0]
	}
	dialer, err := newDialer(tc)
	if err != nil {
		return nil, err
	}
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Transport:    &kafka.Transport{TLS: dialer.TLS, SASL: dialer.SASLMechanism},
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
		dialer:  dialer,
		dlq: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Transport:    &kafka.Transport{TLS: dialer.TLS, SASL: dialer.SASLMechanism},
			Topic:        topic + ".dlq",
			MaxAttempts:  5,
			WriteTimeout: 10 * time.Second,
			RequiredAcks: kafka.RequireAll,
			Async:        false,
		},
	}, nil
}

func newDialer(cfg TransportConfig) (*kafka.Dialer, error) {
	d := &kafka.Dialer{Timeout: 2 * time.Second}
	if cfg.TLS {
		tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
		if cfg.TLSCACert != "" {
			pemBytes, err := os.ReadFile(cfg.TLSCACert)
			if err != nil {
				return nil, fmt.Errorf("failed to read Kafka CA certificate: %w", err)
			}
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("Kafka CA certificate contains no valid certificates")
			}
			tlsConfig.RootCAs = roots
		}
		d.TLS = tlsConfig
	}
	if cfg.SASLMechanism != "" {
		if cfg.SASLMechanism != "plain" {
			return nil, fmt.Errorf("unsupported kafka SASL mechanism %q", cfg.SASLMechanism)
		}
		if cfg.SASLUsername == "" || cfg.SASLPassword == "" {
			return nil, fmt.Errorf("kafka SASL credentials are required")
		}
		if !cfg.TLS {
			return nil, fmt.Errorf("Kafka SASL/PLAIN requires TLS")
		}
		d.SASLMechanism = plain.Mechanism{Username: cfg.SASLUsername, Password: cfg.SASLPassword}
	}
	return d, nil
}

func (p *Producer) Ready(ctx context.Context) error {
	if len(p.brokers) == 0 {
		return fmt.Errorf("no kafka brokers configured")
	}
	conn, err := p.dialer.DialContext(ctx, "tcp", p.brokers[0])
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
	reader           *kafka.Reader
	readerConfig     kafka.ReaderConfig
	readerMu         sync.Mutex
	startOnce        sync.Once
	cancel           context.CancelFunc
	dedup            Deduplicator
	dlq              DeadLetterPublisher
	logger           *slog.Logger
	retryMaxAttempts int
	retryBase        time.Duration
}

func NewConsumer(brokers []string, topic, groupID string, dedup Deduplicator, logger *slog.Logger) *Consumer {
	return NewConsumerWithDLQ(brokers, topic, groupID, dedup, nil, logger)
}

func NewConsumerWithDLQ(brokers []string, topic, groupID string, dedup Deduplicator, dlq DeadLetterPublisher, logger *slog.Logger) *Consumer {
	consumer, err := NewConsumerConfigured(brokers, topic, groupID, dedup, dlq, logger, TransportConfig{})
	if err != nil {
		panic(err)
	}
	return consumer
}

func NewConsumerConfigured(brokers []string, topic, groupID string, dedup Deduplicator, dlq DeadLetterPublisher, logger *slog.Logger, transport TransportConfig) (*Consumer, error) {
	return NewConsumerWithRuntimeConfig(brokers, topic, groupID, dedup, dlq, logger, transport, 5, 250*time.Millisecond)
}

func NewConsumerWithRuntimeConfig(brokers []string, topic, groupID string, dedup Deduplicator, dlq DeadLetterPublisher, logger *slog.Logger, transport TransportConfig, maxAttempts int, retryBase time.Duration) (*Consumer, error) {
	dialer, err := newDialer(transport)
	if err != nil {
		return nil, err
	}
	readerConfig := kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       10,
		MaxBytes:       10 * 1024 * 1024, // 10 MB
		CommitInterval: 1 * time.Second,
		StartOffset:    kafka.FirstOffset,
		Dialer:         dialer,
	}
	if maxAttempts <= 0 || retryBase <= 0 {
		return nil, fmt.Errorf("consumer retry attempts and backoff must be positive")
	}
	reader := kafka.NewReader(readerConfig)

	return &Consumer{
		reader:           reader,
		readerConfig:     readerConfig,
		dedup:            dedup,
		dlq:              dlq,
		logger:           logger,
		retryMaxAttempts: maxAttempts,
		retryBase:        retryBase,
	}, nil
}

func (c *Consumer) Start(ctx context.Context, handler func(ctx context.Context, event model.Event) error) {
	c.startOnce.Do(func() {
		runCtx, cancel := context.WithCancel(ctx)
		c.readerMu.Lock()
		c.cancel = cancel
		c.readerMu.Unlock()
		go c.supervise(runCtx, handler)
	})
}

func (c *Consumer) supervise(ctx context.Context, handler func(context.Context, model.Event) error) {
	delay := time.Second
	for ctx.Err() == nil {
		c.readerMu.Lock()
		reader := c.reader
		c.readerMu.Unlock()
		err := c.run(ctx, handler, reader)
		_ = reader.Close()
		if ctx.Err() != nil {
			return
		}
		if c.logger != nil {
			c.logger.Error("kafka consumer stopped; restarting after backoff", "error", err, "backoff", delay)
		}
		if !sleepWithContext(ctx, delay) {
			return
		}
		c.readerMu.Lock()
		c.reader = kafka.NewReader(c.readerConfig)
		c.readerMu.Unlock()
		delay = min(delay*2, 30*time.Second)
	}
}

func (c *Consumer) run(ctx context.Context, handler func(context.Context, model.Event) error, reader *kafka.Reader) (runErr error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			runErr = fmt.Errorf("consumer panic recovered")
			if c.logger != nil {
				c.logger.Error("kafka consumer recovered from panic")
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			msg, err := reader.FetchMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return fmt.Errorf("fetch Kafka message: %w", err)
			}

			var event model.Event
			if err := json.Unmarshal(msg.Value, &event); err != nil {
				if !c.deadLetterAndCommit(ctx, reader, msg, err) {
					return err
				}
				continue
			}
			if event.ID == "" || event.Type == "" {
				err := &PermanentError{Err: fmt.Errorf("event id and type are required")}
				if !c.deadLetterAndCommit(ctx, reader, msg, err) {
					return err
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
					return checkErr
				}
				if processed {
					if c.logger != nil {
						c.logger.Info("ignoring duplicate kafka event via durable deduplicator", "event_id", event.ID)
					}
					if err := reader.CommitMessages(ctx, msg); err != nil {
						if c.logger != nil {
							c.logger.Error("failed to commit duplicate event offset", "event_id", event.ID, "error", err)
						}
						return err
					}
					continue
				}
			}

			if err := c.processWithRetry(ctx, handler, event); err != nil {
				if c.deadLetterAndCommit(ctx, reader, msg, err) {
					continue
				}
				if c.logger != nil {
					c.logger.Error("error processing kafka event; offset remains uncommitted", "event_id", event.ID, "error", err)
				}
				return err
			}
			{
				if c.dedup != nil {
					if markErr := c.dedup.MarkEventProcessed(ctx, event.ID, string(event.Type)); markErr != nil {
						if c.logger != nil {
							c.logger.Error("failed to mark event processed, offset NOT committed for retry", "event_id", event.ID, "error", markErr)
						}
						return markErr
					}
				}
				if commitErr := reader.CommitMessages(ctx, msg); commitErr != nil {
					if c.logger != nil {
						c.logger.Error("failed to commit kafka message offset", "event_id", event.ID, "error", commitErr)
					}
					return commitErr
				}
			}
		}
	}
}

func (c *Consumer) processWithRetry(ctx context.Context, handler func(context.Context, model.Event) error, event model.Event) error {
	maxAttempts := c.retryMaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	retryBase := c.retryBase
	if retryBase <= 0 {
		retryBase = 250 * time.Millisecond
	}
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := handler(ctx, event)
		if err == nil {
			return nil
		}
		var permanentErr *PermanentError
		if errors.As(err, &permanentErr) || attempt == maxAttempts {
			return err
		}
		if !sleepWithContext(ctx, time.Duration(1<<(attempt-1))*retryBase) {
			return ctx.Err()
		}
	}
	return fmt.Errorf("handler retry exhausted")
}

func (c *Consumer) deadLetterAndCommit(ctx context.Context, reader *kafka.Reader, msg kafka.Message, cause error) bool {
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
	if err := reader.CommitMessages(ctx, msg); err != nil {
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
	c.readerMu.Lock()
	if c.cancel != nil {
		c.cancel()
	}
	reader := c.reader
	c.readerMu.Unlock()
	return reader.Close()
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
