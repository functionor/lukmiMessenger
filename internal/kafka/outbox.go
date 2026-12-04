package kafka

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lukmi/messaging-service/internal/model"
)

type OutboxMetrics struct {
	Claimed   atomic.Uint64
	Published atomic.Uint64
	Failed    atomic.Uint64
	Retries   atomic.Uint64
	Active    atomic.Int64
}

var DefaultOutboxMetrics OutboxMetrics

func OutboxMetricsText() string {
	return fmt.Sprintf(
		"# HELP lukmi_outbox_claimed_total Outbox events claimed by workers.\n# TYPE lukmi_outbox_claimed_total counter\nlukmi_outbox_claimed_total %d\n"+
			"# HELP lukmi_outbox_published_total Outbox events successfully published.\n# TYPE lukmi_outbox_published_total counter\nlukmi_outbox_published_total %d\n"+
			"# HELP lukmi_outbox_failed_total Outbox events that could not be published.\n# TYPE lukmi_outbox_failed_total counter\nlukmi_outbox_failed_total %d\n"+
			"# HELP lukmi_outbox_retries_total Outbox publish retry attempts.\n# TYPE lukmi_outbox_retries_total counter\nlukmi_outbox_retries_total %d\n"+
			"# HELP lukmi_outbox_worker_active Whether the outbox worker is active.\n# TYPE lukmi_outbox_worker_active gauge\nlukmi_outbox_worker_active %d\n",
		DefaultOutboxMetrics.Claimed.Load(), DefaultOutboxMetrics.Published.Load(),
		DefaultOutboxMetrics.Failed.Load(), DefaultOutboxMetrics.Retries.Load(),
		DefaultOutboxMetrics.Active.Load())
}

type OutboxRepository interface {
	ClaimPendingOutboxEvents(ctx context.Context, processorID string, claimToken string, leaseDuration time.Duration, limit int) ([]*model.Event, error)
	MarkOutboxEventPublished(ctx context.Context, eventID string, claimToken string) error
	RecordOutboxEventFailure(ctx context.Context, eventID string, claimToken string, errMsg string) error
}

type OutboxProcessor struct {
	processorID   string
	repo          OutboxRepository
	publisher     EventPublisher
	logger        *slog.Logger
	pollInterval  time.Duration
	leaseDuration time.Duration
	batchSize     int
	maxAttempts   int
	retryBase     time.Duration
	wg            sync.WaitGroup
	cancel        func()
	startOnce     sync.Once
}

func NewOutboxProcessor(processorID string, repo OutboxRepository, publisher EventPublisher, logger *slog.Logger, pollInterval time.Duration) *OutboxProcessor {
	return NewOutboxProcessorWithSettings(processorID, repo, publisher, logger, OutboxSettings{
		PollInterval: pollInterval,
	})
}

type OutboxSettings struct {
	PollInterval  time.Duration
	LeaseDuration time.Duration
	BatchSize     int
	MaxAttempts   int
	RetryBase     time.Duration
}

func NewOutboxProcessorWithSettings(processorID string, repo OutboxRepository, publisher EventPublisher, logger *slog.Logger, settings OutboxSettings) *OutboxProcessor {
	pollInterval := settings.PollInterval
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	if settings.LeaseDuration <= 0 {
		settings.LeaseDuration = 2 * time.Minute
	}
	if settings.BatchSize <= 0 {
		settings.BatchSize = 1
	}
	if settings.MaxAttempts <= 0 {
		settings.MaxAttempts = 5
	}
	if settings.RetryBase <= 0 {
		settings.RetryBase = 100 * time.Millisecond
	}
	if processorID == "" {
		processorID = "default-processor"
	}
	return &OutboxProcessor{
		processorID:   processorID,
		repo:          repo,
		publisher:     publisher,
		logger:        logger,
		pollInterval:  pollInterval,
		leaseDuration: settings.LeaseDuration,
		batchSize:     settings.BatchSize,
		maxAttempts:   settings.MaxAttempts,
		retryBase:     settings.RetryBase,
	}
}

func (op *OutboxProcessor) Start(ctx context.Context) {
	op.startOnce.Do(func() {
		procCtx, cancel := context.WithCancel(ctx)
		op.cancel = cancel
		op.wg.Add(1)
		DefaultOutboxMetrics.Active.Store(1)
		go func() {
			defer op.wg.Done()
			defer DefaultOutboxMetrics.Active.Store(0)
			ticker := time.NewTicker(op.pollInterval)
			defer ticker.Stop()

			for {
				select {
				case <-procCtx.Done():
					op.flushPending(context.WithoutCancel(procCtx))
					return
				case <-ticker.C:
					op.processBatchSafely(procCtx)
				}
			}
		}()
	})
}

func (op *OutboxProcessor) processBatchSafely(ctx context.Context) {
	defer func() {
		if recover() != nil && op.logger != nil {
			op.logger.Error("outbox worker recovered from panic; event will be retried after its lease expires")
		}
	}()
	op.processBatch(ctx)
}

func (op *OutboxProcessor) processBatch(ctx context.Context) {
	claimToken, err := generateClaimToken(op.processorID)
	if err != nil {
		if op.logger != nil {
			op.logger.Error("outbox processor failed to generate claim token", "processor_id", op.processorID, "error", err)
		}
		return
	}
	events, err := op.repo.ClaimPendingOutboxEvents(ctx, op.processorID, claimToken, op.leaseDuration, op.batchSize)
	if err != nil {
		if op.logger != nil {
			op.logger.Error("outbox processor failed to claim pending events", "processor_id", op.processorID, "error", err)
		}
		return
	}
	DefaultOutboxMetrics.Claimed.Add(uint64(len(events)))

	for _, event := range events {
		if ctx.Err() != nil {
			return
		}

		pubErr := op.publishWithRetry(ctx, *event)
		if pubErr == nil {
			if markErr := op.repo.MarkOutboxEventPublished(ctx, event.ID, claimToken); markErr != nil {
				if op.logger != nil {
					op.logger.Error("outbox processor failed to mark event published", "event_id", event.ID, "claim_token", claimToken, "error", markErr)
				}
			} else {
				DefaultOutboxMetrics.Published.Add(1)
				if op.logger != nil {
					op.logger.Debug("outbox event published successfully", "event_id", event.ID, "event_type", event.Type)
				}
			}
		} else {
			DefaultOutboxMetrics.Failed.Add(1)
			if recErr := op.repo.RecordOutboxEventFailure(ctx, event.ID, claimToken, pubErr.Error()); recErr != nil {
				if op.logger != nil {
					op.logger.Error("outbox processor failed to record event failure", "event_id", event.ID, "error", recErr)
				}
			}

			if op.logger != nil {
				op.logger.Error("outbox event publish failed", "event_id", event.ID, "error", pubErr)
			}
		}
	}
}

func (op *OutboxProcessor) publishWithRetry(ctx context.Context, event model.Event) error {
	var lastErr error
	for attempt := 1; attempt <= op.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := op.publisher.Publish(ctx, event); err == nil {
			return nil
		} else {
			lastErr = err
			if attempt < op.maxAttempts {
				DefaultOutboxMetrics.Retries.Add(1)
			}
		}
		if attempt == op.maxAttempts {
			break
		}
		delay := time.Duration(1<<(attempt-1))*op.retryBase + time.Duration(time.Now().UnixNano()%100)*time.Millisecond
		if !sleepWithContext(ctx, delay) {
			return ctx.Err()
		}
	}
	return lastErr
}

func (op *OutboxProcessor) flushPending(ctx context.Context) {
	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	claimToken, err := generateClaimToken(op.processorID)
	if err != nil {
		if op.logger != nil {
			op.logger.Error("outbox shutdown flush failed to generate claim token", "processor_id", op.processorID, "error", err)
		}
		return
	}
	events, err := op.repo.ClaimPendingOutboxEvents(flushCtx, op.processorID, claimToken, op.leaseDuration, op.batchSize)
	if err != nil {
		if op.logger != nil {
			op.logger.Error("outbox shutdown flush failed to claim events", "error", err)
		}
		return
	}
	if len(events) == 0 {
		return
	}

	for _, event := range events {
		if err := op.publishWithRetry(flushCtx, *event); err != nil {
			if op.logger != nil {
				op.logger.Error("outbox shutdown flush publish failed", "event_id", event.ID, "error", err)
			}
			continue
		}
		if err := op.repo.MarkOutboxEventPublished(flushCtx, event.ID, claimToken); err != nil && op.logger != nil {
			op.logger.Error("outbox shutdown flush status update failed", "event_id", event.ID, "error", err)
		}
	}
}

func (op *OutboxProcessor) Stop() {
	if op.cancel != nil {
		op.cancel()
	}
	op.wg.Wait()
}

func generateClaimToken(processorID string) (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate outbox claim token: %w", err)
	}
	return fmt.Sprintf("%s-%d-%s", processorID, time.Now().UnixNano(), hex.EncodeToString(b)), nil
}
