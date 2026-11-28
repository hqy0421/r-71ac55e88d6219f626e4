package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"jobplane/internal/store"
	"jobplane/pkg/api"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
)

const (
	maxRetries    = 3
	maxConcurrent = 10
)

// Backoff durations for each retry attempt: 1s, 5s, 25s
var retryBackoffs = []time.Duration{
	1 * time.Second,
	5 * time.Second,
	25 * time.Second,
}

// DeliveryStore is the persistence contract used by the dispatcher.
//
// A delivery is keyed by execution id, so the dispatcher can look up the
// delivery state by the same identity used for the execution, and record the
// outcome (including the next processing time) of every attempt.
type DeliveryStore interface {
	EnsureCallbackDelivery(ctx context.Context, tx store.DBTransaction, delivery *store.CallbackDelivery) error
	GetCallbackDeliveryByExecutionID(ctx context.Context, executionID uuid.UUID) (*store.CallbackDelivery, error)
	RecordCallbackAttempt(ctx context.Context, executionID uuid.UUID, attempt store.CallbackAttempt) error
}

// Dispatcher sends webhook callbacks asynchronously with bounded concurrency and retries.
// It records every delivery attempt and the next processing time in the durable
// delivery ledger, and never re-sends a delivery that already reached a
// terminal (DELIVERED / FAILED) state.
type Dispatcher struct {
	client *http.Client
	store  DeliveryStore
	sem    chan struct{}
	wg     sync.WaitGroup

	// Metrics
	deliveryAttempts otelmetric.Int64Counter
	deliveryOutcome  otelmetric.Int64Counter
	deliveryDuration otelmetric.Float64Histogram
}

// NewDispatcher creates a new webhook dispatcher.
func NewDispatcher(store DeliveryStore) *Dispatcher {
	meter := otel.Meter("jobplane.webhook")

	attempts, _ := meter.Int64Counter("webhook.delivery.attempts",
		otelmetric.WithDescription("Total HTTP delivery attempts"),
	)
	outcome, _ := meter.Int64Counter("webhook.delivery.outcome",
		otelmetric.WithDescription("Final delivery outcomes (delivered/failed)"),
	)
	duration, _ := meter.Float64Histogram("webhook.delivery.duration",
		otelmetric.WithDescription("End-to-end delivery duration including retries"),
		otelmetric.WithUnit("ms"),
	)

	return &Dispatcher{
		client:           &http.Client{Timeout: 10 * time.Second},
		store:            store,
		sem:              make(chan struct{}, maxConcurrent),
		deliveryAttempts: attempts,
		deliveryOutcome:  outcome,
		deliveryDuration: duration,
	}
}

// Deliver fires a webhook callback asynchronously. It is non-blocking —
// the actual HTTP request, retries, and status updates happen in a background goroutine.
func (d *Dispatcher) Deliver(ctx context.Context, execution *store.Execution) {
	if execution.CallbackURL == nil || *execution.CallbackURL == "" {
		return
	}

	d.wg.Go(func() {
		d.sem <- struct{}{}
		defer func() { <-d.sem }()

		start := time.Now()
		d.deliver(ctx, execution, start)
	})
}

func (d *Dispatcher) deliver(ctx context.Context, execution *store.Execution, start time.Time) {
	// Make sure a delivery item exists for this execution. This is a no-op for
	// executions that already have one (new executions and backfilled rows).
	now := time.Now().UTC()
	if err := d.store.EnsureCallbackDelivery(ctx, nil, &store.CallbackDelivery{
		ExecutionID:     execution.ID,
		TenantID:        execution.TenantID,
		CallbackURL:     *execution.CallbackURL,
		CallbackHeaders: execution.CallbackHeaders,
		Status:          store.CallbackStatusPending,
		NextAttemptAt:   &now,
		CreatedAt:       now,
	}); err != nil {
		log.Printf("[webhook] failed to ensure delivery for execution %s: %v", execution.ID, err)
	}

	existing, err := d.store.GetCallbackDeliveryByExecutionID(ctx, execution.ID)
	if err != nil {
		log.Printf("[webhook] failed to load delivery for execution %s: %v", execution.ID, err)
	}

	// Never re-send a delivery that already reached a terminal state. This
	// preserves the meaning of historical DELIVERED and FAILED records.
	if existing != nil && (existing.Status == store.CallbackStatusDelivered || existing.Status == store.CallbackStatusFailed) {
		log.Printf("[webhook] execution %s already has terminal callback status %s, skipping", execution.ID, existing.Status)
		return
	}

	progress := 0
	if existing != nil {
		progress = existing.Attempts
	}

	payload := d.buildPayload(execution)
	delivered := d.deliverWithRetry(execution, payload, progress)

	status := store.CallbackStatusDelivered
	if !delivered {
		status = store.CallbackStatusFailed
	}

	// Record metrics
	d.deliveryOutcome.Add(context.Background(), 1,
		otelmetric.WithAttributes(attribute.String("status", status)))
	d.deliveryDuration.Record(context.Background(),
		float64(time.Since(start).Milliseconds()),
		otelmetric.WithAttributes(attribute.String("status", status)))
}

// Replay processes callback deliveries that are still PENDING and due but whose
// execution already reached a terminal state. It is the recovery path for
// deliveries that were pending across a controller restart or an upgrade; the
// normal result path remains event-driven. It returns the number of deliveries
// it dispatched.
func (d *Dispatcher) Replay(ctx context.Context, limit int) (int, error) {
	type lister interface {
		ListDueCallbackExecutions(ctx context.Context, limit int) ([]uuid.UUID, error)
	}
	l, ok := d.store.(lister)
	if !ok {
		return 0, nil
	}

	type execLoader interface {
		GetExecutionByID(ctx context.Context, id uuid.UUID) (*store.Execution, error)
	}
	loader, ok := d.store.(execLoader)
	if !ok {
		return 0, nil
	}

	ids, err := l.ListDueCallbackExecutions(ctx, limit)
	if err != nil {
		return 0, err
	}

	n := 0
	for _, id := range ids {
		execution, err := loader.GetExecutionByID(ctx, id)
		if err != nil {
			log.Printf("[webhook] replay: failed to load execution %s: %v", id, err)
			continue
		}
		d.Deliver(ctx, execution)
		n++
	}
	return n, nil
}

// Shutdown blocks until all in-flight webhook deliveries complete.
// Call this during graceful server shutdown.
func (d *Dispatcher) Shutdown(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// buildPayload constructs the webhook JSON payload from an execution.
func (d *Dispatcher) buildPayload(execution *store.Execution) []byte {
	event := "execution.completed"
	if execution.Status == store.ExecutionStatusFailed {
		event = "execution.failed"
	}

	var duration int64
	if execution.StartedAt != nil && execution.CompletedAt != nil {
		duration = execution.CompletedAt.Sub(*execution.StartedAt).Milliseconds()
	}

	payload := api.WebhookPayload{
		Event:       event,
		ExecutionID: execution.ID.String(),
		JobID:       execution.JobID.String(),
		Status:      string(execution.Status),
		ExitCode:    execution.ExitCode,
		Result:      execution.Result,
		Duration:    duration,
		Timestamp:   time.Now().UTC(),
	}

	data, _ := json.Marshal(payload)
	return data
}

// deliveryError represents an HTTP delivery error with retry semantics.
type deliveryError struct {
	StatusCode int
	Message    string
	Retryable  bool
}

func (e *deliveryError) Error() string {
	return e.Message
}

// deliverWithRetry attempts to POST the payload to the callback URL,
// retrying up to maxRetries times with exponential backoff.
// Only retries on retryable errors (5xx, network). Stops immediately on 4xx.
// Every attempt is recorded in the delivery ledger, including the next
// processing time for retryable failures.
// Returns true if delivery succeeded (2xx response).
func (d *Dispatcher) deliverWithRetry(execution *store.Execution, payload []byte, priorAttempts int) bool {
	var customHeaders map[string]string
	if len(execution.CallbackHeaders) > 0 {
		if err := json.Unmarshal(execution.CallbackHeaders, &customHeaders); err != nil {
			log.Printf("[webhook] failed to parse callback headers for execution %s: %v", execution.ID, err)
		}
	}

	attempts := priorAttempts

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			backoff := retryBackoffs[attempt-1]
			log.Printf("[webhook] retry %d/%d for execution %s in %v", attempt, maxRetries, execution.ID, backoff)
			time.Sleep(backoff)
		}

		attempts++
		err := d.doPost(*execution.CallbackURL, payload, customHeaders)
		now := time.Now().UTC()

		if err == nil {
			d.deliveryAttempts.Add(context.Background(), 1,
				otelmetric.WithAttributes(attribute.String("status", "success"), attribute.Int("attempt", attempts)))
			log.Printf("[webhook] delivered callback for execution %s", execution.ID)
			d.recordAttempt(execution.ID, store.CallbackAttempt{
				Status:        store.CallbackStatusDelivered,
				Attempts:      attempts,
				LastAttemptAt: now,
				DeliveredAt:   &now,
			})
			return true
		}

		d.deliveryAttempts.Add(context.Background(), 1,
			otelmetric.WithAttributes(attribute.String("status", "error"), attribute.Int("attempt", attempts)))
		log.Printf("[webhook] attempt %d failed for execution %s: %v", attempts, execution.ID, err)

		// Determine whether another attempt will follow and when.
		retryable := true
		var de *deliveryError
		if errors.As(err, &de) {
			retryable = de.Retryable
		}

		nextStatus := store.CallbackStatusFailed
		var nextAttemptAt *time.Time
		errMsg := err.Error()

		if retryable && attempt < maxRetries {
			next := now.Add(retryBackoffs[attempt])
			nextAttemptAt = &next
			nextStatus = store.CallbackStatusPending
		}

		d.recordAttempt(execution.ID, store.CallbackAttempt{
			Status:        nextStatus,
			Attempts:      attempts,
			NextAttemptAt: nextAttemptAt,
			LastAttemptAt: now,
			LastError:     &errMsg,
		})

		// If the error is not retryable (e.g. 4xx), stop immediately.
		if !retryable {
			log.Printf("[webhook] non-retryable error for execution %s (HTTP %d), giving up", execution.ID, de.StatusCode)
			break
		}
	}

	log.Printf("[webhook] exhausted retries for execution %s, marking as FAILED", execution.ID)
	return false
}

func (d *Dispatcher) recordAttempt(executionID uuid.UUID, attempt store.CallbackAttempt) {
	if err := d.store.RecordCallbackAttempt(context.Background(), executionID, attempt); err != nil {
		log.Printf("[webhook] failed to record callback attempt for execution %s: %v", executionID, err)
	}
}

// doPost sends a single HTTP POST and returns nil on 2xx, error otherwise.
// Returns a *deliveryError with Retryable=true for 5xx and network errors,
// and Retryable=false for 4xx client errors.
func (d *Dispatcher) doPost(url string, payload []byte, headers map[string]string) error {
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("creating request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "jobplane-webhook/1.0")

	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := d.client.Do(req)
	if err != nil {
		// Network errors are always retryable
		return &deliveryError{Message: fmt.Sprintf("sending request: %v", err), Retryable: true}
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body) // drain body to reuse connection

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	retryable := resp.StatusCode >= 500 || resp.StatusCode == 429
	return &deliveryError{
		StatusCode: resp.StatusCode,
		Message:    fmt.Sprintf("non-2xx response: %d", resp.StatusCode),
		Retryable:  retryable,
	}
}
