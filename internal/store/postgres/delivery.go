package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"jobplane/internal/store"

	"github.com/google/uuid"
)

// EnsureCallbackDelivery records a delivery item for an execution and is a
// no-op if one already exists (keyed by execution_id). Executions without a
// callback target do not produce a delivery item.
func (s *Store) EnsureCallbackDelivery(ctx context.Context, tx store.DBTransaction, delivery *store.CallbackDelivery) error {
	if delivery == nil || delivery.CallbackURL == "" {
		return nil
	}

	executor := s.getExecutor(tx)

	status := delivery.Status
	if status == "" {
		status = store.CallbackStatusPending
	}

	var nextAttemptAt interface{}
	if delivery.NextAttemptAt != nil {
		nextAttemptAt = *delivery.NextAttemptAt
	}

	query := `
		INSERT INTO callback_deliveries (
			execution_id, tenant_id, callback_url, callback_headers,
			status, attempts, next_attempt_at, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, COALESCE($8, NOW()), COALESCE($8, NOW()))
		ON CONFLICT (execution_id) DO NOTHING
	`

	var createdAt interface{}
	if !delivery.CreatedAt.IsZero() {
		createdAt = delivery.CreatedAt
	}

	_, err := executor.ExecContext(ctx, query,
		delivery.ExecutionID,
		delivery.TenantID,
		delivery.CallbackURL,
		delivery.CallbackHeaders,
		status,
		delivery.Attempts,
		nextAttemptAt,
		createdAt,
	)
	if err != nil {
		return fmt.Errorf("failed to ensure callback delivery for execution %s: %w", delivery.ExecutionID, err)
	}

	return nil
}

// GetCallbackDeliveryByExecutionID returns the delivery item for an execution.
func (s *Store) GetCallbackDeliveryByExecutionID(ctx context.Context, executionID uuid.UUID) (*store.CallbackDelivery, error) {
	query := `
		SELECT id, execution_id, tenant_id, callback_url, callback_headers,
		       status, attempts, next_attempt_at, last_attempt_at, delivered_at,
		       last_error, created_at, updated_at
		FROM callback_deliveries
		WHERE execution_id = $1
	`

	var d store.CallbackDelivery
	var headers []byte
	var lastErr sql.NullString

	err := s.db.QueryRowContext(ctx, query, executionID).Scan(
		&d.ID, &d.ExecutionID, &d.TenantID, &d.CallbackURL, &headers,
		&d.Status, &d.Attempts, &d.NextAttemptAt, &d.LastAttemptAt, &d.DeliveredAt,
		&lastErr, &d.CreatedAt, &d.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	if len(headers) > 0 {
		d.CallbackHeaders = json.RawMessage(headers)
	}
	if lastErr.Valid {
		d.LastError = &lastErr.String
	}

	return &d, nil
}

// RecordCallbackAttempt persists the outcome of one delivery attempt and keeps
// the execution's callback_status in sync for backwards compatibility.
func (s *Store) RecordCallbackAttempt(ctx context.Context, executionID uuid.UUID, attempt store.CallbackAttempt) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var nextAttemptAt interface{}
	if attempt.NextAttemptAt != nil {
		nextAttemptAt = *attempt.NextAttemptAt
	}
	var deliveredAt interface{}
	if attempt.DeliveredAt != nil {
		deliveredAt = *attempt.DeliveredAt
	}
	var lastErr interface{}
	if attempt.LastError != nil {
		lastErr = *attempt.LastError
	}

	updateDelivery := `
		UPDATE callback_deliveries
		SET status = $2,
		    attempts = $3,
		    next_attempt_at = $4,
		    last_attempt_at = $5,
		    delivered_at = $6,
		    last_error = $7,
		    updated_at = NOW()
		WHERE execution_id = $1
	`

	res, err := tx.ExecContext(ctx, updateDelivery,
		executionID, attempt.Status, attempt.Attempts, nextAttemptAt,
		attempt.LastAttemptAt, deliveredAt, lastErr,
	)
	if err != nil {
		return fmt.Errorf("failed to record callback attempt for execution %s: %w", executionID, err)
	}

	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return fmt.Errorf("callback delivery for execution %s: %w", executionID, sql.ErrNoRows)
	}

	// Keep the legacy execution column consistent with the delivery ledger.
	if _, err := tx.ExecContext(ctx,
		`UPDATE executions SET callback_status = $1 WHERE id = $2`,
		attempt.Status, executionID,
	); err != nil {
		return fmt.Errorf("failed to sync callback status for execution %s: %w", executionID, err)
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	return nil
}

// Compile-time assertion that Store satisfies the delivery store contract.
var _ store.CallbackDeliveryStore = (*Store)(nil)

// ListDueCallbackExecutions returns executions that have a PENDING callback
// delivery which is due now and whose execution has reached a terminal state.
//
// A delivery whose execution is still running is intentionally excluded: it
// will be triggered by the normal result-submission path when the execution
// finishes. This query is the recovery path for deliveries that were pending
// across an upgrade or a controller crash.
func (s *Store) ListDueCallbackExecutions(ctx context.Context, limit int) ([]uuid.UUID, error) {
	if limit <= 0 {
		limit = 100
	}

	query := `
		SELECT cd.execution_id
		FROM callback_deliveries cd
		JOIN executions e ON e.id = cd.execution_id
		WHERE cd.status = $1
		  AND cd.next_attempt_at IS NOT NULL
		  AND cd.next_attempt_at <= NOW()
		  AND e.status IN ($2, $3, $4)
		ORDER BY cd.next_attempt_at ASC, cd.id ASC
		LIMIT $5
	`

	rows, err := s.db.QueryContext(ctx, query,
		store.CallbackStatusPending,
		store.ExecutionStatusCompleted,
		store.ExecutionStatusFailed,
		store.ExecutionStatusCancelled,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to list due callback deliveries: %w", err)
	}
	defer rows.Close()

	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
