package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"jobplane/internal/store"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
)

func TestEnsureCallbackDelivery_Success(t *testing.T) {
	s, mock := newMockStore(t)
	defer s.db.Close()

	ctx := context.Background()
	next := time.Now().UTC()
	delivery := &store.CallbackDelivery{
		ExecutionID:     uuid.New(),
		TenantID:        uuid.New(),
		CallbackURL:     "https://hooks.example.com/jobs",
		CallbackHeaders: json.RawMessage(`{"X-Key":"v"}`),
		Status:          store.CallbackStatusPending,
		NextAttemptAt:   &next,
		CreatedAt:       time.Now().UTC(),
	}

	mock.ExpectExec(`INSERT INTO callback_deliveries`).
		WithArgs(
			delivery.ExecutionID, delivery.TenantID, delivery.CallbackURL,
			delivery.CallbackHeaders, store.CallbackStatusPending, 0, next, delivery.CreatedAt,
		).
		WillReturnResult(sqlmock.NewResult(1, 1))

	if err := s.EnsureCallbackDelivery(ctx, nil, delivery); err != nil {
		t.Fatalf("EnsureCallbackDelivery failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestEnsureCallbackDelivery_NoTarget(t *testing.T) {
	s, mock := newMockStore(t)
	defer s.db.Close()

	// No callback URL -> must not touch the database.
	delivery := &store.CallbackDelivery{
		ExecutionID: uuid.New(),
		TenantID:    uuid.New(),
	}
	if err := s.EnsureCallbackDelivery(context.Background(), nil, delivery); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("expected no DB calls, got: %v", err)
	}
}

func TestEnsureCallbackDelivery_Nil(t *testing.T) {
	s, mock := newMockStore(t)
	defer s.db.Close()

	if err := s.EnsureCallbackDelivery(context.Background(), nil, nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("expected no DB calls, got: %v", err)
	}
}

func TestGetCallbackDeliveryByExecutionID_Success(t *testing.T) {
	s, mock := newMockStore(t)
	defer s.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	deliveryID := int64(7)
	now := time.Now().UTC()
	lastErr := "connection refused"

	mock.ExpectQuery(`SELECT id, execution_id, tenant_id, callback_url, callback_headers`).
		WithArgs(executionID).
		WillReturnRows(sqlmock.NewRows([]string{
			"id", "execution_id", "tenant_id", "callback_url", "callback_headers",
			"status", "attempts", "next_attempt_at", "last_attempt_at", "delivered_at",
			"last_error", "created_at", "updated_at",
		}).AddRow(
			deliveryID, executionID, uuid.New(), "https://hooks.example.com", []byte(`{"A":"b"}`),
			store.CallbackStatusPending, 2, now, now, nil,
			lastErr, now, now,
		))

	d, err := s.GetCallbackDeliveryByExecutionID(ctx, executionID)
	if err != nil {
		t.Fatalf("GetCallbackDeliveryByExecutionID failed: %v", err)
	}
	if d.ID != deliveryID || d.ExecutionID != executionID {
		t.Errorf("unexpected ids: %+v", d)
	}
	if d.Status != store.CallbackStatusPending || d.Attempts != 2 {
		t.Errorf("unexpected state: %+v", d)
	}
	if d.LastError == nil || *d.LastError != lastErr {
		t.Errorf("unexpected last error: %v", d.LastError)
	}
	if string(d.CallbackHeaders) != `{"A":"b"}` {
		t.Errorf("unexpected headers: %s", d.CallbackHeaders)
	}
	if d.NextAttemptAt == nil {
		t.Error("expected next attempt at to be set")
	}
}

func TestGetCallbackDeliveryByExecutionID_NotFound(t *testing.T) {
	s, mock := newMockStore(t)
	defer s.db.Close()

	executionID := uuid.New()
	mock.ExpectQuery(`SELECT id, execution_id, tenant_id, callback_url, callback_headers`).
		WithArgs(executionID).
		WillReturnError(sql.ErrNoRows)

	_, err := s.GetCallbackDeliveryByExecutionID(context.Background(), executionID)
	if err != sql.ErrNoRows {
		t.Errorf("expected sql.ErrNoRows, got %v", err)
	}
}

func TestRecordCallbackAttempt_Success(t *testing.T) {
	s, mock := newMockStore(t)
	defer s.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	now := time.Now().UTC()
	next := now.Add(5 * time.Second)
	errMsg := "server error"

	mock.ExpectBegin()
	mock.ExpectExec(`UPDATE callback_deliveries`).
		WithArgs(executionID, store.CallbackStatusPending, 1, next, now, nil, errMsg).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE executions SET callback_status = \$1 WHERE id = \$2`).
		WithArgs(store.CallbackStatusPending, executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	err := s.RecordCallbackAttempt(ctx, executionID, store.CallbackAttempt{
		Status:        store.CallbackStatusPending,
		Attempts:      1,
		NextAttemptAt: &next,
		LastAttemptAt: now,
		LastError:     &errMsg,
	})
	if err != nil {
		t.Fatalf("RecordCallbackAttempt failed: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestRecordCallbackAttempt_Delivered(t *testing.T) {
	s, mock := newMockStore(t)
	defer s.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	now := time.Now().UTC()

	mock.ExpectBegin()
	mock.ExpectExec(`UPDATE callback_deliveries`).
		WithArgs(executionID, store.CallbackStatusDelivered, 2, nil, now, now, nil).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE executions SET callback_status = \$1 WHERE id = \$2`).
		WithArgs(store.CallbackStatusDelivered, executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	err := s.RecordCallbackAttempt(ctx, executionID, store.CallbackAttempt{
		Status:        store.CallbackStatusDelivered,
		Attempts:      2,
		LastAttemptAt: now,
		DeliveredAt:   &now,
	})
	if err != nil {
		t.Fatalf("RecordCallbackAttempt failed: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestRecordCallbackAttempt_NoDeliveryRow(t *testing.T) {
	s, mock := newMockStore(t)
	defer s.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	now := time.Now().UTC()

	mock.ExpectBegin()
	mock.ExpectExec(`UPDATE callback_deliveries`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()

	err := s.RecordCallbackAttempt(ctx, executionID, store.CallbackAttempt{
		Status:        store.CallbackStatusDelivered,
		Attempts:      1,
		LastAttemptAt: now,
	})
	if err == nil {
		t.Fatal("expected error when delivery row is missing")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestListDueCallbackExecutions_Success(t *testing.T) {
	s, mock := newMockStore(t)
	defer s.db.Close()

	ctx := context.Background()
	id1, id2 := uuid.New(), uuid.New()

	mock.ExpectQuery(`SELECT cd.execution_id`).
		WithArgs(
			store.CallbackStatusPending,
			store.ExecutionStatusCompleted,
			store.ExecutionStatusFailed,
			store.ExecutionStatusCancelled,
			100,
		).
		WillReturnRows(sqlmock.NewRows([]string{"execution_id"}).AddRow(id1).AddRow(id2))

	ids, err := s.ListDueCallbackExecutions(ctx, 100)
	if err != nil {
		t.Fatalf("ListDueCallbackExecutions failed: %v", err)
	}
	if len(ids) != 2 || ids[0] != id1 || ids[1] != id2 {
		t.Errorf("unexpected ids: %v", ids)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestListDueCallbackExecutions_DefaultLimit(t *testing.T) {
	s, mock := newMockStore(t)
	defer s.db.Close()

	mock.ExpectQuery(`SELECT cd.execution_id`).
		WithArgs(
			store.CallbackStatusPending,
			store.ExecutionStatusCompleted,
			store.ExecutionStatusFailed,
			store.ExecutionStatusCancelled,
			100,
		).
		WillReturnRows(sqlmock.NewRows([]string{"execution_id"}))

	ids, err := s.ListDueCallbackExecutions(context.Background(), 0)
	if err != nil {
		t.Fatalf("ListDueCallbackExecutions failed: %v", err)
	}
	if len(ids) != 0 {
		t.Errorf("expected 0 ids, got %d", len(ids))
	}
}
