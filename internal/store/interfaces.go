package store

import (
	"context"
	"database/sql"

	"github.com/google/uuid"
)

// DBTransaction defines the methods shared by *sql.DB and *sql.Tx
// This allows us to pass either a connection pool or an active transaction to the repository methods.
type DBTransaction interface {
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row
}

type Tx interface {
	DBTransaction
	Commit() error
	Rollback() error
}

// TenantStore handles retrieving tenant information for authentication.
type TenantStore interface {
	// CreateTenant inserts a new tenant to the database
	CreateTenant(ctx context.Context, tenant *Tenant, hashedKey string) error

	// GetTenantByID returns a tenant by its ID.
	GetTenantByID(ctx context.Context, id uuid.UUID) (*Tenant, error)

	// GetTenantByAPIKeyHash returns a tenant by its API key hash.
	GetTenantByAPIKeyHash(ctx context.Context, hash string) (*Tenant, error)

	// UpdateTenant updates an existing tenant.
	UpdateTenant(ctx context.Context, tenant *Tenant) error
}

// JobStore handles the persistence of Job definitions and Execution history.
type JobStore interface {
	// CreateJob inserts a new job definition to the database
	CreateJob(ctx context.Context, tx DBTransaction, job *Job) error

	// GetJobByID returns a job by its ID.
	GetJobByID(ctx context.Context, id uuid.UUID) (*Job, error)

	// CreateExecution inserts the initial state of a new execution to the database.
	CreateExecution(ctx context.Context, tx DBTransaction, execution *Execution) error

	// GetExecutionByID returns an execution by its ID.
	GetExecutionByID(ctx context.Context, id uuid.UUID) (*Execution, error)

	// UpdateCallbackStatus updates the callback status of an execution.
	UpdateCallbackStatus(ctx context.Context, executionID uuid.UUID, status string) error

	// AddLogEntry inserts a chunk of logs for an execution.
	AddLogEntry(ctx context.Context, executionID uuid.UUID, content string) error

	// GetExecutionLogs retrieves all logs for an execution, ordered by time.
	GetExecutionLogs(ctx context.Context, executionID uuid.UUID, afterID int64, limit int) ([]LogEntry, error)

	// ListDLQ lists the DLQ entries for a tenant.
	ListDLQ(ctx context.Context, tenantID uuid.UUID, limit, offset int) ([]DLQEntry, error)

	// RetryFromDLQ retries an execution from the DLQ.
	RetryFromDLQ(ctx context.Context, executionID uuid.UUID) (newExecutionID uuid.UUID, err error)
}

// CallbackDeliveryStore records callback deliveries and their next processing
// time. A delivery is keyed by its execution id so delivery state and execution
// state can always be looked up by the same identity.
type CallbackDeliveryStore interface {
	// EnsureCallbackDelivery records a delivery item for an execution.
	// It is idempotent: calling it again for the same execution is a no-op, so it
	// may be used by the request path as well as by retries/backfills.
	// Executions without a callback target must not produce a delivery item.
	EnsureCallbackDelivery(ctx context.Context, tx DBTransaction, delivery *CallbackDelivery) error

	// GetCallbackDeliveryByExecutionID returns the delivery item for an
	// execution, or sql.ErrNoRows if none exists.
	GetCallbackDeliveryByExecutionID(ctx context.Context, executionID uuid.UUID) (*CallbackDelivery, error)

	// RecordCallbackAttempt persists the outcome of one delivery attempt
	// (including the next processing time) and keeps the execution's
	// callback_status in sync for backwards compatibility.
	RecordCallbackAttempt(ctx context.Context, executionID uuid.UUID, attempt CallbackAttempt) error
}
