// Package store contains the database layer for jobplane.
package store

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Tenant represents a customer or team using the platform.
// All operations must be scoped by TenantID.
type Tenant struct {
	ID                      uuid.UUID
	Name                    string
	RateLimit               int
	RateLimitBurst          int
	MaxConcurrentExecutions int // 0 = unlimited
	CallbackURL             *string
	CallbackHeaders         json.RawMessage
	CreatedAt               time.Time
}

// Job represents a job definition submitted by a tenant.
type Job struct {
	ID              uuid.UUID
	TenantID        uuid.UUID
	Name            string
	Image           string // Container image to run
	Command         []string
	DefaultTimeout  int
	Priority        int
	CallbackURL     *string
	CallbackHeaders json.RawMessage
	CreatedAt       time.Time
}

// Execution represents a single execution attempt of a job.
// It tracks the lifecycle state (Pending -> Running -> Succeeded/Failed/Cancelled).
type Execution struct {
	ID              uuid.UUID
	JobID           uuid.UUID
	TenantID        uuid.UUID
	Status          ExecutionStatus
	Priority        int
	Attempt         int
	ExitCode        *int
	ErrorMessage    *string
	RetriedFrom     *uuid.UUID
	CallbackURL     *string
	CallbackHeaders json.RawMessage
	CallbackStatus  *string
	Result          json.RawMessage
	ScheduledAt     *time.Time
	CreatedAt       time.Time
	StartedAt       *time.Time
	CompletedAt     *time.Time
}

type LogEntry struct {
	ID          int64
	ExecutionID uuid.UUID
	Content     string
	CreatedAt   time.Time
}

type DLQEntry struct {
	ID           int64
	ExecutionID  uuid.UUID
	TenantID     uuid.UUID
	JobID        string
	JobName      string
	Priority     int
	Payload      []byte
	ErrorMessage *string
	Attempts     int
	FailedAt     *time.Time
}

// ExecutionStatus represents the state of an execution.
type ExecutionStatus string

const (
	ExecutionStatusPending   ExecutionStatus = "PENDING"
	ExecutionStatusScheduled ExecutionStatus = "SCHEDULED"
	ExecutionStatusRunning   ExecutionStatus = "RUNNING"
	ExecutionStatusCompleted ExecutionStatus = "SUCCEEDED"
	ExecutionStatusFailed    ExecutionStatus = "FAILED"
	ExecutionStatusCancelled ExecutionStatus = "CANCELLED"
)

const (
	CallbackStatusPending   = "PENDING"
	CallbackStatusDelivered = "DELIVERED"
	CallbackStatusFailed    = "FAILED"
)

// CallbackDelivery is the durable record of a single callback delivery item.
// A delivery is keyed one-to-one by ExecutionID, so callers can always look up
// the delivery state (and its next processing time) by the same identity they
// use to look up the execution.
type CallbackDelivery struct {
	ID              int64
	ExecutionID     uuid.UUID
	TenantID        uuid.UUID
	CallbackURL     string
	CallbackHeaders json.RawMessage
	Status          string
	Attempts        int
	// NextAttemptAt is when a PENDING delivery should next be processed.
	// It is NULL once the delivery reaches a terminal state.
	NextAttemptAt *time.Time
	LastAttemptAt *time.Time
	DeliveredAt   *time.Time
	LastError     *string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// CallbackAttempt describes the outcome of one delivery attempt (or the
// scheduling of the next one) and is persisted to callback_deliveries.
type CallbackAttempt struct {
	Status        string
	Attempts      int
	NextAttemptAt *time.Time
	LastAttemptAt time.Time
	DeliveredAt   *time.Time
	LastError     *string
}
