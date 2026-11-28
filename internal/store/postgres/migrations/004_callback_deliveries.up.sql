-- Callback Deliveries (outbox for execution callbacks)
--
-- Before this migration the callback lifecycle lived implicitly on the
-- executions row (callback_status). That made it impossible to record when a
-- delivery was attempted or when it should be processed next. This migration
-- introduces one durable delivery item per execution that has a callback
-- target, so the dispatcher can record every delivery and its next processing
-- time.
--
-- The backfill is deliberately additive: executions are not modified, so the
-- original execution result and status remain queryable by the same execution
-- id before and after the upgrade.

CREATE TABLE IF NOT EXISTS callback_deliveries (
    id BIGSERIAL PRIMARY KEY,
    -- One delivery item per execution. This is both the identity used to
    -- correlate a delivery back to its execution and the idempotency key used
    -- by the backfill (and by ON CONFLICT in the application path).
    execution_id UUID NOT NULL UNIQUE REFERENCES executions(id),
    tenant_id UUID REFERENCES tenants(id),
    callback_url TEXT NOT NULL,
    callback_headers JSONB,
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'DELIVERED', 'FAILED')),
    attempts INT NOT NULL DEFAULT 0,
    -- When a pending delivery should next be processed. NULL once the delivery
    -- reaches a terminal state (DELIVERED / FAILED).
    next_attempt_at TIMESTAMP,
    last_attempt_at TIMESTAMP,
    delivered_at TIMESTAMP,
    last_error TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Partial index used to find pending work ordered by due time.
CREATE INDEX IF NOT EXISTS idx_callback_deliveries_due
    ON callback_deliveries (next_attempt_at, id)
    WHERE status = 'PENDING';

-- Tenant-scoped listing / isolation.
CREATE INDEX IF NOT EXISTS idx_callback_deliveries_tenant
    ON callback_deliveries (tenant_id, created_at DESC);

-- Backfill existing executions that actually have a callback target.
--
-- Semantics:
--   * DELIVERED -> DELIVERED, never re-queued (next_attempt_at stays NULL and
--     the runtime guard in the dispatcher refuses to resend terminal rows).
--   * FAILED    -> FAILED, original meaning preserved (terminal, not retried),
--     and still queryable by execution id.
--   * PENDING (or a pre-003 row with a target but no recorded state) ->
--     PENDING and due for processing. The claim path only hands it to the
--     dispatcher once the execution itself is terminal.
--   * No callback target (NULL or empty callback_url) -> no delivery item.
--
-- ON CONFLICT makes the backfill re-runnable without creating duplicates.
INSERT INTO callback_deliveries (
    execution_id,
    tenant_id,
    callback_url,
    callback_headers,
    status,
    attempts,
    next_attempt_at,
    last_attempt_at,
    delivered_at,
    last_error,
    created_at,
    updated_at
)
SELECT
    e.id,
    e.tenant_id,
    e.callback_url,
    e.callback_headers,
    CASE
        WHEN e.callback_status = 'DELIVERED' THEN 'DELIVERED'
        WHEN e.callback_status = 'FAILED' THEN 'FAILED'
        ELSE 'PENDING'
    END,
    0,
    CASE
        WHEN e.callback_status IN ('DELIVERED', 'FAILED') THEN NULL
        ELSE COALESCE(e.finished_at, e.created_at, NOW())
    END,
    NULL,
    CASE
        WHEN e.callback_status = 'DELIVERED' THEN COALESCE(e.finished_at, e.created_at, NOW())
        ELSE NULL
    END,
    NULL,
    COALESCE(e.created_at, NOW()),
    NOW()
FROM executions e
WHERE e.callback_url IS NOT NULL
  AND btrim(e.callback_url) <> ''
ON CONFLICT (execution_id) DO NOTHING;
