BEGIN;

-- ============================================================
-- ACCOUNT STATUS AUDIT
-- ============================================================

CREATE TABLE public.account_status_audit (
    operation_id     uuid        PRIMARY KEY
        REFERENCES public.ledger_operations(id),

    actor_id         uuid        NOT NULL,

    account_id       uuid        NOT NULL
        REFERENCES public.accounts(id),

    previous_status  text        NOT NULL,
    new_status       text        NOT NULL,

    previous_version bigint      NOT NULL,
    new_version      bigint      NOT NULL,

    changed_at       timestamptz NOT NULL,

    CONSTRAINT account_status_audit_statuses
        CHECK (
            previous_status IN ('ACTIVE', 'BLOCKED')
            AND new_status IN ('ACTIVE', 'BLOCKED')
        ),

    CONSTRAINT account_status_audit_versions
        CHECK (
            previous_version >= 0
            AND new_version >= 0
        ),

    CONSTRAINT account_status_audit_transition
        CHECK (
            (
                previous_status = new_status
                AND previous_version = new_version
            )
            OR (
                previous_status <> new_status
                AND new_version::numeric =
                    previous_version::numeric + 1
            )
        ),

    CONSTRAINT account_status_audit_timestamp
        CHECK (isfinite(changed_at))
);

CREATE INDEX account_status_audit_account_idx
    ON public.account_status_audit (
        account_id,
        changed_at DESC,
        operation_id
    );

CREATE TRIGGER account_status_audit_no_mutation
    BEFORE UPDATE OR DELETE
    ON public.account_status_audit
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_deny_mutation();

CREATE TRIGGER account_status_audit_no_truncate
    BEFORE TRUNCATE
    ON public.account_status_audit
    FOR EACH STATEMENT
    EXECUTE FUNCTION public.ledger_deny_mutation();


-- Validate that the audit belongs to a successful
-- administrative operation.
CREATE FUNCTION public.ledger_assert_status_audit()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM public.ledger_operations
        WHERE id = NEW.operation_id
          AND actor_id = NEW.actor_id
          AND kind = 'SET_ACCOUNT_STATUS'
          AND outcome = 'SUCCEEDED'
    ) THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'status audit has no successful operation';
    END IF;

    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER account_status_audit_at_commit
    AFTER INSERT
    ON public.account_status_audit
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_assert_status_audit();


-- ============================================================
-- ACTIVE OUTBOX OPTIMIZATION
-- ============================================================

ALTER TABLE public.outbox_events
    ADD COLUMN completed_at timestamptz;

-- Backfill existing completed events.
UPDATE public.outbox_events AS e
SET
    completed_at = clock_timestamp(),
    lease_until = NULL
WHERE NOT EXISTS (
    SELECT 1
    FROM public.outbox_deliveries AS d
    WHERE d.event_id = e.event_id
      AND d.state = 'PENDING'
);

ALTER TABLE public.outbox_events
    ADD CONSTRAINT outbox_completion_valid
    CHECK (
        completed_at IS NULL
        OR (
            isfinite(completed_at)
            AND lease_until IS NULL
        )
    );


CREATE FUNCTION public.ledger_guard_outbox_completion()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.completed_at IS NOT NULL THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = 'new outbox event cannot be completed';
        END IF;

        RETURN NEW;
    END IF;

    IF OLD.completed_at IS NOT NULL
       AND NEW.completed_at IS DISTINCT FROM OLD.completed_at
    THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'outbox completion is immutable';
    END IF;

    IF NEW.completed_at IS NOT NULL
       AND EXISTS (
           SELECT 1
           FROM public.outbox_deliveries
           WHERE event_id = NEW.event_id
             AND state = 'PENDING'
       )
    THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'outbox event has pending deliveries';
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER outbox_guard_completion
    BEFORE INSERT OR UPDATE OF completed_at
    ON public.outbox_events
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_guard_outbox_completion();


CREATE INDEX outbox_events_active_due_idx
    ON public.outbox_events (
        next_publish_at,
        event_id
    )
    WHERE completed_at IS NULL;

DROP INDEX public.outbox_events_due_idx;

COMMIT;