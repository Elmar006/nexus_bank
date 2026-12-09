BEGIN;

-- Require an explicit backfill for historical transactions.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM public.journal_transactions
    ) THEN
        RAISE EXCEPTION
            'apply initial migrations before financial writes; historical journals require a backfill';
    END IF;
END;
$$;


-- ============================================================
-- DURABLE EVENT STORAGE
-- ============================================================

CREATE TABLE public.outbox_events (
    event_id           uuid        PRIMARY KEY,

    journal_id         uuid        NOT NULL
        REFERENCES public.journal_transactions(id),

    event_type         text        NOT NULL DEFAULT 'ledger.posted.v1',
    schema_version     integer     NOT NULL DEFAULT 1,
    payload            jsonb       NOT NULL,
    created_at         timestamptz NOT NULL DEFAULT transaction_timestamp(),
    next_publish_at    timestamptz NOT NULL DEFAULT transaction_timestamp(),
    lease_until        timestamptz,
    lease_token        bigint      NOT NULL DEFAULT 0,
    publish_attempts   bigint      NOT NULL DEFAULT 0,
    last_publish_error text,

    CONSTRAINT outbox_events_nonzero_id
        CHECK (
            event_id <> '00000000-0000-0000-0000-000000000000'::uuid
        ),

    CONSTRAINT outbox_events_journal_uq
        UNIQUE (journal_id),

    CONSTRAINT outbox_events_contract
        CHECK (
            event_type = 'ledger.posted.v1'
            AND schema_version = 1
        ),

    CONSTRAINT outbox_events_payload
        CHECK (
            jsonb_typeof(payload) = 'object'
        ),

    CONSTRAINT outbox_events_counters
        CHECK (
            lease_token >= 0
            AND publish_attempts >= 0
        ),

    CONSTRAINT outbox_events_lease
        CHECK (
            lease_until IS NULL
            OR (
                isfinite(lease_until)
                AND lease_token > 0
            )
        ),

    CONSTRAINT outbox_events_timestamps
        CHECK (
            isfinite(created_at)
            AND isfinite(next_publish_at)
        ),

    CONSTRAINT outbox_events_error_length
        CHECK (
            last_publish_error IS NULL
            OR octet_length(last_publish_error) <= 4096
        )
);


-- ============================================================
-- DURABLE CONSUMER ACKNOWLEDGMENTS
-- ============================================================

CREATE TABLE public.outbox_deliveries (
    event_id       uuid        NOT NULL
        REFERENCES public.outbox_events(event_id),

    consumer_name  text        NOT NULL,
    state          text        NOT NULL DEFAULT 'PENDING',
    acked_at       timestamptz,
    last_error     text,
    quarantined_at timestamptz,

    CONSTRAINT outbox_deliveries_pk
        PRIMARY KEY (event_id, consumer_name),

    CONSTRAINT outbox_deliveries_consumer
        CHECK (
            consumer_name IN (
                'statement-v1',
                'notification-v1'
            )
        ),

    CONSTRAINT outbox_deliveries_state
        CHECK (
            state IN ('PENDING', 'ACKED')
        ),

    CONSTRAINT outbox_deliveries_ack
        CHECK (
            (
                state = 'PENDING'
                AND acked_at IS NULL
            )
            OR (
                state = 'ACKED'
                AND acked_at IS NOT NULL
                AND isfinite(acked_at)
                AND last_error IS NULL
                AND quarantined_at IS NULL
            )
        ),

    CONSTRAINT outbox_deliveries_quarantine
        CHECK (
            quarantined_at IS NULL
            OR isfinite(quarantined_at)
        ),

    CONSTRAINT outbox_deliveries_error_length
        CHECK (
            last_error IS NULL
            OR octet_length(last_error) <= 4096
        )
);


-- ============================================================
-- QUEUE INDEXES
-- ============================================================

CREATE INDEX outbox_events_due_idx
    ON public.outbox_events (
        next_publish_at,
        event_id
    );

CREATE INDEX outbox_deliveries_pending_idx
    ON public.outbox_deliveries (event_id)
    WHERE state = 'PENDING';


-- ============================================================
-- EVENT IMMUTABILITY AND FENCING TOKEN VALIDATION
-- ============================================================

CREATE FUNCTION public.ledger_guard_outbox_event()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
DECLARE
    op_outcome text;
BEGIN
    IF TG_OP = 'INSERT' THEN

        SELECT op.outcome
        INTO STRICT op_outcome
        FROM public.journal_transactions j
        JOIN public.ledger_operations op
            ON op.id = j.operation_id
        WHERE j.id = NEW.journal_id;

        IF op_outcome <> 'PENDING'
           OR NEW.lease_token <> 0
           OR NEW.publish_attempts <> 0
           OR NEW.lease_until IS NOT NULL
           OR NEW.last_publish_error IS NOT NULL
        THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = 'new outbox event must be unclaimed and belong to reserved operation';
        END IF;

        RETURN NEW;
    END IF;

    -- Event identity and business payload are immutable.
    IF ROW(
        NEW.event_id,
        NEW.journal_id,
        NEW.event_type,
        NEW.schema_version,
        NEW.payload,
        NEW.created_at
    ) IS DISTINCT FROM ROW(
        OLD.event_id,
        OLD.journal_id,
        OLD.event_type,
        OLD.schema_version,
        OLD.payload,
        OLD.created_at
    ) THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'outbox event identity and payload are immutable';
    END IF;

    -- Every new claim requires a monotonic fencing token.
    IF NEW.lease_token IS DISTINCT FROM OLD.lease_token THEN

        IF NEW.lease_token::numeric <>
               OLD.lease_token::numeric + 1
           OR NEW.publish_attempts::numeric <>
               OLD.publish_attempts::numeric + 1
           OR NEW.lease_until IS NULL
        THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = 'invalid outbox claim transition';
        END IF;

    ELSIF NEW.publish_attempts IS DISTINCT FROM OLD.publish_attempts THEN

        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'publish_attempts requires a new fencing token';

    END IF;

    RETURN NEW;
END;
$$;


CREATE TRIGGER outbox_events_guard_write
    BEFORE INSERT OR UPDATE
    ON public.outbox_events
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_guard_outbox_event();

CREATE TRIGGER outbox_events_no_delete
    BEFORE DELETE
    ON public.outbox_events
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_deny_mutation();

CREATE TRIGGER outbox_events_no_truncate
    BEFORE TRUNCATE
    ON public.outbox_events
    FOR EACH STATEMENT
    EXECUTE FUNCTION public.ledger_deny_mutation();


-- ============================================================
-- DELIVERY STATE MACHINE
-- ============================================================

CREATE FUNCTION public.ledger_guard_delivery()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN

        IF NEW.state <> 'PENDING'
           OR NEW.acked_at IS NOT NULL
           OR NEW.last_error IS NOT NULL
           OR NEW.quarantined_at IS NOT NULL
        THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = 'new delivery must be PENDING';
        END IF;

        RETURN NEW;
    END IF;

    IF ROW(
        NEW.event_id,
        NEW.consumer_name
    ) IS DISTINCT FROM ROW(
        OLD.event_id,
        OLD.consumer_name
    )
    OR (
        OLD.state = 'ACKED'
        AND NEW IS DISTINCT FROM OLD
    )
    THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'delivery identity and acknowledged result are immutable';
    END IF;

    RETURN NEW;
END;
$$;


CREATE TRIGGER outbox_deliveries_guard_write
    BEFORE INSERT OR UPDATE
    ON public.outbox_deliveries
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_guard_delivery();

CREATE TRIGGER outbox_deliveries_no_delete
    BEFORE DELETE
    ON public.outbox_deliveries
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_deny_mutation();

CREATE TRIGGER outbox_deliveries_no_truncate
    BEFORE TRUNCATE
    ON public.outbox_deliveries
    FOR EACH STATEMENT
    EXECUTE FUNCTION public.ledger_deny_mutation();


-- ============================================================
-- TRANSACTIONAL OUTBOX INVARIANT
-- ============================================================

CREATE FUNCTION public.ledger_assert_journal_outbox()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM public.outbox_events
        WHERE journal_id = NEW.id
    ) THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'posted journal has no outbox event';
    END IF;

    RETURN NULL;
END;
$$;


CREATE CONSTRAINT TRIGGER journal_outbox_at_commit
    AFTER INSERT
    ON public.journal_transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_assert_journal_outbox();


-- ============================================================
-- MANDATORY CONSUMER RECEIPTS
-- ============================================================

CREATE FUNCTION public.ledger_assert_outbox_receipts()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM public.outbox_deliveries
        WHERE event_id = NEW.event_id
          AND consumer_name = 'statement-v1'
    )
    OR NOT EXISTS (
        SELECT 1
        FROM public.outbox_deliveries
        WHERE event_id = NEW.event_id
          AND consumer_name = 'notification-v1'
    )
    THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'outbox event is missing mandatory consumer receipt';
    END IF;

    RETURN NULL;
END;
$$;


CREATE CONSTRAINT TRIGGER outbox_receipts_at_commit
    AFTER INSERT
    ON public.outbox_events
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_assert_outbox_receipts();

COMMIT;