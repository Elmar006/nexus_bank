BEGIN;

-- Prevent initialization over unjournaled balances.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM public.accounts
        WHERE posting_version <> 0
           OR balance_minor <> 0
    ) THEN
        RAISE EXCEPTION
            'existing balances require an explicit journal backfill';
    END IF;
END;
$$;


-- ============================================================
-- DURABLE OPERATIONS
-- ============================================================

CREATE TABLE public.ledger_operations (
    id              uuid        PRIMARY KEY,
    actor_id        uuid        NOT NULL,
    kind            text        NOT NULL,
    idempotency_key text        NOT NULL,
    request_hash    bytea       NOT NULL,
    outcome         text        NOT NULL DEFAULT 'PENDING',
    result_code     text,
    result_payload  jsonb,
    created_at      timestamptz NOT NULL DEFAULT transaction_timestamp(),
    decided_at      timestamptz,

    CONSTRAINT ledger_operations_id_nonzero
        CHECK (
            id <> '00000000-0000-0000-0000-000000000000'::uuid
            AND actor_id <> '00000000-0000-0000-0000-000000000000'::uuid
        ),

    CONSTRAINT ledger_operations_kind
        CHECK (
            kind IN (
                'TRANSFER',
                'DEPOSIT',
                'CREATE_ACCOUNT',
                'SET_ACCOUNT_STATUS'
            )
        ),

    CONSTRAINT ledger_operations_key_length
        CHECK (
            octet_length(idempotency_key) BETWEEN 1 AND 128
        ),

    CONSTRAINT ledger_operations_sha256
        CHECK (
            octet_length(request_hash) = 32
        ),

    CONSTRAINT ledger_operations_scope_uq
        UNIQUE (actor_id, kind, idempotency_key),

    CONSTRAINT ledger_operations_outcome
        CHECK (
            outcome IN (
                'PENDING',
                'POSTED',
                'REJECTED',
                'SUCCEEDED'
            )
        ),

    CONSTRAINT ledger_operations_kind_outcome
        CHECK (
            outcome IN ('PENDING', 'REJECTED')
            OR (
                kind IN ('TRANSFER', 'DEPOSIT')
                AND outcome = 'POSTED'
            )
            OR (
                kind IN ('CREATE_ACCOUNT', 'SET_ACCOUNT_STATUS')
                AND outcome = 'SUCCEEDED'
            )
        ),

    CONSTRAINT ledger_operations_decision
        CHECK (
            (
                outcome = 'PENDING'
                AND result_code IS NULL
                AND result_payload IS NULL
                AND decided_at IS NULL
            )
            OR (
                outcome <> 'PENDING'
                AND result_code IS NOT NULL
                AND octet_length(result_code) BETWEEN 1 AND 128
                AND result_payload IS NOT NULL
                AND jsonb_typeof(result_payload) = 'object'
                AND decided_at IS NOT NULL
                AND isfinite(decided_at)
                AND decided_at >= created_at
            )
        ),

    CONSTRAINT ledger_operations_created_at
        CHECK (isfinite(created_at))
);


-- ============================================================
-- IMMUTABLE FINANCIAL JOURNAL
-- ============================================================

CREATE TABLE public.journal_transactions (
    id                uuid        PRIMARY KEY,
    operation_id      uuid        NOT NULL
        REFERENCES public.ledger_operations(id),

    kind              text        NOT NULL,
    currency          text        NOT NULL DEFAULT 'RUB',
    amount_minor      bigint      NOT NULL,

    source_account_id uuid        NOT NULL
        REFERENCES public.accounts(id),

    target_account_id uuid        NOT NULL
        REFERENCES public.accounts(id),

    recorded_at       timestamptz NOT NULL,

    CONSTRAINT journal_id_nonzero
        CHECK (
            id <> '00000000-0000-0000-0000-000000000000'::uuid
        ),

    CONSTRAINT journal_operation_uq
        UNIQUE (operation_id),

    CONSTRAINT journal_kind
        CHECK (
            kind IN ('TRANSFER', 'DEPOSIT')
        ),

    CONSTRAINT journal_currency
        CHECK (currency = 'RUB'),

    CONSTRAINT journal_amount
        CHECK (
            amount_minor BETWEEN 1 AND 1000000000000
        ),

    CONSTRAINT journal_distinct_accounts
        CHECK (
            source_account_id <> target_account_id
        ),

    CONSTRAINT journal_recorded_at
        CHECK (
            isfinite(recorded_at)
            AND recorded_at > timestamptz '0001-01-01 00:00:00+00'
        )
);


-- ============================================================
-- DOUBLE-ENTRY LEDGER
-- ============================================================

CREATE TABLE public.ledger_entries (
    journal_id      uuid        NOT NULL
        REFERENCES public.journal_transactions(id),

    account_id      uuid        NOT NULL
        REFERENCES public.accounts(id),

    delta_minor     bigint      NOT NULL,
    account_version bigint      NOT NULL,
    recorded_at     timestamptz NOT NULL,

    CONSTRAINT ledger_entries_pk
        PRIMARY KEY (journal_id, account_id),

    CONSTRAINT ledger_entries_account_version_uq
        UNIQUE (account_id, account_version),

    CONSTRAINT ledger_entries_delta
        CHECK (
            delta_minor BETWEEN
                -1000000000000
                AND 1000000000000
            AND delta_minor <> 0
        ),

    CONSTRAINT ledger_entries_version
        CHECK (
            account_version > 0
        ),

    CONSTRAINT ledger_entries_recorded_at
        CHECK (
            isfinite(recorded_at)
            AND recorded_at > timestamptz '0001-01-01 00:00:00+00'
        )
);


-- ============================================================
-- OPERATION STATE MACHINE
-- ============================================================

CREATE FUNCTION public.ledger_guard_operation()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN

        IF NEW.outcome <> 'PENDING' THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = 'operation must be reserved as PENDING';
        END IF;

        RETURN NEW;
    END IF;

    IF ROW(
        NEW.id,
        NEW.actor_id,
        NEW.kind,
        NEW.idempotency_key,
        NEW.request_hash,
        NEW.created_at
    ) IS DISTINCT FROM ROW(
        OLD.id,
        OLD.actor_id,
        OLD.kind,
        OLD.idempotency_key,
        OLD.request_hash,
        OLD.created_at
    )
    OR OLD.outcome <> 'PENDING'
    OR NEW.outcome = 'PENDING'
    THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'operation is immutable after finalization';
    END IF;

    RETURN NEW;
END;
$$;


CREATE TRIGGER ledger_operations_guard_write
    BEFORE INSERT OR UPDATE
    ON public.ledger_operations
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_guard_operation();

CREATE TRIGGER ledger_operations_no_delete
    BEFORE DELETE
    ON public.ledger_operations
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_deny_mutation();

CREATE TRIGGER ledger_operations_no_truncate
    BEFORE TRUNCATE
    ON public.ledger_operations
    FOR EACH STATEMENT
    EXECUTE FUNCTION public.ledger_deny_mutation();


-- ============================================================
-- COMMIT-TIME OPERATION VALIDATION
-- ============================================================

CREATE FUNCTION public.ledger_assert_final_operation()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
DECLARE
    op public.ledger_operations%ROWTYPE;
    has_journal boolean;
BEGIN
    SELECT *
    INTO STRICT op
    FROM public.ledger_operations
    WHERE id = NEW.id;

    IF op.outcome = 'PENDING' THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'PENDING operation cannot commit';
    END IF;

    SELECT EXISTS (
        SELECT 1
        FROM public.journal_transactions
        WHERE operation_id = op.id
    )
    INTO has_journal;

    IF (op.outcome = 'POSTED') IS DISTINCT FROM has_journal THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'operation outcome and journal disagree';
    END IF;

    RETURN NULL;
END;
$$;


CREATE CONSTRAINT TRIGGER ledger_operations_final_at_commit
    AFTER INSERT
    ON public.ledger_operations
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_assert_final_operation();


-- ============================================================
-- JOURNAL VALIDATION
-- ============================================================

CREATE FUNCTION public.ledger_guard_journal_insert()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
DECLARE
    op  public.ledger_operations%ROWTYPE;
    src public.accounts%ROWTYPE;
    dst public.accounts%ROWTYPE;
BEGIN
    SELECT *
    INTO STRICT op
    FROM public.ledger_operations
    WHERE id = NEW.operation_id;

    SELECT *
    INTO STRICT src
    FROM public.accounts
    WHERE id = NEW.source_account_id;

    SELECT *
    INTO STRICT dst
    FROM public.accounts
    WHERE id = NEW.target_account_id;

    IF op.outcome <> 'PENDING'
       OR op.kind <> NEW.kind
       OR src.currency <> NEW.currency
       OR dst.currency <> NEW.currency
       OR src.status <> 'ACTIVE'
       OR dst.status <> 'ACTIVE'
       OR dst.kind <> 'CUSTOMER'
       OR (
           NEW.kind = 'TRANSFER'
           AND (
               src.kind <> 'CUSTOMER'
               OR src.owner_id IS DISTINCT FROM op.actor_id
           )
       )
       OR (
           NEW.kind = 'DEPOSIT'
           AND src.kind <> 'ISSUANCE'
       )
    THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'invalid journal account roles or operation';
    END IF;

    RETURN NEW;
END;
$$;


CREATE TRIGGER journal_guard_insert
    BEFORE INSERT
    ON public.journal_transactions
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_guard_journal_insert();

CREATE TRIGGER journal_no_mutation
    BEFORE UPDATE OR DELETE
    ON public.journal_transactions
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_deny_mutation();

CREATE TRIGGER journal_no_truncate
    BEFORE TRUNCATE
    ON public.journal_transactions
    FOR EACH STATEMENT
    EXECUTE FUNCTION public.ledger_deny_mutation();


-- ============================================================
-- ENTRY VALIDATION
-- ============================================================

CREATE FUNCTION public.ledger_guard_entry_insert()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
DECLARE
    j public.journal_transactions%ROWTYPE;
    op_outcome text;
BEGIN
    SELECT *
    INTO STRICT j
    FROM public.journal_transactions
    WHERE id = NEW.journal_id;

    SELECT outcome
    INTO STRICT op_outcome
    FROM public.ledger_operations
    WHERE id = j.operation_id;

    IF op_outcome <> 'PENDING'
       OR NEW.recorded_at <> j.recorded_at
       OR NOT (
           (
               NEW.account_id = j.source_account_id
               AND NEW.delta_minor = -j.amount_minor
           )
           OR (
               NEW.account_id = j.target_account_id
               AND NEW.delta_minor = j.amount_minor
           )
       )
    THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'entry does not match its journal';
    END IF;

    RETURN NEW;
END;
$$;


CREATE TRIGGER ledger_entries_guard_insert
    BEFORE INSERT
    ON public.ledger_entries
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_guard_entry_insert();

CREATE TRIGGER ledger_entries_no_mutation
    BEFORE UPDATE OR DELETE
    ON public.ledger_entries
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_deny_mutation();

CREATE TRIGGER ledger_entries_no_truncate
    BEFORE TRUNCATE
    ON public.ledger_entries
    FOR EACH STATEMENT
    EXECUTE FUNCTION public.ledger_deny_mutation();


-- ============================================================
-- DOUBLE-ENTRY COMPLETENESS INVARIANT
-- ============================================================

CREATE FUNCTION public.ledger_assert_complete_journal()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM public.ledger_entries
        WHERE journal_id = NEW.id
          AND account_id = NEW.source_account_id
          AND delta_minor = -NEW.amount_minor
          AND recorded_at = NEW.recorded_at
    )
    OR NOT EXISTS (
        SELECT 1
        FROM public.ledger_entries
        WHERE journal_id = NEW.id
          AND account_id = NEW.target_account_id
          AND delta_minor = NEW.amount_minor
          AND recorded_at = NEW.recorded_at
    )
    OR NOT EXISTS (
        SELECT 1
        FROM public.ledger_operations
        WHERE id = NEW.operation_id
          AND kind = NEW.kind
          AND outcome = 'POSTED'
    )
    THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'journal is incomplete or operation is not POSTED';
    END IF;

    RETURN NULL;
END;
$$;


CREATE CONSTRAINT TRIGGER journal_complete_at_commit
    AFTER INSERT
    ON public.journal_transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_assert_complete_journal();


-- ============================================================
-- INCREMENTAL BALANCE VALIDATION
-- ============================================================

CREATE FUNCTION public.ledger_assert_account_posting()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM public.ledger_entries
        WHERE account_id = NEW.id
          AND account_version = NEW.posting_version
          AND delta_minor = NEW.balance_minor - OLD.balance_minor
    ) THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'balance change has no matching ledger entry';
    END IF;

    RETURN NULL;
END;
$$;


CREATE CONSTRAINT TRIGGER accounts_posting_at_commit
    AFTER UPDATE
    ON public.accounts
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    WHEN (
        OLD.posting_version IS DISTINCT FROM NEW.posting_version
    )
    EXECUTE FUNCTION public.ledger_assert_account_posting();


-- ============================================================
-- REVERSE CONSISTENCY VALIDATION
-- ============================================================

CREATE FUNCTION public.ledger_assert_entry_applied()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM public.accounts
        WHERE id = NEW.account_id
          AND posting_version >= NEW.account_version
    ) THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'entry version has not been applied to account';
    END IF;

    RETURN NULL;
END;
$$;


CREATE CONSTRAINT TRIGGER ledger_entries_applied_at_commit
    AFTER INSERT
    ON public.ledger_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_assert_entry_applied();

COMMIT;

GRANT SELECT, INSERT
    ON public.account_status_audit
    TO :"runtime_role";

GRANT UPDATE (completed_at)
    ON public.outbox_events
    TO :"runtime_role";