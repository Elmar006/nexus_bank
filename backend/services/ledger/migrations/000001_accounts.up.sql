BEGIN;

CREATE TABLE public.accounts (
    id                uuid        PRIMARY KEY,
    owner_id          uuid,
    kind              text        NOT NULL,
    currency          text        NOT NULL DEFAULT 'RUB',
    status            text        NOT NULL DEFAULT 'ACTIVE',
    balance_minor     bigint      NOT NULL DEFAULT 0,
    posting_version   bigint      NOT NULL DEFAULT 0,
    status_version    bigint      NOT NULL DEFAULT 0,
    created_at        timestamptz NOT NULL DEFAULT transaction_timestamp(),
    updated_at        timestamptz NOT NULL DEFAULT transaction_timestamp(),

    CONSTRAINT accounts_id_nonzero
        CHECK (
            id <> '00000000-0000-0000-0000-000000000000'::uuid
        ),

    CONSTRAINT accounts_currency
        CHECK (currency = 'RUB'),

    CONSTRAINT accounts_kind
        CHECK (kind IN ('CUSTOMER', 'ISSUANCE')),

    CONSTRAINT accounts_status
        CHECK (status IN ('ACTIVE', 'BLOCKED')),

    CONSTRAINT accounts_owner
        CHECK (
            (
                kind = 'CUSTOMER'
                AND owner_id IS NOT NULL
                AND owner_id <> '00000000-0000-0000-0000-000000000000'::uuid
            )
            OR (
                kind = 'ISSUANCE'
                AND owner_id IS NULL
            )
        ),

    CONSTRAINT accounts_balance_limit
        CHECK (
            balance_minor BETWEEN
                -1000000000000000
                AND 1000000000000000
        ),

    CONSTRAINT accounts_customer_nonnegative
        CHECK (
            kind <> 'CUSTOMER' OR balance_minor >= 0
        ),

    CONSTRAINT accounts_versions_nonnegative
        CHECK (
            posting_version >= 0
            AND status_version >= 0
        ),

    CONSTRAINT accounts_initial_balance
        CHECK (
            posting_version <> 0 OR balance_minor = 0
        ),

    CONSTRAINT accounts_initial_status
        CHECK (
            status_version <> 0 OR status = 'ACTIVE'
        ),

    CONSTRAINT accounts_issuance_active
        CHECK (
            kind <> 'ISSUANCE'
            OR (
                status = 'ACTIVE'
                AND status_version = 0
            )
        ),

    CONSTRAINT accounts_timestamps
        CHECK (
            isfinite(created_at)
            AND isfinite(updated_at)
            AND created_at > timestamptz '0001-01-01 00:00:00+00'
            AND updated_at >= created_at
        )
);

-- Customer account lookup.
CREATE INDEX accounts_owner_id_idx
    ON public.accounts (owner_id, id)
    WHERE owner_id IS NOT NULL;

-- Exactly one allowed issuance account per currency.
CREATE UNIQUE INDEX accounts_issuance_currency_uq
    ON public.accounts (currency)
    WHERE kind = 'ISSUANCE';


-- Reusable append-only protection.
CREATE FUNCTION public.ledger_deny_mutation()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    RAISE EXCEPTION USING
        ERRCODE = '23514',
        MESSAGE = format(
            '%s is not allowed on %I.%I',
            TG_OP,
            TG_TABLE_SCHEMA,
            TG_TABLE_NAME
        );
END;
$$;


-- Account state transition validation.
CREATE FUNCTION public.ledger_guard_account()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.balance_minor <> 0
           OR NEW.posting_version <> 0
           OR NEW.status_version <> 0
           OR NEW.status <> 'ACTIVE'
        THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = 'new account must be ACTIVE with zero balance and versions';
        END IF;

        RETURN NEW;
    END IF;

    -- Immutable account identity.
    IF ROW(
        NEW.id,
        NEW.owner_id,
        NEW.kind,
        NEW.currency,
        NEW.created_at
    ) IS DISTINCT FROM ROW(
        OLD.id,
        OLD.owner_id,
        OLD.kind,
        OLD.currency,
        OLD.created_at
    ) THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'account identity is immutable';
    END IF;

    IF NEW.updated_at < OLD.updated_at THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'account updated_at cannot move backwards';
    END IF;

    -- Financial state transition.
    IF NEW.posting_version IS DISTINCT FROM OLD.posting_version THEN

        IF NEW.posting_version::numeric <>
               OLD.posting_version::numeric + 1
           OR NEW.balance_minor = OLD.balance_minor
           OR OLD.status <> 'ACTIVE'
           OR NEW.status <> 'ACTIVE'
           OR NEW.status_version IS DISTINCT FROM OLD.status_version
        THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = 'invalid account posting transition';
        END IF;

    ELSIF NEW.balance_minor IS DISTINCT FROM OLD.balance_minor THEN

        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'balance update requires a posting version increment';

    END IF;

    -- Administrative state transition.
    IF NEW.status IS DISTINCT FROM OLD.status THEN

        IF NEW.status_version::numeric <>
               OLD.status_version::numeric + 1
           OR NEW.posting_version IS DISTINCT FROM OLD.posting_version
        THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                MESSAGE = 'invalid account status transition';
        END IF;

    ELSIF NEW.status_version IS DISTINCT FROM OLD.status_version THEN

        RAISE EXCEPTION USING
            ERRCODE = '23514',
            MESSAGE = 'unchanged status cannot increment status_version';

    END IF;

    RETURN NEW;
END;
$$;


CREATE TRIGGER accounts_guard_write
    BEFORE INSERT OR UPDATE
    ON public.accounts
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_guard_account();

CREATE TRIGGER accounts_no_delete
    BEFORE DELETE
    ON public.accounts
    FOR EACH ROW
    EXECUTE FUNCTION public.ledger_deny_mutation();

CREATE TRIGGER accounts_no_truncate
    BEFORE TRUNCATE
    ON public.accounts
    FOR EACH STATEMENT
    EXECUTE FUNCTION public.ledger_deny_mutation();


-- Internal virtual currency issuance account.
INSERT INTO public.accounts (id, kind)
VALUES (
    '00000000-0000-4000-8000-000000000001',
    'ISSUANCE'
);

COMMIT;