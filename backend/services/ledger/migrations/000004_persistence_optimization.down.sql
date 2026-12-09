BEGIN;

DROP TRIGGER outbox_guard_completion
    ON public.outbox_events;

DROP FUNCTION public.ledger_guard_outbox_completion();

DROP INDEX public.outbox_events_active_due_idx;

ALTER TABLE public.outbox_events
    DROP COLUMN completed_at;

CREATE INDEX outbox_events_due_idx
    ON public.outbox_events (
        next_publish_at,
        event_id
    );

DROP TABLE public.account_status_audit;

DROP FUNCTION public.ledger_assert_status_audit();

COMMIT;
