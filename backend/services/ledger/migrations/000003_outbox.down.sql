BEGIN;

DROP TRIGGER journal_outbox_at_commit
    ON public.journal_transactions;

DROP TABLE public.outbox_deliveries;
DROP TABLE public.outbox_events;

DROP FUNCTION public.ledger_assert_outbox_receipts();
DROP FUNCTION public.ledger_assert_journal_outbox();
DROP FUNCTION public.ledger_guard_delivery();
DROP FUNCTION public.ledger_guard_outbox_event();

COMMIT;