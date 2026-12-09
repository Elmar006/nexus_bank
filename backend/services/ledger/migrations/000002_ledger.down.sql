BEGIN;

DROP TRIGGER accounts_posting_at_commit
    ON public.accounts;

DROP TABLE public.ledger_entries;
DROP TABLE public.journal_transactions;
DROP TABLE public.ledger_operations;

DROP FUNCTION public.ledger_assert_entry_applied();
DROP FUNCTION public.ledger_assert_account_posting();
DROP FUNCTION public.ledger_assert_complete_journal();
DROP FUNCTION public.ledger_guard_entry_insert();
DROP FUNCTION public.ledger_guard_journal_insert();
DROP FUNCTION public.ledger_assert_final_operation();
DROP FUNCTION public.ledger_guard_operation();

COMMIT;