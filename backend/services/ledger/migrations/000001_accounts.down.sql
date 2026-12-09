BEGIN;

DROP TABLE public.accounts;

DROP FUNCTION public.ledger_guard_account();
DROP FUNCTION public.ledger_deny_mutation();

COMMIT;