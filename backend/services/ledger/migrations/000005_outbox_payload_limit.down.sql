BEGIN;

ALTER TABLE public.outbox_events
DROP CONSTRAINT outbox_events_payload_size;

COMMIT;