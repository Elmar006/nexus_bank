BEGIN;

ALTER TABLE public.outbox_events
ADD CONSTRAINT outbox_events_payload_size
CHECK (
    octet_length(payload::text) <= 16384
);

COMMIT;