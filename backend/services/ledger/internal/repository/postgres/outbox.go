package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

type EventID [16]byte

type Consumer string

const (
	ConsumerStatement    Consumer = "statement-v1"
	ConsumerNotification Consumer = "notification-v1"
)

const (
	eventTypePosted    = "ledger.posted.v1"
	eventSchemaVersion = 1

	maxOutboxBatch = 256
)

func validConsumer(consumer Consumer) bool {
	return consumer == ConsumerStatement ||
		consumer == ConsumerNotification
}

type eventEntry struct {
	AccountID   string `json:"account_id"`
	AccountKind string `json:"account_kind"`
	OwnerID     string `json:"owner_id,omitempty"`

	DeltaMinor     string `json:"delta_minor"`
	AccountVersion string `json:"account_version"`
}

type postedEventPayload struct {
	OperationID string `json:"operation_id"`
	JournalID   string `json:"journal_id"`

	Kind     string `json:"kind"`
	Currency string `json:"currency"`

	AmountMinor string `json:"amount_minor"`

	Entries [2]eventEntry `json:"entries"`
}

type postedEventEnvelope struct {
	EventID       string `json:"event_id"`
	EventType     string `json:"event_type"`
	SchemaVersion int    `json:"schema_version"`

	Producer      string    `json:"producer"`
	OccurredAt    time.Time `json:"occurred_at"`
	CorrelationID string    `json:"correlation_id"`

	Payload postedEventPayload `json:"payload"`
}

type eventInsert struct {
	ID        EventID
	JournalID domain.JournalID

	Payload []byte
}

// buildPostedEvent constructs the payload from validated domain
// objects, never from caller-supplied arbitrary JSON.
func buildPostedEvent(
	id EventID,
	posting domain.Posting,
) (eventInsert, error) {
	if id == (EventID{}) {
		return eventInsert{}, domain.ErrInvalidID
	}

	journal := posting.Transaction.Snapshot()

	accounts := [2]domain.Account{
		posting.Source,
		posting.Target,
	}

	var entries [2]eventEntry

	for i, entry := range journal.Entries {
		account := accounts[i]

		if entry.AccountID() != account.ID() ||
			entry.AccountVersion() != account.PostingVersion() {
			return eventInsert{}, ErrInvariantViolation
		}

		ownerID := ""

		if !account.OwnerID().IsZero() {
			ownerID = uuidText(account.OwnerID())
		}

		entries[i] = eventEntry{
			AccountID:   uuidText(account.ID()),
			AccountKind: string(account.Kind()),
			OwnerID:     ownerID,

			DeltaMinor: strconv.FormatInt(
				entry.Delta().Amount(),
				10,
			),

			AccountVersion: strconv.FormatInt(
				entry.AccountVersion(),
				10,
			),
		}
	}

	envelope := postedEventEnvelope{
		EventID:       uuidText(id),
		EventType:     eventTypePosted,
		SchemaVersion: eventSchemaVersion,

		Producer:      "ledger",
		OccurredAt:    journal.RecordedAt,
		CorrelationID: uuidText(journal.OperationID),

		Payload: postedEventPayload{
			OperationID: uuidText(journal.OperationID),
			JournalID:   uuidText(journal.ID),

			Kind:     string(journal.Kind),
			Currency: string(journal.Currency),

			AmountMinor: strconv.FormatInt(
				journal.Amount.Amount(),
				10,
			),

			Entries: entries,
		},
	}

	payload, err := json.Marshal(envelope)
	if err != nil {
		return eventInsert{}, err
	}

	return eventInsert{
		ID:        id,
		JournalID: journal.ID,
		Payload:   payload,
	}, nil
}

const insertOutboxEventSQL = `
	INSERT INTO public.outbox_events (
		event_id,
		journal_id,
		event_type,
		schema_version,
		payload
	)
	VALUES ($1, $2, $3, $4, $5::jsonb)
`

const insertOutboxDeliveriesSQL = `
	INSERT INTO public.outbox_deliveries (
		event_id,
		consumer_name
	)
	VALUES
		($1, 'statement-v1'),
		($1, 'notification-v1')
`

func queueOutboxEvent(
	batch *pgx.Batch,
	event eventInsert,
) {
	batch.Queue(
		insertOutboxEventSQL,

		pgUUID(event.ID),
		pgUUID(event.JournalID),
		eventTypePosted,
		int32(eventSchemaVersion),
		event.Payload,
	)
}

func queueOutboxDeliveries(
	batch *pgx.Batch,
	id EventID,
) {
	batch.Queue(
		insertOutboxDeliveriesSQL,
		pgUUID(id),
	)
}

type ArchivedEvent struct {
	ID        EventID
	JournalID domain.JournalID

	Type          string
	SchemaVersion int32
	Payload       json.RawMessage

	CreatedAt time.Time
}

type ClaimedEvent struct {
	ArchivedEvent

	LeaseToken int64
	LeaseUntil time.Time
}

// ============================================================
// CONCURRENT OUTBOX CLAIM
// ============================================================

const claimOutboxSQL = `
	WITH candidates AS (
		SELECT e.event_id
		FROM public.outbox_events AS e

		WHERE e.completed_at IS NULL
		  AND e.next_publish_at <= statement_timestamp()
		  AND (
		      e.lease_until IS NULL
		      OR e.lease_until <= statement_timestamp()
		  )
		  AND EXISTS (
		      SELECT 1
		      FROM public.outbox_deliveries AS d
		      WHERE d.event_id = e.event_id
		        AND d.state = 'PENDING'
		        AND d.quarantined_at IS NULL
		  )

		ORDER BY
			e.next_publish_at,
			e.event_id

		LIMIT $1
		FOR NO KEY UPDATE OF e SKIP LOCKED
	)

	UPDATE public.outbox_events AS e
	SET
		lease_token = e.lease_token + 1,
		publish_attempts = e.publish_attempts + 1,

		lease_until = statement_timestamp()
		    + ($2::bigint * interval '1 millisecond'),

		next_publish_at = statement_timestamp()
		    + ($2::bigint * interval '1 millisecond')

	FROM candidates AS c
	WHERE e.event_id = c.event_id

	RETURNING
		e.event_id,
		e.journal_id,
		e.event_type,
		e.schema_version,
		e.payload,
		e.created_at,
		e.lease_token,
		e.lease_until
`

func scanOutboxEvent(
	row pgx.Row,
	claimed bool,
) (ClaimedEvent, error) {
	var (
		id        pgtype.UUID
		journalID pgtype.UUID

		eventType string
		version   int32
		payload   []byte

		createdAt time.Time

		token      int64
		leaseUntil time.Time
	)

	var err error

	if claimed {
		err = row.Scan(
			&id,
			&journalID,
			&eventType,
			&version,
			&payload,
			&createdAt,
			&token,
			&leaseUntil,
		)
	} else {
		err = row.Scan(
			&id,
			&journalID,
			&eventType,
			&version,
			&payload,
			&createdAt,
		)
	}

	if err != nil {
		return ClaimedEvent{}, err
	}

	if !id.Valid ||
		!journalID.Valid ||
		len(payload) == 0 ||
		eventType == "" ||
		version <= 0 {
		return ClaimedEvent{}, ErrInvariantViolation
	}

	if claimed && (token <= 0 || leaseUntil.IsZero()) {
		return ClaimedEvent{}, ErrInvariantViolation
	}

	return ClaimedEvent{
		ArchivedEvent: ArchivedEvent{
			ID:        EventID(id.Bytes),
			JournalID: domain.JournalID(journalID.Bytes),

			Type:          eventType,
			SchemaVersion: version,
			Payload:       payload,

			CreatedAt: createdAt.UTC(),
		},

		LeaseToken: token,
		LeaseUntil: leaseUntil.UTC(),
	}, nil
}

// ClaimOutbox returns only committed lease acquisitions.
//
// Redis publication must happen after this method returns successfully.
func (s *Store) ClaimOutbox(
	ctx context.Context,
	limit int,
	lease time.Duration,
) ([]ClaimedEvent, error) {
	if limit < 1 || limit > maxOutboxBatch {
		return nil, ErrInvalidArgument
	}

	if lease < time.Second || lease > 5*time.Minute {
		return nil, ErrInvalidArgument
	}

	ctx, cancel := s.requestContext(ctx)
	defer cancel()

	if err := s.enterBackground(ctx); err != nil {
		return nil, err
	}

	defer s.leaveBackground()

	return transact(
		ctx,
		s,
		func(
			ctx context.Context,
			t *txStore,
		) ([]ClaimedEvent, error) {
			rows, err := t.tx.Query(
				ctx,
				claimOutboxSQL,
				limit,
				lease.Milliseconds(),
			)

			if err != nil {
				return nil, err
			}

			defer rows.Close()

			events := make([]ClaimedEvent, 0, limit)

			for rows.Next() {
				event, err := scanOutboxEvent(rows, true)

				if err != nil {
					return nil, err
				}

				events = append(events, event)
			}

			if err := rows.Err(); err != nil {
				return nil, err
			}

			return events, nil
		},
	)
}

// ============================================================
// PUBLISH COMPLETION + FENCING
// ============================================================

const finishPublishSQL = `
	UPDATE public.outbox_events
	SET
		lease_until = NULL,

		next_publish_at = clock_timestamp()
		    + ($3::bigint * interval '1 millisecond'),

		last_publish_error = NULLIF($4::text, '')

	WHERE event_id = $1
	  AND lease_token = $2
	  AND lease_until > clock_timestamp()
	  AND completed_at IS NULL
`

func validFailureCode(code string) bool {
	return len(code) <= 4096 &&
		utf8.ValidString(code) &&
		strings.IndexByte(code, 0) < 0
}

// FinishPublish records a transport attempt.
//
// An empty failureCode means successful XADD.
// It does not mean that any consumer processed the event.
//
// After successful XADD, use a positive republish interval.
// After failure, use a bounded backoff delay.
//
// Never pass sensitive raw HTTP/Redis error bodies.
func (s *Store) FinishPublish(
	ctx context.Context,
	id EventID,
	token int64,
	nextDelay time.Duration,
	failureCode string,
) error {
	if id == (EventID{}) ||
		token <= 0 ||
		nextDelay < time.Millisecond ||
		nextDelay > 24*time.Hour ||
		!validFailureCode(failureCode) {
		return ErrInvalidArgument
	}

	ctx, cancel := s.requestContext(ctx)
	defer cancel()

	if err := s.enterBackground(ctx); err != nil {
		return err
	}

	defer s.leaveBackground()

	tag, err := s.pool.Exec(
		ctx,
		finishPublishSQL,

		pgUUID(id),
		token,
		nextDelay.Milliseconds(),
		failureCode,
	)

	if err != nil {
		return classifyError(err)
	}

	if tag.RowsAffected() != 1 {
		return ErrStaleLease
	}

	return nil
}

// ============================================================
// DURABLE CONSUMER ACK
// ============================================================

const lockOutboxEventSQL = `
	SELECT event_id
	FROM public.outbox_events
	WHERE event_id = $1
	FOR NO KEY UPDATE
`

const acknowledgeDeliverySQL = `
	UPDATE public.outbox_deliveries
	SET
		state = 'ACKED',
		acked_at = clock_timestamp(),
		last_error = NULL,
		quarantined_at = NULL

	WHERE event_id = $1
	  AND consumer_name = $2
	  AND state = 'PENDING'
`

const getDeliveryStateSQL = `
	SELECT state
	FROM public.outbox_deliveries
	WHERE event_id = $1
	  AND consumer_name = $2
`

const completeOutboxEventSQL = `
	UPDATE public.outbox_events AS e
	SET
		completed_at = clock_timestamp(),
		lease_until = NULL

	WHERE e.event_id = $1
	  AND e.completed_at IS NULL
	  AND NOT EXISTS (
	      SELECT 1
	      FROM public.outbox_deliveries AS d
	      WHERE d.event_id = e.event_id
	        AND d.state = 'PENDING'
	  )
`

func (t *txStore) lockOutboxEvent(
	ctx context.Context,
	id EventID,
) error {
	var found pgtype.UUID

	err := t.tx.QueryRow(
		ctx,
		lockOutboxEventSQL,
		pgUUID(id),
	).Scan(&found)

	if err != nil {
		return classifyError(err)
	}

	if !found.Valid {
		return ErrInvariantViolation
	}

	return nil
}

// AckEvent confirms that the consumer durably persisted its effect.
//
// Caller identity must be authorized for the requested consumer group
// by the authenticated gRPC application layer.
func (s *Store) AckEvent(
	ctx context.Context,
	id EventID,
	consumer Consumer,
) error {
	if id == (EventID{}) || !validConsumer(consumer) {
		return ErrInvalidArgument
	}

	ctx, cancel := s.requestContext(ctx)
	defer cancel()

	if err := s.enterBackground(ctx); err != nil {
		return err
	}

	defer s.leaveBackground()

	_, err := transact(
		ctx,
		s,
		func(
			ctx context.Context,
			t *txStore,
		) (struct{}, error) {
			var zero struct{}

			// Serialize ACKs belonging to the same event.
			//
			// Without this lock, concurrent ACKs for two consumers
			// could each miss the other's uncommitted state.
			if err := t.lockOutboxEvent(ctx, id); err != nil {
				return zero, err
			}

			tag, err := t.tx.Exec(
				ctx,
				acknowledgeDeliverySQL,

				pgUUID(id),
				string(consumer),
			)

			if err != nil {
				return zero, err
			}

			switch tag.RowsAffected() {
			case 0:
				var state string

				err := t.tx.QueryRow(
					ctx,
					getDeliveryStateSQL,

					pgUUID(id),
					string(consumer),
				).Scan(&state)

				if err != nil {
					return zero, classifyError(err)
				}

				if state != "ACKED" {
					return zero, ErrInvariantViolation
				}

				// Already acknowledged: idempotent success.
				return zero, nil

			case 1:
				// Newly acknowledged.

			default:
				return zero, ErrInvariantViolation
			}

			tag, err = t.tx.Exec(
				ctx,
				completeOutboxEventSQL,
				pgUUID(id),
			)

			if err != nil {
				return zero, err
			}

			// 0 = other consumers still pending.
			// 1 = all mandatory consumers have acknowledged.
			if tag.RowsAffected() > 1 {
				return zero, ErrInvariantViolation
			}

			return zero, nil
		},
	)

	return err
}

// ============================================================
// QUARANTINE / RESUME
// ============================================================

const quarantineDeliverySQL = `
	UPDATE public.outbox_deliveries
	SET
		quarantined_at = COALESCE(
		    quarantined_at,
		    clock_timestamp()
		),
		last_error = $3

	WHERE event_id = $1
	  AND consumer_name = $2
	  AND state = 'PENDING'
`

const resumeDeliverySQL = `
	UPDATE public.outbox_deliveries
	SET
		quarantined_at = NULL,
		last_error = NULL

	WHERE event_id = $1
	  AND consumer_name = $2
	  AND state = 'PENDING'
`

const scheduleOutboxReplaySQL = `
	UPDATE public.outbox_events
	SET next_publish_at = LEAST(
		next_publish_at,
		clock_timestamp()
	)

	WHERE event_id = $1
	  AND completed_at IS NULL
`

// SetDeliveryQuarantine is an authenticated internal/administrative
// operation. Quarantine never constitutes successful delivery.
func (s *Store) SetDeliveryQuarantine(
	ctx context.Context,
	id EventID,
	consumer Consumer,
	quarantine bool,
	reason string,
) error {
	if id == (EventID{}) ||
		!validConsumer(consumer) ||
		!validFailureCode(reason) ||
		(quarantine && reason == "") {
		return ErrInvalidArgument
	}

	ctx, cancel := s.requestContext(ctx)
	defer cancel()

	if err := s.enterBackground(ctx); err != nil {
		return err
	}

	defer s.leaveBackground()

	_, err := transact(
		ctx,
		s,
		func(
			ctx context.Context,
			t *txStore,
		) (struct{}, error) {
			var zero struct{}

			if err := t.lockOutboxEvent(ctx, id); err != nil {
				return zero, err
			}

			if quarantine {
				tag, err := t.tx.Exec(
					ctx,
					quarantineDeliverySQL,

					pgUUID(id),
					string(consumer),
					reason,
				)

				if err != nil {
					return zero, err
				}

				if tag.RowsAffected() != 1 {
					return zero, ErrInvalidArgument
				}

				return zero, nil
			}

			tag, err := t.tx.Exec(
				ctx,
				resumeDeliverySQL,

				pgUUID(id),
				string(consumer),
			)

			if err != nil {
				return zero, err
			}

			if tag.RowsAffected() != 1 {
				return zero, ErrInvalidArgument
			}

			tag, err = t.tx.Exec(
				ctx,
				scheduleOutboxReplaySQL,
				pgUUID(id),
			)

			if err != nil {
				return zero, err
			}

			if err := expectRows(tag.RowsAffected(), 1); err != nil {
				return zero, err
			}

			return zero, nil
		},
	)

	return err
}

// ============================================================
// IMMUTABLE EVENT ARCHIVE
// ============================================================

const readEventArchiveSQL = `
	SELECT
		event_id,
		journal_id,
		event_type,
		schema_version,
		payload,
		created_at

	FROM public.outbox_events

	WHERE event_id > $1::uuid

	ORDER BY event_id
	LIMIT $2
`

// ReadEventArchive uses keyset pagination.
//
// A complete rebuild must use a quiescent archive or a separate
// consistent-snapshot protocol. UUID order is not commit order.
func (s *Store) ReadEventArchive(
	ctx context.Context,
	after EventID,
	limit int,
) ([]ArchivedEvent, EventID, error) {
	if limit < 1 || limit > maxOutboxBatch {
		return nil, after, ErrInvalidArgument
	}

	ctx, cancel := s.requestContext(ctx)
	defer cancel()

	if err := s.enterBackground(ctx); err != nil {
		return nil, after, err
	}

	defer s.leaveBackground()

	rows, err := s.pool.Query(
		ctx,
		readEventArchiveSQL,
		pgUUID(after),
		limit,
	)

	if err != nil {
		return nil, after, classifyError(err)
	}

	defer rows.Close()

	events := make([]ArchivedEvent, 0, limit)
	cursor := after

	for rows.Next() {
		event, err := scanOutboxEvent(rows, false)

		if err != nil {
			return nil, after, fmt.Errorf(
				"read outbox archive: %w",
				err,
			)
		}

		events = append(events, event.ArchivedEvent)
		cursor = event.ID
	}

	if err := rows.Err(); err != nil {
		return nil, after, classifyError(err)
	}

	return events, cursor, nil
}
