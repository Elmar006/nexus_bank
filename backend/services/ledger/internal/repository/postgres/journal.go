package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

const insertJournalSQL = `
	INSERT INTO public.journal_transactions (
		id,
		operation_id,
		kind,
		currency,
		amount_minor,
		source_account_id,
		target_account_id,
		recorded_at
	)
	VALUES (
		$1, $2, $3, 'RUB',
		$4, $5, $6, $7
	)
`

const selectJournalSQL = `
	SELECT
		j.id,
		j.operation_id,
		j.kind,
		j.currency,
		j.amount_minor,
		j.source_account_id,
		j.target_account_id,
		j.recorded_at,

		e.account_id,
		e.delta_minor,
		e.account_version,
		e.recorded_at

	FROM public.journal_transactions AS j
	JOIN public.ledger_entries AS e
	  ON e.journal_id = j.id
`

const journalByIDSQL = selectJournalSQL + `
	WHERE j.id = $1
`

const journalByOperationSQL = selectJournalSQL + `
	WHERE j.operation_id = $1
`

// Matches the issuance account created by migration 000001.
func issuanceAccountID() domain.AccountID {
	return domain.AccountID{
		6:  0x40,
		8:  0x80,
		15: 0x01,
	}
}

type PostingRequest struct {
	Command domain.PostingCommand

	IdempotencyKey string
	EventID        EventID
}

type postingResult struct {
	OperationID string `json:"operation_id"`
	JournalID   string `json:"journal_id"`
	EventID     string `json:"event_id"`

	Kind     string `json:"kind"`
	Currency string `json:"currency"`

	SourceAccountID string `json:"source_account_id"`
	TargetAccountID string `json:"target_account_id"`

	AmountMinor string    `json:"amount_minor"`
	RecordedAt  time.Time `json:"recorded_at"`
}

// ExecutePosting atomically persists:
//  1. Durable operation identity.
//  2. Journal transaction.
//  3. Exact two ledger entries.
//  4. Both account balances.
//  5. Outbox event and receipts.
//  6. Final durable decision.
//
// The trusted application layer must authenticate ActorID
// and authorize DEPOSIT before calling this method.
func (s *Store) ExecutePosting(
	ctx context.Context,
	req PostingRequest,
) (Decision, error) {
	cmd := req.Command

	if cmd.OperationID.IsZero() ||
		cmd.JournalID.IsZero() ||
		cmd.ActorID.IsZero() ||
		req.EventID == (EventID{}) {
		return Decision{}, domain.ErrInvalidID
	}

	_, _, err := domain.OrderAccountIDs(
		cmd.SourceAccountID,
		cmd.TargetAccountID,
	)

	if err != nil {
		return Decision{}, err
	}

	if err := domain.ValidateOperationAmount(cmd.Amount); err != nil {
		return Decision{}, err
	}

	var (
		kind     operationKind
		hashKind byte
	)

	key := req.IdempotencyKey

	switch cmd.Kind {
	case domain.TransactionTransfer:
		kind = operationTransfer
		hashKind = hashTransfer

		// Transfer Service supplies a stable TransferID.
		// Ledger uses it as both operation identity and key.
		stableKey := uuidText(cmd.OperationID)

		if key != "" && key != stableKey {
			return Decision{}, ErrInvalidArgument
		}

		key = stableKey

	case domain.TransactionDeposit:
		kind = operationDeposit
		hashKind = hashDeposit

		// The issuance source is fixed by our current schema.
		// It cannot be selected arbitrarily by the client.
		if cmd.SourceAccountID != issuanceAccountID() {
			return Decision{}, ErrInvalidArgument
		}

	default:
		return Decision{}, domain.ErrInvalidTransactionKind
	}

	spec := operationSpec{
		Identity: OperationIdentity{
			ID:             cmd.OperationID,
			ActorID:        cmd.ActorID,
			IdempotencyKey: key,
		},

		Kind: kind,

		Hash: commandHash(
			hashKind,
			cmd.ActorID,
			cmd.SourceAccountID,
			cmd.TargetAccountID,
			cmd.Amount.Amount(),
			0,
		),
	}

	return s.executeOperation(
		ctx,
		spec,
		func(
			ctx context.Context,
			t *txStore,
			createdAt time.Time,
		) (Decision, error) {
			source, target, err := t.lockAccountPair(
				ctx,
				cmd.SourceAccountID,
				cmd.TargetAccountID,
			)

			if errors.Is(err, ErrNotFound) {
				return t.rejectOperation(
					ctx,
					cmd.OperationID,
					"ACCOUNT_NOT_FOUND",
					createdAt,
				)
			}

			if err != nil {
				return Decision{}, err
			}

			// Generate the posting timestamp only after acquiring
			// both account locks.
			//
			// This prevents timestamps moving backwards when a
			// transaction waits for another transaction's commit.
			localCmd := cmd

			localCmd.RecordedAt = timestampAtLeast(
				createdAt,
				source.Snapshot().UpdatedAt,
				target.Snapshot().UpdatedAt,
			)

			posting, err := domain.PlanPosting(
				localCmd,
				source,
				target,
			)

			if err != nil {
				if code, ok := businessRejectionCode(err); ok {
					return t.rejectOperation(
						ctx,
						cmd.OperationID,
						code,
						createdAt,
					)
				}

				return Decision{}, err
			}

			return t.persistPosting(
				ctx,
				posting,
				req.EventID,
			)
		},
	)
}

// persistPosting is intentionally private.
//
// It must be called only after durable reservation and acquisition
// of both account row locks.
func (t *txStore) persistPosting(
	ctx context.Context,
	posting domain.Posting,
	eventID EventID,
) (Decision, error) {
	journal := posting.Transaction.Snapshot()

	event, err := buildPostedEvent(
		eventID,
		posting,
	)

	if err != nil {
		return Decision{}, err
	}

	result := postingResult{
		OperationID: uuidText(journal.OperationID),
		JournalID:   uuidText(journal.ID),
		EventID:     uuidText(eventID),

		Kind:     string(journal.Kind),
		Currency: string(journal.Currency),

		SourceAccountID: uuidText(journal.SourceAccountID),
		TargetAccountID: uuidText(journal.TargetAccountID),

		AmountMinor: strconv.FormatInt(
			journal.Amount.Amount(),
			10,
		),

		RecordedAt: journal.RecordedAt,
	}

	decision, err := newDecision(
		journal.OperationID,
		OutcomePosted,
		"POSTED",
		result,
		journal.RecordedAt,
	)

	if err != nil {
		return Decision{}, err
	}

	var batch pgx.Batch

	queueJournal(&batch, posting.Transaction)
	queueEntries(&batch, posting.Transaction)
	queueAccountUpdate(&batch, posting)
	queueOutboxEvent(&batch, event)
	queueOutboxDeliveries(&batch, event.ID)
	queueFinalizeOperation(&batch, decision)

	expected := [6]int64{
		1, // journal
		2, // ledger entries
		2, // account updates
		1, // outbox event
		2, // consumer deliveries
		1, // final operation decision
	}

	if err := t.execBatch(
		ctx,
		&batch,
		expected[:],
	); err != nil {
		return Decision{}, err
	}

	// Still not proof of commit.
	// The enclosing generic transaction executor owns COMMIT.
	return decision, nil
}

func queueJournal(
	batch *pgx.Batch,
	transaction domain.Transaction,
) {
	j := transaction.Snapshot()

	batch.Queue(
		insertJournalSQL,

		pgUUID(j.ID),
		pgUUID(j.OperationID),
		string(j.Kind),
		j.Amount.Amount(),

		pgUUID(j.SourceAccountID),
		pgUUID(j.TargetAccountID),

		j.RecordedAt,
	)
}

// execBatch pipelines static SQL statements on one connection.
//
// Every command result is verified.
// BatchResults must be closed before COMMIT or connection reuse.
func (t *txStore) execBatch(
	ctx context.Context,
	batch *pgx.Batch,
	expected []int64,
) (err error) {
	if batch.Len() != len(expected) {
		return ErrInvariantViolation
	}

	results := t.tx.SendBatch(ctx, batch)

	defer func() {
		err = errors.Join(err, results.Close())
	}()

	for index, count := range expected {
		tag, execErr := results.Exec()

		if execErr != nil {
			return fmt.Errorf(
				"postgres batch statement %d: %w",
				index,
				execErr,
			)
		}

		if err := expectRows(tag.RowsAffected(), count); err != nil {
			return fmt.Errorf(
				"postgres batch statement %d: %w",
				index,
				err,
			)
		}
	}

	return nil
}

func (s *Store) GetJournal(
	ctx context.Context,
	id domain.JournalID,
) (domain.Transaction, error) {
	if id.IsZero() {
		return domain.Transaction{}, domain.ErrInvalidID
	}

	return s.readJournal(ctx, journalByIDSQL, pgUUID(id))
}

func (s *Store) GetJournalByOperation(
	ctx context.Context,
	id domain.OperationID,
) (domain.Transaction, error) {
	if id.IsZero() {
		return domain.Transaction{}, domain.ErrInvalidID
	}

	return s.readJournal(
		ctx,
		journalByOperationSQL,
		pgUUID(id),
	)
}

// One SQL query retrieves both the journal and its two entries.
//
// A committed journal is immutable, so no write locks are needed.
func (s *Store) readJournal(
	ctx context.Context,
	query string,
	id pgtype.UUID,
) (domain.Transaction, error) {
	ctx, cancel := s.requestContext(ctx)
	defer cancel()

	rows, err := s.pool.Query(ctx, query, id)
	if err != nil {
		return domain.Transaction{}, classifyError(err)
	}

	defer rows.Close()

	var state domain.TransactionState
	count := 0

	for rows.Next() {
		if count >= len(state.Entries) {
			return domain.Transaction{}, ErrInvariantViolation
		}

		var (
			journalID   pgtype.UUID
			operationID pgtype.UUID

			kind     string
			currency string
			amount   int64

			sourceID   pgtype.UUID
			targetID   pgtype.UUID
			recordedAt time.Time

			entryAccountID pgtype.UUID
			entryDelta     int64
			entryVersion   int64
			entryTime      time.Time
		)

		err := rows.Scan(
			&journalID,
			&operationID,
			&kind,
			&currency,
			&amount,
			&sourceID,
			&targetID,
			&recordedAt,

			&entryAccountID,
			&entryDelta,
			&entryVersion,
			&entryTime,
		)

		if err != nil {
			return domain.Transaction{}, classifyError(err)
		}

		if !journalID.Valid ||
			!operationID.Valid ||
			!sourceID.Valid ||
			!targetID.Valid {
			return domain.Transaction{}, ErrInvariantViolation
		}

		if count == 0 {
			state.ID = domain.JournalID(journalID.Bytes)
			state.OperationID = domain.OperationID(operationID.Bytes)
			state.Kind = domain.TransactionKind(kind)
			state.Currency = domain.Currency(currency)
			state.Amount = domain.NewMoney(amount)

			state.SourceAccountID = domain.AccountID(sourceID.Bytes)
			state.TargetAccountID = domain.AccountID(targetID.Bytes)
			state.RecordedAt = recordedAt

		} else if state.ID != domain.JournalID(journalID.Bytes) {
			return domain.Transaction{}, ErrInvariantViolation
		}

		entry, err := restoreEntry(
			state.ID,
			entryAccountID,
			state.Currency,
			entryDelta,
			entryVersion,
			entryTime,
		)

		if err != nil {
			return domain.Transaction{}, err
		}

		state.Entries[count] = entry
		count++
	}

	if err := rows.Err(); err != nil {
		return domain.Transaction{}, classifyError(err)
	}

	if count == 0 {
		return domain.Transaction{}, ErrNotFound
	}

	if count != len(state.Entries) {
		return domain.Transaction{}, ErrInvariantViolation
	}

	transaction, err := domain.RestoreTransaction(state)
	if err != nil {
		return domain.Transaction{}, fmt.Errorf(
			"%w: restore journal: %w",
			ErrInvariantViolation,
			err,
		)
	}

	return transaction, nil
}
