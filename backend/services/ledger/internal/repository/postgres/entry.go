package postgres

import (
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

const insertEntriesSQL = `
	INSERT INTO public.ledger_entries (
		journal_id,
		account_id,
		delta_minor,
		account_version,
		recorded_at
	)
	VALUES
		($1, $2, $3, $4, $5),
		($1, $6, $7, $8, $5)
`

func queueEntries(
	batch *pgx.Batch,
	transaction domain.Transaction,
) {
	entries := transaction.Entries()

	debit := entries[0]
	credit := entries[1]

	batch.Queue(
		insertEntriesSQL,

		pgUUID(transaction.ID()),

		pgUUID(debit.AccountID()),
		debit.Delta().Amount(),
		debit.AccountVersion(),

		debit.RecordedAt(),

		pgUUID(credit.AccountID()),
		credit.Delta().Amount(),
		credit.AccountVersion(),
	)
}

func restoreEntry(
	journalID domain.JournalID,
	accountID pgtype.UUID,
	currency domain.Currency,
	deltaMinor int64,
	accountVersion int64,
	recordedAt time.Time,
) (domain.Entry, error) {
	if !accountID.Valid {
		return domain.Entry{}, ErrInvariantViolation
	}

	entry, err := domain.NewEntry(
		domain.EntryState{
			JournalID: journalID,
			AccountID: domain.AccountID(accountID.Bytes),

			Currency: currency,
			Delta:    domain.NewMoney(deltaMinor),

			AccountVersion: accountVersion,
			RecordedAt:     recordedAt,
		},
	)

	if err != nil {
		return domain.Entry{}, fmt.Errorf(
			"%w: restore entry: %w",
			ErrInvariantViolation,
			err,
		)
	}

	return entry, nil
}
