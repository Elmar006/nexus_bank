package service

import (
	"context"
)

const (
	defaultArchivePageSize = 64
	maxArchivePageSize     = 256
)

// AckEvent derives the consumer group from authenticated
// service identity, never from user-controlled request data.
func (s *Service) AckEvent(
	ctx context.Context,
	caller Caller,
	eventID EventID,
) error {
	consumer, err := consumerForCaller(caller)
	if err != nil {
		return err
	}

	if eventID == (EventID{}) {
		return ErrInvalidArgument
	}

	_, err = run(
		ctx,
		s,
		s.events,
		func(ctx context.Context) (struct{}, error) {
			err := s.repo.AckEvent(
				ctx,
				eventID,
				consumer,
			)

			return struct{}{}, err
		},
	)

	return err
}

// ReadEventArchive is an internal maintenance operation.
//
// The archive uses keyset pagination.
// This method is not a complete online snapshot/rebuild protocol.
func (s *Service) ReadEventArchive(
	ctx context.Context,
	caller Caller,
	query EventArchiveQuery,
) (EventArchivePage, error) {
	if err := caller.requireAny(
		capReadEventArchive,
	); err != nil {
		return EventArchivePage{}, err
	}

	limit := query.Limit

	if limit == 0 {
		limit = defaultArchivePageSize
	}

	if limit < 1 || limit > maxArchivePageSize {
		return EventArchivePage{}, ErrInvalidArgument
	}

	return run(
		ctx,
		s,
		s.events,
		func(ctx context.Context) (EventArchivePage, error) {
			events, cursor, err := s.repo.ReadEventArchive(
				ctx,
				query.After,
				limit,
			)

			if err != nil {
				return EventArchivePage{}, err
			}

			if len(events) > limit {
				return EventArchivePage{}, ErrInternal
			}

			if len(events) == 0 {
				return EventArchivePage{
					Events:     events,
					NextCursor: query.After,
				}, nil
			}

			if cursor != events[len(events)-1].ID {
				return EventArchivePage{}, ErrInternal
			}

			return EventArchivePage{
				Events:     events,
				NextCursor: cursor,
			}, nil
		},
	)
}
