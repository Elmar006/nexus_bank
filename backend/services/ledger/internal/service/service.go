package service

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/domain"
)

type Config struct {
	RequestTimeout time.Duration

	WriteConcurrency int
	ReadConcurrency  int
	EventConcurrency int
}

func DefaultConfig() Config {
	return Config{
		RequestTimeout: 5 * time.Second,

		WriteConcurrency: 32,
		ReadConcurrency:  32,
		EventConcurrency: 4,
	}
}

func (c Config) validate() error {
	if c.RequestTimeout <= 0 ||
		c.RequestTimeout > time.Minute {
		return ErrInvalidArgument
	}

	if c.WriteConcurrency < 1 ||
		c.WriteConcurrency > 4096 ||
		c.ReadConcurrency < 1 ||
		c.ReadConcurrency > 4096 ||
		c.EventConcurrency < 1 ||
		c.EventConcurrency > 4096 {
		return ErrInvalidArgument
	}

	return nil
}

type Service struct {
	repo Repository
	cfg  Config

	generateID IDGenerator

	writes chan struct{}
	reads  chan struct{}
	events chan struct{}
}

func New(
	repo Repository,
	cfg Config,
	generateID IDGenerator,
) (*Service, error) {
	if repo == nil {
		return nil, ErrInvalidArgument
	}

	if err := cfg.validate(); err != nil {
		return nil, err
	}

	if generateID == nil {
		generateID = newUUIDv7
	}

	return &Service{
		repo:       repo,
		cfg:        cfg,
		generateID: generateID,

		writes: make(chan struct{}, cfg.WriteConcurrency),
		reads:  make(chan struct{}, cfg.ReadConcurrency),
		events: make(chan struct{}, cfg.EventConcurrency),
	}, nil
}

// run executes one admitted use case.
//
// There is no unbounded queue and no application-level
// transaction retry loop.
//
// The repository owns transactional retries and reconciliation.
func run[T any](
	ctx context.Context,
	s *Service,
	gate chan struct{},
	fn func(context.Context) (T, error),
) (T, error) {
	var zero T

	if err := ctx.Err(); err != nil {
		return zero, err
	}

	ctx, cancel := context.WithTimeout(
		ctx,
		s.cfg.RequestTimeout,
	)
	defer cancel()

	// Immediate rejection when concurrency is exhausted.
	select {
	case gate <- struct{}{}:
		defer func() {
			<-gate
		}()

	case <-ctx.Done():
		return zero, ctx.Err()

	default:
		return zero, ErrOverloaded
	}

	if err := ctx.Err(); err != nil {
		return zero, err
	}

	result, err := fn(ctx)
	if err != nil {
		return zero, normalizeError(err)
	}

	// Do not replace a successfully committed result with
	// context.Canceled if the context expires after COMMIT.
	return result, nil
}

// validateKey validates the bounded visible ASCII format.
//
// No trimming, lowercasing or normalization:
// idempotency keys are opaque and case-sensitive.
func validateKey(key string) error {
	if len(key) < 1 || len(key) > 128 {
		return ErrInvalidArgument
	}

	for i := 0; i < len(key); i++ {
		if key[i] < 0x21 || key[i] > 0x7e {
			return ErrInvalidArgument
		}
	}

	return nil
}

// newUUIDv7 implements the random UUIDv7 layout from RFC 9562.
//
// 48-bit Unix timestamp in milliseconds.
// 74 random bits.
// 4 version bits.
// 2 variant bits.
//
// No global mutex or shared sequence counter.
func newUUIDv7() ([16]byte, error) {
	var id [16]byte

	ms := time.Now().UnixMilli()

	if ms < 0 || ms >= 1<<48 {
		return id, errors.New(
			"uuidv7 timestamp out of range",
		)
	}

	if _, err := rand.Read(id[6:]); err != nil {
		return id, err
	}

	ts := uint64(ms)

	id[0] = byte(ts >> 40)
	id[1] = byte(ts >> 32)
	id[2] = byte(ts >> 24)
	id[3] = byte(ts >> 16)
	id[4] = byte(ts >> 8)
	id[5] = byte(ts)

	// UUID version 7.
	id[6] = (id[6] & 0x0f) | 0x70

	// RFC 9562 variant: 10xxxxxx.
	id[8] = (id[8] & 0x3f) | 0x80

	return id, nil
}

func (s *Service) nextID() ([16]byte, error) {
	id, err := s.generateID()
	if err != nil {
		return [16]byte{}, Wrap(ErrInternal, err)
	}

	if id == ([16]byte{}) {
		return id, ErrInternal
	}

	return id, nil
}

func (s *Service) newOperation(
	actor domain.PrincipalID,
	key string,
) (OperationIdentity, error) {
	id, err := s.nextID()
	if err != nil {
		return OperationIdentity{}, err
	}

	return OperationIdentity{
		ID:             domain.OperationID(id),
		ActorID:        actor,
		IdempotencyKey: key,
	}, nil
}

// validateDecision checks the storage contract without
// re-decoding the complete JSON payload.
func validateDecision(
	d Decision,
	expected Outcome,
	requiredID domain.OperationID,
) (Decision, error) {
	if d.OperationID.IsZero() ||
		!d.Terminal() ||
		d.Code == "" ||
		d.DecidedAt.IsZero() ||
		len(d.Payload) == 0 ||
		d.Payload[0] != '{' {
		return Decision{}, ErrInternal
	}

	if !requiredID.IsZero() &&
		d.OperationID != requiredID {
		return Decision{}, ErrInternal
	}

	if expected != "" &&
		d.Outcome != expected &&
		d.Outcome != OutcomeRejected {
		return Decision{}, ErrInternal
	}

	return d, nil
}
