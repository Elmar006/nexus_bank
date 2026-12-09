package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Config struct {
	DSN string

	MaxConns     int32
	MinConns     int32
	MinIdleConns int32

	BackgroundConcurrency int

	RequestTimeout time.Duration
	AcquireTimeout time.Duration
	CleanupTimeout time.Duration

	MaxAttempts int
	RetryBase   time.Duration
	RetryCap    time.Duration
}

func DefaultConfig(dsn string) Config {
	return Config{
		DSN: dsn,

		MaxConns:     16,
		MinConns:     4,
		MinIdleConns: 2,

		BackgroundConcurrency: 3,

		RequestTimeout: 5 * time.Second,
		AcquireTimeout: time.Second,
		CleanupTimeout: 2 * time.Second,

		MaxAttempts: 3,
		RetryBase:   5 * time.Millisecond,
		RetryCap:    100 * time.Millisecond,
	}
}

func (c Config) validate() error {
	switch {
	case c.DSN == "":
		return errors.New("postgres: empty DSN")

	case c.MaxConns <= 0:
		return errors.New("postgres: invalid MaxConns")

	case c.MinConns < 0 || c.MinConns > c.MaxConns:
		return errors.New("postgres: invalid MinConns")

	case c.MinIdleConns < 0 || c.MinIdleConns > c.MaxConns:
		return errors.New("postgres: invalid MinIdleConns")

	case c.BackgroundConcurrency < 1 ||
		c.BackgroundConcurrency >= int(c.MaxConns):
		return errors.New("postgres: invalid background concurrency")

	case c.RequestTimeout <= 0 ||
		c.AcquireTimeout <= 0 ||
		c.CleanupTimeout <= 0:
		return errors.New("postgres: invalid timeout")

	case c.MaxAttempts < 1 || c.MaxAttempts > 10:
		return errors.New("postgres: invalid retry attempts")

	case c.RetryBase <= 0 ||
		c.RetryCap < c.RetryBase ||
		c.RetryCap > time.Minute:
		return errors.New("postgres: invalid retry policy")
	}

	return nil
}

// Store owns the connection pool.
//
// The pool is never exposed to the application layer.
// All financial writes pass through transaction-scoped methods.
type Store struct {
	pool *pgxpool.Pool
	cfg  Config

	// Background workers cannot monopolize the entire pool.
	background chan struct{}
}

func Open(ctx context.Context, cfg Config) (*Store, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	poolCfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		// Do not expose the DSN through an application error.
		return nil, errors.New("postgres: invalid connection configuration")
	}

	poolCfg.MaxConns = cfg.MaxConns
	poolCfg.MinConns = cfg.MinConns
	poolCfg.MinIdleConns = cfg.MinIdleConns

	poolCfg.MaxConnLifetime = 30 * time.Minute
	poolCfg.MaxConnLifetimeJitter = 5 * time.Minute
	poolCfg.MaxConnIdleTime = 5 * time.Minute
	poolCfg.HealthCheckPeriod = 30 * time.Second

	connCfg := poolCfg.ConnConfig

	connCfg.ConnectTimeout = 3 * time.Second
	connCfg.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	connCfg.StatementCacheCapacity = 128
	connCfg.DescriptionCacheCapacity = 128

	if connCfg.RuntimeParams == nil {
		connCfg.RuntimeParams = make(map[string]string, 8)
	}

	params := connCfg.RuntimeParams

	params["application_name"] = "nexus-ledger"
	params["timezone"] = "UTC"

	params["statement_timeout"] = "3000"
	params["lock_timeout"] = "500"
	params["idle_in_transaction_session_timeout"] = "5000"

	params["synchronous_commit"] = "on"
	params["jit"] = "off"

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: initialize pool: %w", err)
	}

	startupCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	// pgxpool initialization alone does not guarantee connectivity.
	if err := pool.Ping(startupCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: startup ping: %w", err)
	}

	// Ledger requires an authoritative writable PostgreSQL instance.
	var inRecovery bool

	err = pool.QueryRow(
		startupCtx,
		`SELECT pg_is_in_recovery()`,
	).Scan(&inRecovery)

	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: verify primary: %w", err)
	}

	if inRecovery {
		pool.Close()
		return nil, errors.New("postgres: ledger requires primary database")
	}

	return &Store{
		pool:       pool,
		cfg:        cfg,
		background: make(chan struct{}, cfg.BackgroundConcurrency),
	}, nil
}

func (s *Store) Close() {
	s.pool.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.AcquireTimeout)
	defer cancel()

	return classifyError(s.pool.Ping(ctx))
}

func (s *Store) Stat() *pgxpool.Stat {
	return s.pool.Stat()
}

func (s *Store) requestContext(
	ctx context.Context,
) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.cfg.RequestTimeout)
}

func (s *Store) enterBackground(ctx context.Context) error {
	select {
	case s.background <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) leaveBackground() {
	<-s.background
}
