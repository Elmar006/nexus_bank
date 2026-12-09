package redisrepo

import (
	"context"
	"crypto/tls"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Elmar006/nexus-bank/services/ledger/internal/worker"
)

const StreamName = "nexus:ledger:events:v1"

const maxCommandOverhead = 512

type Config struct {
	URL string

	Connections int

	MaxPipelineBytes int

	// Zero disables automatic stream trimming.
	// Retention must be configured deliberately.
	MaxStreamLen int64

	// Explicit local-development option.
	AllowPlaintext bool
}

func DefaultConfig(url string) Config {
	return Config{
		URL: url,

		Connections: 4,

		MaxPipelineBytes: 512 << 10,

		MaxStreamLen: 0,

		AllowPlaintext: false,
	}
}

func (c Config) validate() error {
	switch {
	case c.URL == "":
		return errors.New("redis: missing URL")

	case c.Connections < 1 ||
		c.Connections > 64:
		return errors.New("redis: invalid connection budget")

	case c.MaxPipelineBytes <
		worker.MaxEventBytes+maxCommandOverhead ||
		c.MaxPipelineBytes > 4<<20:
		return errors.New("redis: invalid pipeline byte budget")

	case c.MaxStreamLen < 0:
		return errors.New("redis: invalid retention policy")

	case c.MaxStreamLen > 0 &&
		c.MaxStreamLen < 1000:
		return errors.New("redis: stream retention is too small")
	}

	return nil
}

type Publisher struct {
	client *redis.Client

	maxPipelineBytes int
	maxStreamLen     int64
}

func Open(cfg Config) (*Publisher, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	opts, err := redis.ParseURL(cfg.URL)

	if err != nil {
		// Never include credentials from the URL
		// in a configuration error.
		return nil, errors.New(
			"redis: invalid connection URL",
		)
	}

	if opts.TLSConfig == nil &&
		!cfg.AllowPlaintext {
		return nil, errors.New(
			"redis: TLS is required",
		)
	}

	if opts.TLSConfig != nil {
		tlsCfg := opts.TLSConfig.Clone()

		tlsCfg.MinVersion = max(
			tlsCfg.MinVersion,
			tls.VersionTLS12,
		)

		tlsCfg.InsecureSkipVerify = false

		opts.TLSConfig = tlsCfg
	}

	opts.ClientName = "nexus-ledger-outbox"

	// RESP2 is sufficient for our XADD pipeline.
	opts.Protocol = 2

	// -1 disables automatic command retries.
	//
	// Durable retry scheduling belongs to Relay Engine,
	// not to an invisible Redis client retry loop.
	opts.MaxRetries = -1

	opts.ContextTimeoutEnabled = true

	opts.DialTimeout = time.Second
	opts.ReadTimeout = 1500 * time.Millisecond
	opts.WriteTimeout = 1500 * time.Millisecond

	opts.PoolTimeout = 300 * time.Millisecond

	opts.PoolSize = cfg.Connections
	opts.MaxActiveConns = cfg.Connections

	// No eager connection establishment during startup.
	opts.MinIdleConns = 0

	opts.PoolFIFO = false

	opts.ConnMaxIdleTime = 5 * time.Minute
	opts.ConnMaxLifetime = 30 * time.Minute

	// Starting buffer profile for bounded pipelines.
	opts.ReadBufferSize = 64 << 10
	opts.WriteBufferSize = 64 << 10

	client := redis.NewClient(opts)

	// Intentionally do not require a successful startup PING.
	//
	// Ledger must remain able to commit financial transactions
	// while Redis is temporarily unavailable.
	return &Publisher{
		client: client,

		maxPipelineBytes: cfg.MaxPipelineBytes,
		maxStreamLen:     cfg.MaxStreamLen,
	}, nil
}

func (p *Publisher) Ping(ctx context.Context) error {
	return p.client.Ping(ctx).Err()
}

func (p *Publisher) Close() error {
	return p.client.Close()
}

var _ worker.Publisher = (*Publisher)(nil)
