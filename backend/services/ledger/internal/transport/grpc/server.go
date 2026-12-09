package grpctransport

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/netutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	ledgerv1 "github.com/Elmar006/nexus-bank/api/gen/nexus/ledger/v1"
)

type Config struct {
	MaxReceiveBytes int
	MaxSendBytes    int
	MaxHeaderBytes  uint32

	MaxConcurrentStreams uint32
	MaxConnections       int
	IngressConcurrency   int

	RPCDeadline      time.Duration
	HandshakeTimeout time.Duration
	SlowRPCThreshold time.Duration

	// Production requires mutually authenticated TLS.
	TLSConfig *tls.Config

	// Explicitly enabled only for local development.
	InsecureDevelopment bool

	// Allows insecure development inside a private,
	// non-published Docker network.
	//
	// Network isolation must be guaranteed by deployment.
	AllowInsecurePrivateNetwork bool
}

func DefaultConfig() Config {
	return Config{
		MaxReceiveBytes: 64 << 10,
		MaxSendBytes:    2 << 20,
		MaxHeaderBytes:  16 << 10,

		MaxConcurrentStreams: 128,
		MaxConnections:       32,
		IngressConcurrency:   128,

		RPCDeadline:      5 * time.Second,
		HandshakeTimeout: 5 * time.Second,
		SlowRPCThreshold: 250 * time.Millisecond,

		InsecureDevelopment: false,
	}
}

func (c Config) validate() error {
	switch {
	case c.MaxReceiveBytes < 1024 ||
		c.MaxReceiveBytes > 1<<20:
		return errors.New("invalid receive message limit")

	case c.MaxSendBytes < 64<<10 ||
		c.MaxSendBytes > 16<<20:
		return errors.New("invalid send message limit")

	case c.MaxHeaderBytes < 12<<10 ||
		c.MaxHeaderBytes > 64<<10:
		return errors.New("invalid header size limit")

	case c.MaxConcurrentStreams < 1 ||
		c.MaxConcurrentStreams > 1024:
		return errors.New("invalid concurrent stream limit")

	case c.MaxConnections < 1 ||
		c.MaxConnections > 4096:
		return errors.New("invalid connection limit")

	case c.IngressConcurrency < 1 ||
		c.IngressConcurrency > 4096:
		return errors.New("invalid RPC concurrency limit")

	case c.RPCDeadline <= 0 ||
		c.RPCDeadline > time.Minute:
		return errors.New("invalid RPC deadline")

	case c.HandshakeTimeout <= 0 ||
		c.HandshakeTimeout > 30*time.Second:
		return errors.New("invalid handshake timeout")

	case c.SlowRPCThreshold <= 0:
		return errors.New("invalid slow RPC threshold")

	case c.TLSConfig == nil &&
		!c.InsecureDevelopment:
		return errors.New("mTLS configuration is required")

	case c.TLSConfig != nil &&
		c.InsecureDevelopment:
		return errors.New("ambiguous transport security mode")

	case c.AllowInsecurePrivateNetwork &&
		!c.InsecureDevelopment:
		return errors.New("invalid development network configuration")
	}

	return nil
}

type Server struct {
	grpc *grpc.Server
	cfg  Config

	started atomic.Bool

	drainOnce sync.Once
	forceOnce sync.Once

	drained chan struct{}
}

func NewServer(
	cfg Config,
	app Application,
	authCfg AuthConfig,
	logger *slog.Logger,
) (*Server, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	if app == nil {
		return nil, errors.New(
			"ledger application is required",
		)
	}

	if logger == nil {
		logger = slog.Default()
	}

	auth, err := newAuthenticator(
		authCfg,
		cfg.InsecureDevelopment,
	)

	if err != nil {
		return nil, err
	}

	options := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(
			cfg.MaxReceiveBytes,
		),

		grpc.MaxSendMsgSize(
			cfg.MaxSendBytes,
		),

		grpc.MaxHeaderListSize(
			cfg.MaxHeaderBytes,
		),

		grpc.MaxConcurrentStreams(
			cfg.MaxConcurrentStreams,
		),

		grpc.ConnectionTimeout(
			cfg.HandshakeTimeout,
		),

		// These are transport read/write buffers,
		// not HTTP/2 flow-control windows.
		grpc.ReadBufferSize(32 << 10),
		grpc.WriteBufferSize(32 << 10),

		grpc.KeepaliveParams(
			keepalive.ServerParameters{
				MaxConnectionIdle: 15 * time.Minute,

				Time:    2 * time.Minute,
				Timeout: 20 * time.Second,
			},
		),

		grpc.KeepaliveEnforcementPolicy(
			keepalive.EnforcementPolicy{
				MinTime: time.Minute,

				PermitWithoutStream: false,
			},
		),

		grpc.ChainUnaryInterceptor(
			loggingInterceptor(
				logger,
				cfg.SlowRPCThreshold,
			),

			recoveryInterceptor(logger),

			deadlineInterceptor(
				cfg.RPCDeadline,
			),

			admissionInterceptor(
				cfg.IngressConcurrency,
			),

			authenticationInterceptor(auth),
		),

		grpc.StreamInterceptor(
			rejectStreamingRPC,
		),
	}

	if !cfg.InsecureDevelopment {
		tlsCfg, err := secureTLSConfig(
			cfg.TLSConfig,
		)

		if err != nil {
			return nil, err
		}

		options = append(
			options,
			grpc.Creds(
				credentials.NewTLS(tlsCfg),
			),
		)
	}

	grpcServer := grpc.NewServer(options...)

	handler := newHandler(
		app,
		cfg.MaxSendBytes,
	)

	ledgerv1.RegisterLedgerServiceServer(
		grpcServer,
		handler,
	)

	return &Server{
		grpc: grpcServer,
		cfg:  cfg,

		drained: make(chan struct{}),
	}, nil
}

func secureTLSConfig(
	input *tls.Config,
) (*tls.Config, error) {
	if input == nil {
		return nil, errors.New(
			"missing TLS configuration",
		)
	}

	if input.ClientCAs == nil {
		return nil, errors.New(
			"trusted client CA is required",
		)
	}

	if len(input.Certificates) == 0 &&
		input.GetCertificate == nil {
		return nil, errors.New(
			"server certificate is required",
		)
	}

	// A dynamically selected tls.Config could accidentally
	// replace the mandatory client certificate policy.
	if input.GetConfigForClient != nil {
		return nil, errors.New(
			"dynamic TLS configuration is not supported",
		)
	}

	cfg := input.Clone()

	cfg.ClientCAs = input.ClientCAs.Clone()

	cfg.MinVersion = tls.VersionTLS13

	if cfg.MaxVersion != 0 &&
		cfg.MaxVersion < cfg.MinVersion {
		return nil, errors.New(
			"TLS 1.3 is required",
		)
	}

	cfg.ClientAuth = tls.RequireAndVerifyClientCert

	cfg.NextProtos = []string{"h2"}

	return cfg, nil
}

// ListenTCP uses the native Go networking stack.
//
// On Linux, network I/O is integrated with the runtime poller.
// No custom blocking socket loops or manual epoll management.
func ListenTCP(
	ctx context.Context,
	address string,
) (net.Listener, error) {
	lc := net.ListenConfig{
		KeepAlive: 30 * time.Second,
	}

	return lc.Listen(
		ctx,
		"tcp",
		address,
	)
}

func (s *Server) Serve(
	listener net.Listener,
) error {
	if listener == nil {
		return errors.New("nil listener")
	}

	if s.cfg.InsecureDevelopment &&
		!s.cfg.AllowInsecurePrivateNetwork {

		switch addr := listener.Addr().(type) {
		case *net.TCPAddr:
			if !addr.IP.IsLoopback() {
				return errors.New(
					"insecure development requires loopback",
				)
			}

		default:
			// Local Unix sockets and in-memory test listeners.
			switch listener.Addr().Network() {
			case "unix", "bufconn":
			default:
				return errors.New(
					"unsupported insecure listener",
				)
			}
		}
	}

	if !s.started.CompareAndSwap(false, true) {
		return errors.New(
			"gRPC server has already been started",
		)
	}

	limited := netutil.LimitListener(
		listener,
		s.cfg.MaxConnections,
	)

	err := s.grpc.Serve(limited)

	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}

	return err
}

// Shutdown initiates graceful HTTP/2 draining.
//
// Existing RPCs may complete while new work is rejected.
// When the deadline expires, forcefully close the transport.
func (s *Server) Shutdown(
	ctx context.Context,
) error {
	s.drainOnce.Do(func() {
		go func() {
			s.grpc.GracefulStop()

			close(s.drained)
		}()
	})

	select {
	case <-s.drained:
		return nil

	case <-ctx.Done():
		s.forceOnce.Do(
			s.grpc.Stop,
		)

		return ctx.Err()
	}
}
