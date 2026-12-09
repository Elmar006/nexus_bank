package grpctransport

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ledgerv1 "github.com/Elmar006/nexus-bank/api/gen/nexus/ledger/v1"
	"github.com/Elmar006/nexus-bank/services/ledger/internal/service"
)

func isFinancialWrite(method string) bool {
	switch method {
	case ledgerv1.LedgerService_CreateAccount_FullMethodName,
		ledgerv1.LedgerService_SetAccountStatus_FullMethodName,
		ledgerv1.LedgerService_ExecuteTransfer_FullMethodName,
		ledgerv1.LedgerService_Deposit_FullMethodName:
		return true

	default:
		return false
	}
}

func loggingInterceptor(
	logger *slog.Logger,
	slowThreshold time.Duration,
) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()

		response, err := handler(ctx, req)

		elapsed := time.Since(start)
		code := status.Code(err)

		level := slog.LevelDebug

		// Avoid info-level logging for every successful RPC.
		// Per-request logging can dominate latency at high QPS.
		switch {
		case code == codes.Internal:
			level = slog.LevelError

		case elapsed >= slowThreshold:
			level = slog.LevelWarn
		}

		if logger.Enabled(ctx, level) {
			logger.LogAttrs(
				ctx,
				level,
				"ledger rpc",

				slog.String(
					"method",
					info.FullMethod,
				),

				slog.Int(
					"status_code",
					int(code),
				),

				slog.Duration(
					"duration",
					elapsed,
				),
			)
		}

		return response, err
	}
}

func recoveryInterceptor(
	logger *slog.Logger,
) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (
		response any,
		err error,
	) {
		defer func() {
			if recovered := recover(); recovered != nil {
				// Do not expose raw panic contents:
				// they may contain internal or sensitive data.
				logger.ErrorContext(
					ctx,
					"ledger rpc panic",
					slog.String(
						"method",
						info.FullMethod,
					),
				)

				response = nil

				if isFinancialWrite(info.FullMethod) {
					err = writeResultError()
					return
				}

				err = status.Error(
					codes.Internal,
					"internal service error",
				)
			}
		}()

		return handler(ctx, req)
	}
}

func deadlineInterceptor(
	maximum time.Duration,
) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, rpcError(err)
		}

		// Reuse a sufficiently short upstream deadline.
		// This avoids an unnecessary additional timer.
		if deadline, ok := ctx.Deadline(); ok {
			if time.Until(deadline) <= maximum {
				return handler(ctx, req)
			}
		}

		ctx, cancel := context.WithTimeout(
			ctx,
			maximum,
		)
		defer cancel()

		return handler(ctx, req)
	}
}

func admissionInterceptor(
	maxConcurrent int,
) grpc.UnaryServerInterceptor {
	slots := make(chan struct{}, maxConcurrent)

	return func(
		ctx context.Context,
		req any,
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, rpcError(err)
		}

		select {
		case slots <- struct{}{}:
			defer func() {
				<-slots
			}()

		case <-ctx.Done():
			return nil, rpcError(ctx.Err())

		default:
			return nil, rpcError(
				service.ErrOverloaded,
			)
		}

		return handler(ctx, req)
	}
}

func authenticationInterceptor(
	auth *authenticator,
) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		caller, err := auth.authenticate(
			ctx,
			info.FullMethod,
		)

		if err != nil {
			return nil, rpcError(err)
		}

		return handler(
			contextWithCaller(ctx, caller),
			req,
		)
	}
}

// Ledger currently exposes unary RPCs only.
//
// Fail closed if a streaming service is accidentally
// registered without a streaming authentication policy.
func rejectStreamingRPC(
	_ any,
	_ grpc.ServerStream,
	_ *grpc.StreamServerInfo,
	_ grpc.StreamHandler,
) error {
	return status.Error(
		codes.Unimplemented,
		"streaming RPCs are not enabled",
	)
}
