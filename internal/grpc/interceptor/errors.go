package interceptor

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	"github.com/mrsobakin/itmo-avito-go/internal/grpc/domainerror"
)

func Errors(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		st := domainerror.Status(err)

		attrs := []slog.Attr{
			slog.String("method", info.FullMethod),
			slog.String("code", st.Code().String()),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		}

		level := slog.LevelInfo
		if st.Code() == codes.Internal {
			level = slog.LevelError
			attrs = append(attrs, slog.String("error", err.Error()))
			trace.SpanFromContext(ctx).RecordError(err)
		}

		logger.LogAttrs(ctx, level, "rpc handled", attrs...)

		return resp, st.Err()
	}
}
