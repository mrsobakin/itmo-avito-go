package push

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/push/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/breaker"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/retry"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/rpc"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

const retryAfterKey = "retry-after"

type Options struct {
	Addr           string
	RequestTimeout time.Duration
	Backoff        retry.Backoff
	MaxAttempts    int
}

type Deps struct {
	Limiter        limiter
	Breaker        circuitBreaker
	TracerProvider trace.TracerProvider
	Meter          metric.Meter
	Logger         *slog.Logger
	DialOptions    []grpc.DialOption
}

type Client struct {
	conn    *grpc.ClientConn
	push    pushv1.PushServiceClient
	timeout time.Duration
	limiter limiter
	breaker circuitBreaker
	retrier retry.Retrier
}

func New(opts Options, deps Deps) (*Client, error) {
	metrics, err := rpc.ClientMetrics(deps.Meter)
	if err != nil {
		return nil, err
	}

	dialOptions := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(rpc.ClientTracing(deps.TracerProvider)),
		grpc.WithUnaryInterceptor(metrics),
	}, deps.DialOptions...)

	conn, err := grpc.NewClient(opts.Addr, dialOptions...)
	if err != nil {
		return nil, fmt.Errorf("create push service client: %w", err)
	}

	return &Client{
		conn:    conn,
		push:    pushv1.NewPushServiceClient(conn),
		timeout: opts.RequestTimeout,
		limiter: deps.Limiter,
		breaker: deps.Breaker,
		retrier: retry.Retrier{
			Backoff:     opts.Backoff,
			MaxAttempts: opts.MaxAttempts,
			Classify:    classify,
			OnRetry: func(ctx context.Context, err error, attempt int, delay time.Duration) {
				deps.Logger.WarnContext(ctx, "push request failed, retrying",
					"attempt", attempt, "delay", delay.String(), "error", err)
			},
		},
	}, nil
}

func (c *Client) RequestPosition(ctx context.Context, value model.StaleTrip) error {
	req := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: value.DriverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": value.ID.String()},
	}

	done, err := c.breaker.Allow(ctx)
	if err != nil {
		return fmt.Errorf("send push: %w", err)
	}

	result := breaker.Ignored

	err = c.retrier.Do(ctx, func(ctx context.Context) error {
		outcome, err := c.send(ctx, req)
		if outcome != breaker.Ignored {
			result = outcome
		}

		return err
	})
	done(result)

	if err != nil {
		return fmt.Errorf("send push: %w", err)
	}

	return nil
}

func (c *Client) send(ctx context.Context, req *pushv1.SendPushRequest) (breaker.Outcome, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return breaker.Ignored, err
	}

	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	var header, trailer metadata.MD
	_, err := c.push.SendPush(callCtx, req, grpc.Header(&header), grpc.Trailer(&trailer))

	result := outcome(err)
	if ctx.Err() != nil {
		result = breaker.Ignored
	}

	if err != nil {
		return result, &callError{err: err, retryAfter: retryAfter(err, metadata.Join(header, trailer))}
	}

	return result, nil
}

func (c *Client) Close() error {
	return c.conn.Close()
}

type callError struct {
	err        error
	retryAfter time.Duration
}

func (e *callError) Error() string {
	return e.err.Error()
}

func (e *callError) Unwrap() error {
	return e.err
}

func classify(err error) retry.Decision {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
	default:
		return retry.Decision{}
	}

	decision := retry.Decision{Retry: true}
	if callErr, ok := errors.AsType[*callError](err); ok {
		decision.After = callErr.retryAfter
	}

	return decision
}

func outcome(err error) breaker.Outcome {
	switch status.Code(err) {
	case codes.OK:
		return breaker.Success
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.Unknown, codes.DataLoss:
		return breaker.Failure
	case codes.Canceled, codes.ResourceExhausted:
		return breaker.Ignored
	default:
		return breaker.Success
	}
}

func retryAfter(err error, md metadata.MD) time.Duration {
	if status.Code(err) != codes.ResourceExhausted {
		return 0
	}

	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.RetryInfo); ok && info.GetRetryDelay() != nil {
			return info.GetRetryDelay().AsDuration()
		}
	}

	values := md.Get(retryAfterKey)
	if len(values) == 0 {
		return 0
	}

	if seconds, err := strconv.Atoi(values[0]); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}

	if delay, err := time.ParseDuration(values[0]); err == nil && delay > 0 {
		return delay
	}

	return 0
}
