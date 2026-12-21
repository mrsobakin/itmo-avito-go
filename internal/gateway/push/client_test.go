package push_test

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mrsobakin/itmo-avito-go/internal/gateway/push"
	pushv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/push/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/breaker"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/ratelimit"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/retry"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

type pushServer struct {
	pushv1.UnimplementedPushServiceServer
	send func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s pushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.send(ctx, req)
}

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type config struct {
	timeout     time.Duration
	maxAttempts int
	meter       *sdkmetric.MeterProvider
	limiter     *Mocklimiter
	breaker     *breaker.Breaker
}

func unlimited(t *testing.T) *Mocklimiter {
	t.Helper()

	limiter := NewMocklimiter(gomock.NewController(t))
	limiter.EXPECT().Wait(gomock.Any()).AnyTimes().Return(nil)

	return limiter
}

func newClient(
	t *testing.T,
	configure func(*config),
	send func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error),
) *push.Client {
	t.Helper()

	cfg := config{timeout: time.Second, maxAttempts: 1, meter: sdkmetric.NewMeterProvider(), limiter: unlimited(t)}
	if configure != nil {
		configure(&cfg)
	}

	if cfg.breaker == nil {
		cfg.breaker = newBreaker(t, 100)
	}

	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, pushServer{send: send})

	go func() { _ = server.Serve(listener) }()

	t.Cleanup(server.Stop)

	client, err := push.New(push.Options{
		Addr:           "passthrough:///bufnet",
		RequestTimeout: cfg.timeout,
		Backoff:        retry.Backoff{Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2},
		MaxAttempts:    cfg.maxAttempts,
	}, push.Deps{
		Limiter:        cfg.limiter,
		Breaker:        cfg.breaker,
		TracerProvider: noop.NewTracerProvider(),
		Meter:          cfg.meter.Meter("test"),
		Logger:         slog.New(slog.DiscardHandler),
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	return client
}

func newBreaker(t *testing.T, failures int) *breaker.Breaker {
	t.Helper()

	b, err := breaker.New(breaker.Options{FailureThreshold: failures, OpenTimeout: time.Minute, SuccessThreshold: 1},
		metricnoop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler))
	require.NoError(t, err)

	return b
}

func accepted(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return &pushv1.SendPushResponse{MessageId: "1", AcceptedAt: timestamppb.Now()}, nil
}

func TestRequestPosition(t *testing.T) {
	value := model.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}

	var got *pushv1.SendPushRequest
	client := newClient(t, nil,
		func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			got = req
			return accepted(ctx, req)
		})

	require.NoError(t, client.RequestPosition(t.Context(), value))

	assert.Equal(t, value.DriverID.String(), got.GetRecipientId())
	assert.Equal(t, pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, got.GetKind())
	assert.Equal(t, map[string]string{"trip_id": value.ID.String()}, got.GetData())
	require.NoError(t, uuid.Validate(got.GetRequestId()))
}

func TestRequestPositionReusesConnection(t *testing.T) {
	requests := map[string]bool{}
	client := newClient(t, nil,
		func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			requests[req.GetRequestId()] = true
			return accepted(ctx, req)
		})

	for range 3 {
		require.NoError(t, client.RequestPosition(t.Context(), model.StaleTrip{}))
	}

	assert.Len(t, requests, 3)
}

func TestRequestPositionStatusCodes(t *testing.T) {
	for _, code := range []codes.Code{
		codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded, codes.InvalidArgument,
	} {
		t.Run(code.String(), func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			client := newClient(t, func(c *config) { c.meter = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)) },
				func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
					return nil, status.Error(code, "push failed")
				})

			err := client.RequestPosition(t.Context(), model.StaleTrip{})

			require.Error(t, err)
			assert.Equal(t, code, status.Code(err))
			assert.Contains(t, err.Error(), code.String())
			assert.Equal(t, []int64{int64(code)}, recordedCodes(t, reader))
		})
	}
}

func TestRequestPositionTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newClient(t, func(c *config) { c.timeout = 10 * time.Millisecond },
			func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				<-ctx.Done()
				return accepted(ctx, req)
			})

		start := time.Now()
		err := client.RequestPosition(t.Context(), model.StaleTrip{})

		assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
		assert.Equal(t, 10*time.Millisecond, time.Since(start))
	})
}

func TestRequestPositionUnavailable(t *testing.T) {
	client, err := push.New(push.Options{
		Addr:           "passthrough:///unreachable",
		RequestTimeout: time.Second,
		MaxAttempts:    1,
	}, push.Deps{
		Limiter:        unlimited(t),
		Breaker:        newBreaker(t, 1),
		TracerProvider: noop.NewTracerProvider(),
		Meter:          metricnoop.NewMeterProvider().Meter("test"),
		Logger:         slog.New(slog.DiscardHandler),
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return nil, net.ErrClosed }),
		},
	})
	require.NoError(t, err)
	defer client.Close()

	err = client.RequestPosition(t.Context(), model.StaleTrip{})

	assert.Equal(t, codes.Unavailable, status.Code(err))
}

func recordedCodes(t *testing.T, reader *sdkmetric.ManualReader) []int64 {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))

	var result []int64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "rpc.client.duration" {
				continue
			}

			for _, point := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				method, _ := point.Attributes.Value("rpc.method")
				assert.Equal(t, "tripgo.push.v1.PushService/SendPush", method.AsString())
				code, _ := point.Attributes.Value(attribute.Key("rpc.grpc.status_code"))
				result = append(result, code.AsInt64())
			}
		}
	}

	return result
}

func TestRequestPositionRetriesTransientErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()

		var (
			ids   []string
			times []time.Duration
		)

		client := newClient(t, func(c *config) { c.maxAttempts = 3 },
			func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				ids = append(ids, req.GetRequestId())
				times = append(times, time.Since(start))

				if len(ids) < 3 {
					return nil, status.Error(codes.Unavailable, "down")
				}

				return accepted(ctx, req)
			})

		require.NoError(t, client.RequestPosition(t.Context(), model.StaleTrip{}))

		assert.Equal(t, []time.Duration{0, 100 * time.Millisecond, 300 * time.Millisecond}, times)
		assert.Len(t, ids, 3)
		assert.Equal(t, ids[0], ids[1])
		assert.Equal(t, ids[0], ids[2])
	})
}

func TestRequestPositionGivesUpAfterMaxAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		client := newClient(t, func(c *config) { c.maxAttempts = 3 },
			func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				calls++
				return nil, status.Error(codes.Unavailable, "down")
			})

		err := client.RequestPosition(t.Context(), model.StaleTrip{})

		assert.Equal(t, codes.Unavailable, status.Code(err))
		assert.Equal(t, 3, calls)
	})
}

func TestRequestPositionDoesNotRetryPermanentErrors(t *testing.T) {
	for _, code := range []codes.Code{codes.InvalidArgument, codes.NotFound, codes.Internal} {
		t.Run(code.String(), func(t *testing.T) {
			calls := 0
			client := newClient(t, func(c *config) { c.maxAttempts = 3 },
				func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
					calls++
					return nil, status.Error(code, "rejected")
				})

			err := client.RequestPosition(t.Context(), model.StaleTrip{})

			assert.Equal(t, code, status.Code(err))
			assert.Equal(t, 1, calls)
		})
	}
}

func TestRequestPositionHonoursRetryAfter(t *testing.T) {
	withHeader := func(ctx context.Context) error {
		if err := grpc.SetHeader(ctx, metadata.Pairs("retry-after", "3")); err != nil {
			return err
		}

		return status.Error(codes.ResourceExhausted, "slow down")
	}

	withTrailer := func(ctx context.Context) error {
		if err := grpc.SetTrailer(ctx, metadata.Pairs("retry-after", "3s")); err != nil {
			return err
		}

		return status.Error(codes.ResourceExhausted, "slow down")
	}

	withRetryInfo := func(context.Context) error {
		st, err := status.New(codes.ResourceExhausted, "slow down").
			WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(3 * time.Second)})
		if err != nil {
			return err
		}

		return st.Err()
	}

	for name, limited := range map[string]func(context.Context) error{
		"header": withHeader, "trailer": withTrailer, "retry info": withRetryInfo,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var times []time.Duration

				client := newClient(t, func(c *config) { c.maxAttempts = 2 },
					func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
						times = append(times, time.Since(start))
						if len(times) == 1 {
							return nil, limited(ctx)
						}

						return accepted(ctx, req)
					})

				require.NoError(t, client.RequestPosition(t.Context(), model.StaleTrip{}))
				assert.Equal(t, []time.Duration{0, 3 * time.Second}, times)
			})
		})
	}
}

func TestRequestPositionStopsAtTaskDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		client := newClient(t, func(c *config) { c.maxAttempts = 10 },
			func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				calls++
				return nil, status.Error(codes.Unavailable, "down")
			})

		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()

		start := time.Now()
		err := client.RequestPosition(ctx, model.StaleTrip{})

		assert.Equal(t, codes.Unavailable, status.Code(err))
		assert.Equal(t, 3, calls)
		assert.Equal(t, 300*time.Millisecond, time.Since(start))
	})
}

func TestRequestPositionOpenBreakerSkipsNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		client := newClient(t, func(c *config) {
			c.maxAttempts = 3
			c.breaker = newBreaker(t, 1)
		}, func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			calls++
			return nil, status.Error(codes.Unavailable, "down")
		})

		start := time.Now()

		assert.Equal(t, codes.Unavailable, status.Code(client.RequestPosition(t.Context(), model.StaleTrip{})))
		assert.Equal(t, 3, calls)
		assert.Equal(t, 300*time.Millisecond, time.Since(start))

		require.ErrorIs(t, client.RequestPosition(t.Context(), model.StaleTrip{}), breaker.ErrOpen)
		assert.Equal(t, 3, calls)
		assert.Equal(t, 300*time.Millisecond, time.Since(start))
	})
}

func TestRequestPositionRecoveredByRetryKeepsBreakerClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBreaker(t, 1)
		calls := 0
		client := newClient(t, func(c *config) {
			c.maxAttempts = 3
			c.breaker = b
		}, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			calls++
			if calls%2 == 1 {
				return nil, status.Error(codes.Unavailable, "flaky")
			}

			return accepted(ctx, req)
		})

		for range 3 {
			require.NoError(t, client.RequestPosition(t.Context(), model.StaleTrip{}))
		}

		assert.Equal(t, 6, calls)
		assert.Equal(t, breaker.Closed, b.State(t.Context()))
	})
}

func TestRequestPositionCutAfterRealFailuresOpensBreaker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBreaker(t, 1)
		client := newClient(t, func(c *config) {
			c.maxAttempts = 3
			c.breaker = b
		}, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			<-ctx.Done()
			return accepted(ctx, req)
		})

		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()

		assert.Equal(t, codes.DeadlineExceeded, status.Code(client.RequestPosition(ctx, model.StaleTrip{})))
		assert.Equal(t, breaker.Open, b.State(t.Context()))
	})
}

func TestRequestPositionBreakerOutcomes(t *testing.T) {
	tests := []struct {
		code codes.Code
		want breaker.State
	}{
		{codes.Unavailable, breaker.Open},
		{codes.DeadlineExceeded, breaker.Open},
		{codes.Internal, breaker.Open},
		{codes.Unknown, breaker.Open},
		{codes.ResourceExhausted, breaker.Closed},
		{codes.InvalidArgument, breaker.Closed},
		{codes.NotFound, breaker.Closed},
	}

	for _, tt := range tests {
		t.Run(tt.code.String(), func(t *testing.T) {
			b := newBreaker(t, 2)
			client := newClient(t, func(c *config) { c.breaker = b },
				func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
					return nil, status.Error(tt.code, "failed")
				})

			for range 2 {
				assert.Equal(t, tt.code, status.Code(client.RequestPosition(t.Context(), model.StaleTrip{})))
			}

			assert.Equal(t, tt.want, b.State(t.Context()))
		})
	}
}

func TestRequestPositionCutByTaskBudgetDoesNotOpenBreaker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBreaker(t, 1)
		client := newClient(t, func(c *config) { c.breaker = b },
			func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				<-ctx.Done()
				return accepted(ctx, req)
			})

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		assert.Equal(t, codes.DeadlineExceeded, status.Code(client.RequestPosition(ctx, model.StaleTrip{})))
		assert.Equal(t, breaker.Closed, b.State(t.Context()))

		assert.Equal(t, codes.DeadlineExceeded, status.Code(client.RequestPosition(t.Context(), model.StaleTrip{})))
		assert.Equal(t, breaker.Open, b.State(t.Context()))
	})
}

func TestRequestPositionLimiterRejection(t *testing.T) {
	b := newBreaker(t, 1)
	calls := 0
	client := newClient(t, func(c *config) {
		c.maxAttempts = 3
		c.breaker = b
		c.limiter = NewMocklimiter(gomock.NewController(t))
		c.limiter.EXPECT().Wait(gomock.Any()).Return(ratelimit.ErrLimited)
	}, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		calls++
		return accepted(ctx, req)
	})

	err := client.RequestPosition(t.Context(), model.StaleTrip{})

	require.ErrorIs(t, err, ratelimit.ErrLimited)
	assert.Equal(t, 0, calls)
	assert.Equal(t, breaker.Closed, b.State(t.Context()))
}
