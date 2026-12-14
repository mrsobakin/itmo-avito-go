package push_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mrsobakin/itmo-avito-go/internal/gateway/push"
	pushv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/push/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

type pushServer struct {
	pushv1.UnimplementedPushServiceServer
	send func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s pushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.send(ctx, req)
}

func newClient(
	t *testing.T,
	timeout time.Duration,
	meter *sdkmetric.MeterProvider,
	send func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error),
) *push.Client {
	t.Helper()

	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, pushServer{send: send})

	go func() { _ = server.Serve(listener) }()

	t.Cleanup(server.Stop)

	client, err := push.New("passthrough:///bufnet", timeout, noop.NewTracerProvider(), meter.Meter("test"),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	return client
}

func accepted(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return &pushv1.SendPushResponse{MessageId: "1", AcceptedAt: timestamppb.Now()}, nil
}

func TestRequestPosition(t *testing.T) {
	value := model.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}

	var got *pushv1.SendPushRequest
	client := newClient(t, time.Second, sdkmetric.NewMeterProvider(),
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
	client := newClient(t, time.Second, sdkmetric.NewMeterProvider(),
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
			client := newClient(t, time.Second, sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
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
	release := make(chan struct{})
	client := newClient(t, 10*time.Millisecond, sdkmetric.NewMeterProvider(),
		func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			select {
			case <-release:
			case <-ctx.Done():
			}

			return accepted(ctx, req)
		})
	defer close(release)

	err := client.RequestPosition(t.Context(), model.StaleTrip{})

	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
}

func TestRequestPositionUnavailable(t *testing.T) {
	client, err := push.New("passthrough:///unreachable", time.Second, noop.NewTracerProvider(),
		metricnoop.NewMeterProvider().Meter("test"),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return nil, net.ErrClosed }))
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
