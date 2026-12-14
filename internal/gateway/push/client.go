package push

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pushv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/push/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/rpc"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

type Client struct {
	conn    *grpc.ClientConn
	push    pushv1.PushServiceClient
	timeout time.Duration
}

func New(
	addr string,
	timeout time.Duration,
	tracerProvider trace.TracerProvider,
	meter metric.Meter,
	opts ...grpc.DialOption,
) (*Client, error) {
	metrics, err := rpc.ClientMetrics(meter)
	if err != nil {
		return nil, err
	}

	opts = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(rpc.ClientTracing(tracerProvider)),
		grpc.WithUnaryInterceptor(metrics),
	}, opts...)

	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("create push service client: %w", err)
	}

	return &Client{conn: conn, push: pushv1.NewPushServiceClient(conn), timeout: timeout}, nil
}

func (c *Client) RequestPosition(ctx context.Context, value model.StaleTrip) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	_, err := c.push.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: value.DriverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": value.ID.String()},
	})
	if err != nil {
		return fmt.Errorf("send push: %w", err)
	}

	return nil
}

func (c *Client) Close() error {
	return c.conn.Close()
}
