package rpc

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

func ServerTracing(tracerProvider trace.TracerProvider) stats.Handler {
	return otelgrpc.NewServerHandler(tracingOptions(tracerProvider)...)
}

func ClientTracing(tracerProvider trace.TracerProvider) stats.Handler {
	return otelgrpc.NewClientHandler(tracingOptions(tracerProvider)...)
}

func ServerMetrics(meter metric.Meter) (grpc.UnaryServerInterceptor, error) {
	duration, err := newDuration(meter, "rpc.server.duration", "Duration of incoming gRPC calls.")
	if err != nil {
		return nil, err
	}

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		record(ctx, duration, info.FullMethod, start, err)

		return resp, err
	}, nil
}

func ClientMetrics(meter metric.Meter) (grpc.UnaryClientInterceptor, error) {
	duration, err := newDuration(meter, "rpc.client.duration", "Duration of outgoing gRPC calls.")
	if err != nil {
		return nil, err
	}

	return func(
		ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		start := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		record(ctx, duration, method, start, err)

		return err
	}, nil
}

func tracingOptions(tracerProvider trace.TracerProvider) []otelgrpc.Option {
	return []otelgrpc.Option{
		otelgrpc.WithTracerProvider(tracerProvider),
		otelgrpc.WithMeterProvider(noop.NewMeterProvider()),
		otelgrpc.WithPropagators(propagation.TraceContext{}),
	}
}

func newDuration(meter metric.Meter, name, description string) (metric.Float64Histogram, error) {
	duration, err := meter.Float64Histogram(name,
		metric.WithUnit("s"),
		metric.WithDescription(description),
		metric.WithExplicitBucketBoundaries(durationBuckets...))
	if err != nil {
		return nil, fmt.Errorf("create %s histogram: %w", name, err)
	}

	return duration, nil
}

func record(ctx context.Context, duration metric.Float64Histogram, method string, start time.Time, err error) {
	duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
		semconv.RPCMethod(strings.TrimPrefix(method, "/")),
		attribute.Int("rpc.grpc.status_code", int(status.Code(err))),
	))
}
