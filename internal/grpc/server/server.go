package server

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/trip/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/interceptor"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/addposition"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/create"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/finish"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/get"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/listpositions"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/rpc"
)

type Handlers struct {
	Create        *create.Handler
	Get           *get.Handler
	Finish        *finish.Handler
	AddPosition   *addposition.Handler
	ListPositions *listpositions.Handler
}

type Telemetry struct {
	Logger         *slog.Logger
	TracerProvider trace.TracerProvider
	Meter          metric.Meter
}

type Server struct {
	*grpc.Server
	health *health.Server
}

func New(handlers Handlers, telemetry Telemetry) (*Server, error) {
	metrics, err := rpc.ServerMetrics(telemetry.Meter)
	if err != nil {
		return nil, err
	}

	s := &Server{
		Server: grpc.NewServer(
			grpc.StatsHandler(rpc.ServerTracing(telemetry.TracerProvider)),
			grpc.ChainUnaryInterceptor(
				metrics,
				interceptor.Recover(telemetry.Logger),
				interceptor.Errors(telemetry.Logger),
			),
		),
		health: health.NewServer(),
	}

	tripv1.RegisterTripServiceServer(s.Server, service{h: handlers})
	healthv1.RegisterHealthServer(s.Server, s.health)
	reflection.Register(s.Server)

	s.health.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)

	return s, nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.health.Shutdown()

	done := make(chan struct{})
	go func() {
		s.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.Stop()
		<-done

		return ctx.Err()
	}
}

type service struct {
	tripv1.UnimplementedTripServiceServer
	h Handlers
}

func (s service) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.h.Create.Handle(ctx, req)
}

func (s service) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.h.Get.Handle(ctx, req)
}

func (s service) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.h.Finish.Handle(ctx, req)
}

func (s service) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.h.AddPosition.Handle(ctx, req)
}

func (s service) ListPositions(
	ctx context.Context, req *tripv1.ListPositionsRequest,
) (*tripv1.ListPositionsResponse, error) {
	return s.h.ListPositions.Handle(ctx, req)
}
