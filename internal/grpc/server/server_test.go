package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mrsobakin/itmo-avito-go/internal/domain/trip"
	tripv1 "github.com/mrsobakin/itmo-avito-go/internal/generated/trip/v1"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/server"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/addposition"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/create"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/finish"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/get"
	"github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/listpositions"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/telemetry"
	"github.com/mrsobakin/itmo-avito-go/internal/model"
)

const (
	methodCreateTrip    = "CreateTrip"
	methodGetTrip       = "GetTrip"
	methodFinishTrip    = "FinishTrip"
	methodAddPosition   = "AddPosition"
	methodListPositions = "ListPositions"

	invalidUUID = "nope"
	tripIDField = "trip_id"
)

var now = time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)

type env struct {
	trips   *Mocktrips
	client  tripv1.TripServiceClient
	conn    *grpc.ClientConn
	server  *server.Server
	logs    *bytes.Buffer
	spans   *tracetest.SpanRecorder
	metrics *sdkmetric.ManualReader
}

func newEnv(t *testing.T) env {
	t.Helper()

	e := env{
		trips:   NewMocktrips(gomock.NewController(t)),
		logs:    &bytes.Buffer{},
		spans:   tracetest.NewSpanRecorder(),
		metrics: sdkmetric.NewManualReader(),
	}

	var err error
	e.server, err = server.New(server.Handlers{
		Create:        create.New(e.trips),
		Get:           get.New(e.trips),
		Finish:        finish.New(e.trips),
		AddPosition:   addposition.New(e.trips),
		ListPositions: listpositions.New(e.trips),
	}, server.Telemetry{
		Logger:         telemetry.NewLogger(e.logs, slog.LevelInfo, "trip-service"),
		TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(e.spans)),
		Meter:          sdkmetric.NewMeterProvider(sdkmetric.WithReader(e.metrics)).Meter("test"),
	})
	require.NoError(t, err)

	listener := bufconn.Listen(1 << 20)
	go func() { _ = e.server.Serve(listener) }()

	t.Cleanup(e.server.Stop)

	e.conn, err = grpc.NewClient("passthrough:///bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.conn.Close() })

	e.client = tripv1.NewTripServiceClient(e.conn)

	return e
}

func (e env) logRecords(t *testing.T) []map[string]any {
	t.Helper()

	var records []map[string]any
	for line := range strings.Lines(e.logs.String()) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		records = append(records, record)
	}

	return records
}

func activeTrip() trip.Trip {
	return trip.Trip{
		ID:         uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		StartPoint: trip.Coordinates{Latitude: 55.75, Longitude: 37.61},
		EndPoint:   trip.Coordinates{Latitude: 59.93, Longitude: 30.33},
		Price:      1500,
		Status:     trip.StatusActive,
		StartedAt:  now,
	}
}

type call struct {
	name   string
	expect func(m *Mocktrips) *gomock.Call
	invoke func(ctx context.Context, c tripv1.TripServiceClient) (proto.Message, error)
}

func calls(value trip.Trip) []call {
	position := trip.Position{ID: 1, TripID: value.ID, Coordinates: value.StartPoint, RecordedAt: now}

	return []call{
		{
			name: methodCreateTrip,
			expect: func(m *Mocktrips) *gomock.Call {
				return m.EXPECT().Create(gomock.Any(), model.CreateTripInput{Params: trip.Params{
					UserID: value.UserID, DriverID: value.DriverID,
					StartPoint: value.StartPoint, EndPoint: value.EndPoint, Price: value.Price,
				}})
			},
			invoke: func(ctx context.Context, c tripv1.TripServiceClient) (proto.Message, error) {
				return c.CreateTrip(ctx, &tripv1.CreateTripRequest{
					UserId:     value.UserID.String(),
					DriverId:   value.DriverID.String(),
					StartPoint: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
					EndPoint:   &tripv1.Coordinates{Latitude: 59.93, Longitude: 30.33},
					Price:      1500,
				})
			},
		},
		{
			name:   methodGetTrip,
			expect: func(m *Mocktrips) *gomock.Call { return m.EXPECT().Get(gomock.Any(), value.ID) },
			invoke: func(ctx context.Context, c tripv1.TripServiceClient) (proto.Message, error) {
				return c.GetTrip(ctx, &tripv1.GetTripRequest{TripId: value.ID.String()})
			},
		},
		{
			name:   methodFinishTrip,
			expect: func(m *Mocktrips) *gomock.Call { return m.EXPECT().Finish(gomock.Any(), value.ID) },
			invoke: func(ctx context.Context, c tripv1.TripServiceClient) (proto.Message, error) {
				return c.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: value.ID.String()})
			},
		},
		{
			name: methodAddPosition,
			expect: func(m *Mocktrips) *gomock.Call {
				return m.EXPECT().Save(gomock.Any(), model.SavePositionInput{
					TripID: value.ID, Coordinates: position.Coordinates, RecordedAt: now,
				})
			},
			invoke: func(ctx context.Context, c tripv1.TripServiceClient) (proto.Message, error) {
				return c.AddPosition(ctx, &tripv1.AddPositionRequest{
					TripId:      value.ID.String(),
					Coordinates: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
					RecordedAt:  timestamppb.New(now),
				})
			},
		},
		{
			name:   methodListPositions,
			expect: func(m *Mocktrips) *gomock.Call { return m.EXPECT().List(gomock.Any(), value.ID) },
			invoke: func(ctx context.Context, c tripv1.TripServiceClient) (proto.Message, error) {
				return c.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: value.ID.String()})
			},
		},
	}
}

func TestMethodsSucceed(t *testing.T) {
	value := activeTrip()
	position := trip.Position{ID: 1, TripID: value.ID, Coordinates: value.StartPoint, RecordedAt: now}
	results := map[string][]any{
		methodCreateTrip:    {model.CreateTripResult{Trip: value, Created: true}, nil},
		methodGetTrip:       {value, nil},
		methodFinishTrip:    {value, nil},
		methodAddPosition:   {position, nil},
		methodListPositions: {[]trip.Position{position}, nil},
	}

	wantTrip := &tripv1.Trip{
		Id:         value.ID.String(),
		UserId:     value.UserID.String(),
		DriverId:   value.DriverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
		EndPoint:   &tripv1.Coordinates{Latitude: 59.93, Longitude: 30.33},
		Price:      1500,
		Status:     tripv1.TripStatus_TRIP_STATUS_ACTIVE,
		StartedAt:  timestamppb.New(now),
	}
	wantPosition := &tripv1.Position{
		Id:          1,
		TripId:      value.ID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 55.75, Longitude: 37.61},
		RecordedAt:  timestamppb.New(now),
	}
	want := map[string]proto.Message{
		methodCreateTrip:    wantTrip,
		methodGetTrip:       wantTrip,
		methodFinishTrip:    wantTrip,
		methodAddPosition:   wantPosition,
		methodListPositions: &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{wantPosition}},
	}

	for _, c := range calls(value) {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			c.expect(e.trips).Return(results[c.name]...)

			got, err := c.invoke(t.Context(), e.client)

			require.NoError(t, err)
			assert.True(t, proto.Equal(want[c.name], got), "got %v", got)
		})
	}
}

func TestMethodsMapDomainErrors(t *testing.T) {
	errorsTable := []struct {
		name string
		err  error
		code codes.Code
	}{
		{name: "validation", err: &trip.ValidationError{Field: "price", Reason: "must be non-negative"}, code: codes.InvalidArgument},
		{name: "not found", err: trip.ErrTripNotFound, code: codes.NotFound},
		{name: "completed", err: trip.ErrTripCompleted, code: codes.FailedPrecondition},
		{name: "driver busy", err: trip.ErrDriverBusy, code: codes.AlreadyExists},
		{name: "internal", err: errors.New("connection refused"), code: codes.Internal},
	}

	zero := map[string]any{
		methodCreateTrip:    model.CreateTripResult{},
		methodGetTrip:       trip.Trip{},
		methodFinishTrip:    trip.Trip{},
		methodAddPosition:   trip.Position{},
		methodListPositions: []trip.Position(nil),
	}

	for _, c := range calls(activeTrip()) {
		for _, tt := range errorsTable {
			t.Run(c.name+"/"+tt.name, func(t *testing.T) {
				e := newEnv(t)
				c.expect(e.trips).Return(zero[c.name], tt.err)

				_, err := c.invoke(t.Context(), e.client)

				assert.Equal(t, tt.code, status.Code(err))
				assert.NotContains(t, err.Error(), "connection refused")
			})
		}
	}
}

func TestInvalidRequestsAreRejected(t *testing.T) {
	id := uuid.NewString()
	coordinates := &tripv1.Coordinates{Latitude: 1, Longitude: 2}

	tests := []struct {
		name   string
		field  string
		invoke func(ctx context.Context, c tripv1.TripServiceClient) error
	}{
		{name: "create bad user", field: "user_id", invoke: func(ctx context.Context, c tripv1.TripServiceClient) error {
			_, err := c.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: invalidUUID, DriverId: id})
			return err
		}},
		{name: "create bad driver", field: "driver_id", invoke: func(ctx context.Context, c tripv1.TripServiceClient) error {
			_, err := c.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: id})
			return err
		}},
		{name: "create no start", field: "start_point", invoke: func(ctx context.Context, c tripv1.TripServiceClient) error {
			_, err := c.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: id, DriverId: id, EndPoint: coordinates})
			return err
		}},
		{name: "create no end", field: "end_point", invoke: func(ctx context.Context, c tripv1.TripServiceClient) error {
			_, err := c.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: id, DriverId: id, StartPoint: coordinates})
			return err
		}},
		{name: "get bad id", field: tripIDField, invoke: func(ctx context.Context, c tripv1.TripServiceClient) error {
			_, err := c.GetTrip(ctx, &tripv1.GetTripRequest{TripId: invalidUUID})
			return err
		}},
		{name: "finish bad id", field: tripIDField, invoke: func(ctx context.Context, c tripv1.TripServiceClient) error {
			_, err := c.FinishTrip(ctx, &tripv1.FinishTripRequest{})
			return err
		}},
		{name: "position bad id", field: tripIDField, invoke: func(ctx context.Context, c tripv1.TripServiceClient) error {
			_, err := c.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: invalidUUID})
			return err
		}},
		{name: "position no coordinates", field: "coordinates", invoke: func(ctx context.Context, c tripv1.TripServiceClient) error {
			_, err := c.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id, RecordedAt: timestamppb.New(now)})
			return err
		}},
		{name: "position no recorded_at", field: "recorded_at", invoke: func(ctx context.Context, c tripv1.TripServiceClient) error {
			_, err := c.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id, Coordinates: coordinates})
			return err
		}},
		{name: "list bad id", field: tripIDField, invoke: func(ctx context.Context, c tripv1.TripServiceClient) error {
			_, err := c.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: invalidUUID})
			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t)

			err := tt.invoke(t.Context(), e.client)

			assert.Equal(t, codes.InvalidArgument, status.Code(err))
			assert.Contains(t, status.Convert(err).Message(), tt.field)
		})
	}
}

func TestInternalErrorIsLoggedOnceAndTraced(t *testing.T) {
	e := newEnv(t)
	id := uuid.New()
	e.trips.EXPECT().Get(gomock.Any(), id).Return(trip.Trip{}, errors.New("connection refused"))

	ctx, traceID := withTraceparent(t)
	_, err := e.client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})

	require.Equal(t, codes.Internal, status.Code(err))

	records := e.logRecords(t)
	require.Len(t, records, 1)
	assert.Equal(t, "ERROR", records[0]["level"])
	assert.Equal(t, "rpc handled", records[0]["msg"])
	assert.Equal(t, "/tripgo.trip.v1.TripService/GetTrip", records[0]["method"])
	assert.Equal(t, "Internal", records[0]["code"])
	assert.Equal(t, "connection refused", records[0]["error"])
	assert.Equal(t, traceID, records[0]["trace_id"])

	spans := e.spans.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, traceID, spans[0].SpanContext().TraceID().String())
	assert.Equal(t, "tripgo.trip.v1.TripService/GetTrip", spans[0].Name())
	assert.Equal(t, "Error", spans[0].Status().Code.String())
}

func TestClientErrorIsLoggedAtInfo(t *testing.T) {
	e := newEnv(t)
	id := uuid.New()
	e.trips.EXPECT().Get(gomock.Any(), id).Return(trip.Trip{}, trip.ErrTripNotFound)

	_, err := e.client.GetTrip(t.Context(), &tripv1.GetTripRequest{TripId: id.String()})

	require.Equal(t, codes.NotFound, status.Code(err))
	records := e.logRecords(t)
	require.Len(t, records, 1)
	assert.Equal(t, "INFO", records[0]["level"])
	assert.Equal(t, "NotFound", records[0]["code"])
	assert.NotContains(t, records[0], "error")
}

func TestRecoverReturnsInternalError(t *testing.T) {
	e := newEnv(t)
	id := uuid.New()
	e.trips.EXPECT().Get(gomock.Any(), id).Do(func(context.Context, uuid.UUID) { panic("boom") })

	_, err := e.client.GetTrip(t.Context(), &tripv1.GetTripRequest{TripId: id.String()})

	require.Equal(t, codes.Internal, status.Code(err))
	records := e.logRecords(t)
	require.Len(t, records, 1)
	assert.Equal(t, "panic recovered", records[0]["msg"])
	assert.Equal(t, "ERROR", records[0]["level"])
	assert.Contains(t, records[0]["stack"], "goroutine")
	assert.Equal(t, []int64{int64(codes.Internal)}, statusCodes(t, e.metrics, "tripgo.trip.v1.TripService/GetTrip"))
}

func TestMetricsRecordMethodAndCode(t *testing.T) {
	e := newEnv(t)
	value := activeTrip()
	e.trips.EXPECT().Get(gomock.Any(), value.ID).Return(value, nil)

	_, err := e.client.GetTrip(t.Context(), &tripv1.GetTripRequest{TripId: value.ID.String()})
	require.NoError(t, err)
	_, err = e.client.GetTrip(t.Context(), &tripv1.GetTripRequest{TripId: invalidUUID})
	require.Error(t, err)

	assert.ElementsMatch(t,
		[]int64{int64(codes.OK), int64(codes.InvalidArgument)},
		statusCodes(t, e.metrics, "tripgo.trip.v1.TripService/GetTrip"))
}

func TestHealthAndReflection(t *testing.T) {
	e := newEnv(t)

	for _, service := range []string{"", "tripgo.trip.v1.TripService"} {
		resp, err := healthv1.NewHealthClient(e.conn).Check(t.Context(), &healthv1.HealthCheckRequest{Service: service})
		require.NoError(t, err)
		assert.Equal(t, healthv1.HealthCheckResponse_SERVING, resp.GetStatus())
	}

	stream, err := reflectionv1.NewServerReflectionClient(e.conn).ServerReflectionInfo(t.Context())
	require.NoError(t, err)
	require.NoError(t, stream.Send(&reflectionv1.ServerReflectionRequest{
		MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{},
	}))
	resp, err := stream.Recv()
	require.NoError(t, err)

	services := make([]string, 0, len(resp.GetListServicesResponse().GetService()))
	for _, s := range resp.GetListServicesResponse().GetService() {
		services = append(services, s.GetName())
	}

	assert.Contains(t, services, "tripgo.trip.v1.TripService")
	assert.Contains(t, services, "grpc.health.v1.Health")
}

func TestShutdownWaitsForInFlightCalls(t *testing.T) {
	e := newEnv(t)
	value := activeTrip()
	started := make(chan struct{})
	release := make(chan struct{})
	e.trips.EXPECT().Get(gomock.Any(), value.ID).DoAndReturn(func(context.Context, uuid.UUID) (trip.Trip, error) {
		close(started)
		<-release
		return value, nil
	})

	result := make(chan error, 1)
	go func() {
		_, err := e.client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: value.ID.String()})
		result <- err
	}()
	<-started

	stopped := make(chan error, 1)
	go func() { stopped <- e.server.Shutdown(context.Background()) }()

	select {
	case err := <-stopped:
		t.Fatalf("shutdown returned before the in-flight call finished: %v", err)
	default:
	}

	close(release)
	require.NoError(t, <-result)
	require.NoError(t, <-stopped)
}

func TestShutdownDeadlineForcesStop(t *testing.T) {
	e := newEnv(t)
	value := activeTrip()
	started := make(chan struct{})
	e.trips.EXPECT().Get(gomock.Any(), value.ID).DoAndReturn(func(ctx context.Context, _ uuid.UUID) (trip.Trip, error) {
		close(started)
		<-ctx.Done()
		return trip.Trip{}, ctx.Err()
	})

	go func() {
		_, _ = e.client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: value.ID.String()})
	}()
	<-started

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, e.server.Shutdown(ctx), context.Canceled)
}

func withTraceparent(t *testing.T) (context.Context, string) {
	t.Helper()

	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	carrier := propagation.MapCarrier{"traceparent": "00-" + traceID + "-00f067aa0ba902b7-01"}

	return metadata.NewOutgoingContext(t.Context(), metadata.New(carrier)), traceID
}

func statusCodes(t *testing.T, reader *sdkmetric.ManualReader, method string) []int64 {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))

	var result []int64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "rpc.server.duration" {
				continue
			}

			for _, point := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				got, _ := point.Attributes.Value("rpc.method")
				assert.Equal(t, method, got.AsString())
				code, _ := point.Attributes.Value("rpc.grpc.status_code")
				result = append(result, code.AsInt64())
			}
		}
	}

	return result
}
