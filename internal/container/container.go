package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mrsobakin/itmo-avito-go/internal/config"
	"github.com/mrsobakin/itmo-avito-go/internal/consumer/tripcommands"
	"github.com/mrsobakin/itmo-avito-go/internal/gateway/push"
	grpcserver "github.com/mrsobakin/itmo-avito-go/internal/grpc/server"
	addpositiongrpc "github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/addposition"
	creategrpc "github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/create"
	finishgrpc "github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/finish"
	getgrpc "github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/get"
	listpositionsgrpc "github.com/mrsobakin/itmo-avito-go/internal/grpc/trip/listpositions"
	"github.com/mrsobakin/itmo-avito-go/internal/http/health"
	positionlisthttp "github.com/mrsobakin/itmo-avito-go/internal/http/position/list"
	positionsavehttp "github.com/mrsobakin/itmo-avito-go/internal/http/position/save"
	"github.com/mrsobakin/itmo-avito-go/internal/http/router"
	createhttp "github.com/mrsobakin/itmo-avito-go/internal/http/trip/create"
	finishhttp "github.com/mrsobakin/itmo-avito-go/internal/http/trip/finish"
	gethttp "github.com/mrsobakin/itmo-avito-go/internal/http/trip/get"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/breaker"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/kafka"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres/transaction"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/ratelimit"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/telemetry"
	"github.com/mrsobakin/itmo-avito-go/internal/producer/tripevents"
	commandrepo "github.com/mrsobakin/itmo-avito-go/internal/repository/command"
	idempotencyrepo "github.com/mrsobakin/itmo-avito-go/internal/repository/idempotency"
	outboxrepo "github.com/mrsobakin/itmo-avito-go/internal/repository/outbox"
	positionrepo "github.com/mrsobakin/itmo-avito-go/internal/repository/position"
	triprepo "github.com/mrsobakin/itmo-avito-go/internal/repository/trip"
	positionlist "github.com/mrsobakin/itmo-avito-go/internal/usecase/position/list"
	positionsave "github.com/mrsobakin/itmo-avito-go/internal/usecase/position/save"
	"github.com/mrsobakin/itmo-avito-go/internal/usecase/trip/create"
	"github.com/mrsobakin/itmo-avito-go/internal/usecase/trip/finish"
	"github.com/mrsobakin/itmo-avito-go/internal/usecase/trip/get"
	"github.com/mrsobakin/itmo-avito-go/internal/worker/outbox"
	"github.com/mrsobakin/itmo-avito-go/internal/worker/positions"
)

const instrumentationName = "github.com/mrsobakin/itmo-avito-go"

type Container struct {
	Logger     *slog.Logger
	Server     *http.Server
	GRPCServer *grpcserver.Server
	Positions  *positions.Service
	Outbox     *outbox.Service
	Commands   *kafka.Consumer
	pool       *pgxpool.Pool
	push       *push.Client
	producer   *kafka.Producer
	telemetry  *telemetry.Telemetry
}

func New(ctx context.Context, cfg config.Config) (_ *Container, err error) {
	c := &Container{Logger: telemetry.NewLogger(os.Stdout, cfg.LogLevel, cfg.ServiceName)}
	defer func() {
		if err != nil {
			err = errors.Join(err, c.Close(ctx))
		}
	}()

	c.telemetry, err = telemetry.New(ctx, c.Logger)
	if err != nil {
		return nil, err
	}

	meter := c.telemetry.MeterProvider.Meter(instrumentationName)
	tracer := c.telemetry.TracerProvider.Tracer(instrumentationName)

	c.pool, err = postgres.Open(ctx, cfg.Database, c.telemetry.TracerProvider, c.telemetry.MeterProvider)
	if err != nil {
		return nil, err
	}

	tripsCreated, err := telemetry.NewCounter(meter, "tripgo.trips.created", "{trip}", "Number of created trips.")
	if err != nil {
		return nil, err
	}

	tripsCompleted, err := telemetry.NewCounter(meter, "tripgo.trips.completed", "{trip}", "Number of completed trips.")
	if err != nil {
		return nil, err
	}

	positionsSaved, err := telemetry.NewCounter(meter, "tripgo.positions.saved", "{position}", "Number of saved positions.")
	if err != nil {
		return nil, err
	}

	db := postgres.NewDB(c.pool, cfg.Database.QueryTimeout)
	txManager := transaction.NewManager(c.pool, cfg.Database.QueryTimeout)
	trips := triprepo.New(db)
	keys := idempotencyrepo.New(db)
	commands := commandrepo.New(db)
	tripPositions := positionrepo.New(db)
	outboxEvents := outboxrepo.New(db)

	pushLimiter, err := ratelimit.New(cfg.Push.RateLimitRPS, cfg.Push.RateLimitBurst, meter)
	if err != nil {
		return nil, err
	}

	pushBreaker, err := breaker.New(cfg.Push.Breaker, meter, c.Logger)
	if err != nil {
		return nil, err
	}

	c.push, err = push.New(push.Options{
		Addr:           cfg.Push.GRPCAddr,
		RequestTimeout: cfg.Push.RequestTimeout,
		Backoff:        cfg.Push.Backoff,
		MaxAttempts:    cfg.Push.MaxAttempts,
	}, push.Deps{
		Limiter:        pushLimiter,
		Breaker:        pushBreaker,
		TracerProvider: c.telemetry.TracerProvider,
		Meter:          meter,
		Logger:         c.Logger,
	})
	if err != nil {
		return nil, err
	}

	c.producer, err = kafka.NewProducer(cfg.Broker.Brokers, cfg.Broker.RequestTimeout, tracer, meter)
	if err != nil {
		return nil, err
	}

	c.Outbox, err = outbox.New(outbox.Options{
		PollInterval: cfg.Outbox.PollInterval,
		BatchSize:    cfg.Outbox.BatchSize,
		Topic:        cfg.Broker.EventsTopic,
		Backoff:      cfg.Broker.Backoff,
	}, outbox.Deps{
		Events:   outboxEvents,
		Tx:       txManager,
		Producer: c.producer,
		Meter:    meter,
		Tracer:   tracer,
		Logger:   c.Logger,
	})
	if err != nil {
		return nil, err
	}

	c.Positions, err = positions.New(positions.Options{
		CheckInterval: cfg.Positions.CheckInterval,
		StaleAfter:    cfg.Positions.StaleAfter,
		Workers:       cfg.Positions.Workers,
		QueueSize:     cfg.Positions.QueueSize,
		ScanBatchSize: cfg.Positions.ScanBatchSize,
		TaskTimeout:   cfg.Push.TaskTimeout,
	}, positions.Deps{
		Trips:     trips,
		Push:      c.push,
		NewTicker: positions.NewTicker,
		Meter:     meter,
		Tracer:    tracer,
		Logger:    c.Logger,
	})
	if err != nil {
		return nil, err
	}

	createTrip := create.New(trips, keys, commands, txManager, tripsCreated, c.Logger, cfg.IdempotencyKeyTTL, now)
	getTrip := get.New(trips)
	finishTrip := finish.New(trips, txManager, tripsCompleted, tripevents.New(outboxEvents, now), c.Logger, now)
	savePosition := positionsave.New(trips, tripPositions, txManager, positionsSaved, c.Positions, now)
	listPositions := positionlist.New(trips, tripPositions)

	handler, err := router.New(router.Handlers{
		Create:        createhttp.New(createTrip),
		Get:           gethttp.New(getTrip),
		Finish:        finishhttp.New(finishTrip),
		SavePosition:  positionsavehttp.New(savePosition),
		ListPositions: positionlisthttp.New(listPositions),
		Health:        health.New(c.pool, cfg.Database.QueryTimeout),
	}, router.Telemetry{
		Logger:         c.Logger,
		TracerProvider: c.telemetry.TracerProvider,
		Meter:          meter,
	})
	if err != nil {
		return nil, err
	}

	c.GRPCServer, err = grpcserver.New(grpcserver.Handlers{
		Create:        creategrpc.New(createTrip),
		Get:           getgrpc.New(getTrip),
		Finish:        finishgrpc.New(finishTrip),
		AddPosition:   addpositiongrpc.New(savePosition),
		ListPositions: listpositionsgrpc.New(listPositions),
	}, grpcserver.Telemetry{
		Logger:         c.Logger,
		TracerProvider: c.telemetry.TracerProvider,
		Meter:          meter,
	})
	if err != nil {
		return nil, err
	}

	commandHandler, err := tripcommands.New(createTrip, c.producer, cfg.Broker.DLQTopic, meter, c.Logger, now)
	if err != nil {
		return nil, err
	}

	c.Commands, err = kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers:        cfg.Broker.Brokers,
		Topic:          cfg.Broker.CommandsTopic,
		Group:          cfg.Broker.ConsumerGroup,
		RequestTimeout: cfg.Broker.RequestTimeout,
		Backoff:        cfg.Broker.Backoff,
	}, kafka.ConsumerDeps{
		Handler: commandHandler.Handle,
		Logger:  c.Logger,
		Tracer:  tracer,
		Meter:   meter,
	})
	if err != nil {
		return nil, err
	}

	c.Server = &http.Server{
		Addr:              cfg.HTTP.Addr,
		Handler:           handler,
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		IdleTimeout:       cfg.HTTP.IdleTimeout,
		ErrorLog:          slog.NewLogLogger(c.Logger.Handler(), slog.LevelWarn),
	}

	return c, nil
}

func (c *Container) Close(ctx context.Context) error {
	var err error

	if c.push != nil {
		err = c.push.Close()
	}

	if c.producer != nil {
		c.producer.Close()
	}

	if c.pool != nil {
		c.pool.Close()
	}

	if c.telemetry != nil {
		if shutdownErr := c.telemetry.Shutdown(ctx); shutdownErr != nil {
			err = errors.Join(err, fmt.Errorf("shutdown telemetry: %w", shutdownErr))
		}
	}

	return err
}

func now() time.Time {
	return time.Now().UTC().Truncate(time.Microsecond)
}
