package config

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/breaker"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/retry"
)

type Config struct {
	HTTP              HTTP
	GRPCAddr          string
	Database          Database
	LogLevel          slog.Level
	ShutdownTimeout   time.Duration
	IdempotencyKeyTTL time.Duration
	ServiceName       string
	Positions         Positions
	Push              Push
	Broker            Broker
	Outbox            Outbox
}

type Positions struct {
	CheckInterval time.Duration
	StaleAfter    time.Duration
	Workers       int
	QueueSize     int
	ScanBatchSize uint64
}

type Push struct {
	GRPCAddr       string
	RequestTimeout time.Duration
	TaskTimeout    time.Duration
	MaxAttempts    int
	Backoff        retry.Backoff
	RateLimitRPS   float64
	RateLimitBurst int
	Breaker        breaker.Options
}

type Broker struct {
	Brokers        []string
	RequestTimeout time.Duration
	Backoff        retry.Backoff
	EventsTopic    string
	CommandsTopic  string
	DLQTopic       string
	ConsumerGroup  string
}

type Outbox struct {
	PollInterval time.Duration
	BatchSize    uint64
}

type HTTP struct {
	Addr              string
	ReadTimeout       time.Duration
	ReadHeaderTimeout time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
}

type Database struct {
	URL             string
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
	ConnectTimeout  time.Duration
	QueryTimeout    time.Duration
}

func Load() (Config, error) {
	var l loader
	cfg := Config{
		HTTP: HTTP{
			Addr:              l.string("HTTP_ADDR"),
			ReadTimeout:       l.duration("HTTP_READ_TIMEOUT"),
			ReadHeaderTimeout: l.duration("HTTP_READ_HEADER_TIMEOUT"),
			WriteTimeout:      l.duration("HTTP_WRITE_TIMEOUT"),
			IdleTimeout:       l.duration("HTTP_IDLE_TIMEOUT"),
		},
		GRPCAddr: l.string("GRPC_ADDR"),
		Database: Database{
			URL:             l.string("DATABASE_URL"),
			MaxConns:        l.int32("DATABASE_MAX_CONNS"),
			MinConns:        l.int32("DATABASE_MIN_CONNS"),
			MaxConnLifetime: l.duration("DATABASE_MAX_CONN_LIFETIME"),
			ConnectTimeout:  l.duration("DATABASE_CONNECT_TIMEOUT"),
			QueryTimeout:    l.duration("DATABASE_QUERY_TIMEOUT"),
		},
		LogLevel:          l.logLevel("LOG_LEVEL"),
		ShutdownTimeout:   l.duration("SHUTDOWN_TIMEOUT"),
		IdempotencyKeyTTL: l.duration("IDEMPOTENCY_KEY_TTL"),
		ServiceName:       l.string("OTEL_SERVICE_NAME"),
		Positions: Positions{
			CheckInterval: l.duration("POSITION_CHECK_INTERVAL"),
			StaleAfter:    l.duration("POSITION_STALE_AFTER"),
			Workers:       l.positiveInt("POSITION_WORKERS"),
			QueueSize:     l.positiveInt("POSITION_QUEUE_SIZE"),
			ScanBatchSize: l.positiveUint("POSITION_SCAN_BATCH_SIZE"),
		},
		Push: Push{
			GRPCAddr:       l.string("PUSH_GRPC_ADDR"),
			RequestTimeout: l.duration("PUSH_REQUEST_TIMEOUT"),
			TaskTimeout:    l.duration("PUSH_TASK_TIMEOUT"),
			MaxAttempts:    l.positiveInt("PUSH_RETRY_MAX_ATTEMPTS"),
			Backoff:        l.backoff("PUSH_BACKOFF"),
			RateLimitRPS:   l.positiveFloat("PUSH_RATE_LIMIT_RPS"),
			RateLimitBurst: l.positiveInt("PUSH_RATE_LIMIT_BURST"),
			Breaker: breaker.Options{
				FailureThreshold: l.positiveInt("PUSH_BREAKER_FAILURE_THRESHOLD"),
				OpenTimeout:      l.duration("PUSH_BREAKER_OPEN_TIMEOUT"),
				SuccessThreshold: l.positiveInt("PUSH_BREAKER_SUCCESS_THRESHOLD"),
			},
		},
		Broker: Broker{
			Brokers:        l.list("BROKER_BROKERS"),
			RequestTimeout: l.duration("BROKER_REQUEST_TIMEOUT"),
			Backoff:        l.backoff("BROKER_BACKOFF"),
			EventsTopic:    l.string("TRIP_EVENTS_TOPIC"),
			CommandsTopic:  l.string("TRIP_COMMANDS_TOPIC"),
			DLQTopic:       l.string("TRIP_COMMANDS_DLQ_TOPIC"),
			ConsumerGroup:  l.string("CONSUMER_GROUP"),
		},
		Outbox: Outbox{
			PollInterval: l.duration("OUTBOX_POLL_INTERVAL"),
			BatchSize:    l.positiveUint("OUTBOX_BATCH_SIZE"),
		},
	}

	l.string("OTEL_EXPORTER_OTLP_ENDPOINT")

	if l.err != nil {
		return Config{}, l.err
	}

	if cfg.Database.MinConns > cfg.Database.MaxConns {
		return Config{}, errors.New("DATABASE_MIN_CONNS must not exceed DATABASE_MAX_CONNS")
	}

	if cfg.Broker.RequestTimeout >= cfg.HTTP.WriteTimeout {
		return Config{}, errors.New("BROKER_REQUEST_TIMEOUT must be less than HTTP_WRITE_TIMEOUT")
	}

	if cfg.Push.TaskTimeout < cfg.Push.RequestTimeout {
		return Config{}, errors.New("PUSH_TASK_TIMEOUT must not be less than PUSH_REQUEST_TIMEOUT")
	}

	if err := errors.Join(validateBackoff("PUSH_BACKOFF", cfg.Push.Backoff),
		validateBackoff("BROKER_BACKOFF", cfg.Broker.Backoff)); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

type loader struct {
	err error
}

func (l *loader) fail(format string, args ...any) {
	l.err = errors.Join(l.err, fmt.Errorf(format, args...))
}

func (l *loader) string(name string) string {
	value := os.Getenv(name)
	if value == "" {
		l.fail("%s is required", name)
	}

	return value
}

func (l *loader) list(name string) []string {
	raw := l.string(name)
	if raw == "" {
		return nil
	}

	var values []string

	for value := range strings.SplitSeq(raw, ",") {
		if value = strings.TrimSpace(value); value != "" {
			values = append(values, value)
		}
	}

	if len(values) == 0 {
		l.fail("%s must contain at least one value", name)
	}

	return values
}

func (l *loader) duration(name string) time.Duration {
	value := l.string(name)
	if value == "" {
		return 0
	}

	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		l.fail("%s must be a positive duration", name)
	}

	return parsed
}

func (l *loader) float(name string) float64 {
	value := l.string(name)
	if value == "" {
		return 0
	}

	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
		l.fail("%s must be a number", name)
	}

	return parsed
}

func (l *loader) positiveFloat(name string) float64 {
	value := l.float(name)
	if value <= 0 && os.Getenv(name) != "" {
		l.fail("%s must be positive", name)
	}

	return value
}

func (l *loader) backoff(prefix string) retry.Backoff {
	return retry.Backoff{
		Initial:    l.duration(prefix + "_INITIAL"),
		Max:        l.duration(prefix + "_MAX"),
		Multiplier: l.float(prefix + "_MULTIPLIER"),
		Jitter:     l.float(prefix + "_JITTER"),
	}
}

func validateBackoff(prefix string, b retry.Backoff) error {
	var err error

	if b.Initial > b.Max {
		err = errors.Join(err, fmt.Errorf("%s_INITIAL must not exceed %s_MAX", prefix, prefix))
	}

	if b.Multiplier < 1 {
		err = errors.Join(err, fmt.Errorf("%s_MULTIPLIER must be at least 1", prefix))
	}

	if b.Jitter < 0 || b.Jitter >= 1 {
		err = errors.Join(err, fmt.Errorf("%s_JITTER must be in [0, 1)", prefix))
	}

	return err
}

func (l *loader) int32(name string) int32 {
	value := l.string(name)
	if value == "" {
		return 0
	}

	parsed, err := strconv.ParseInt(value, 10, 32)
	if err != nil || parsed < 0 {
		l.fail("%s must be a non-negative integer", name)
	}

	return int32(parsed)
}

func (l *loader) positiveInt(name string) int {
	value := l.string(name)
	if value == "" {
		return 0
	}

	parsed, err := strconv.ParseInt(value, 10, 32)
	if err != nil || parsed <= 0 {
		l.fail("%s must be a positive integer", name)
	}

	return int(parsed)
}

func (l *loader) positiveUint(name string) uint64 {
	value := l.string(name)
	if value == "" {
		return 0
	}

	parsed, err := strconv.ParseUint(value, 10, 32)
	if err != nil || parsed == 0 {
		l.fail("%s must be a positive integer", name)
	}

	return parsed
}

func (l *loader) logLevel(name string) slog.Level {
	value := l.string(name)
	if value == "" {
		return 0
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(value)); err != nil {
		l.fail("%s: %w", name, err)
	}

	return level
}
