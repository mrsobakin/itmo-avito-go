package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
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
}

type Broker struct {
	Brokers        []string
	RequestTimeout time.Duration
	EventsTopic    string
	CommandsTopic  string
	DLQTopic       string
	ConsumerGroup  string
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
		},
		Broker: Broker{
			Brokers:        l.list("BROKER_BROKERS"),
			RequestTimeout: l.duration("BROKER_REQUEST_TIMEOUT"),
			EventsTopic:    l.string("TRIP_EVENTS_TOPIC"),
			CommandsTopic:  l.string("TRIP_COMMANDS_TOPIC"),
			DLQTopic:       l.string("TRIP_COMMANDS_DLQ_TOPIC"),
			ConsumerGroup:  l.string("CONSUMER_GROUP"),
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
