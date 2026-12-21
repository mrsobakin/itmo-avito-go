package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/mrsobakin/itmo-avito-go/internal/infra/retry"
)

const fetchMaxWait = 500 * time.Millisecond

type Handler func(ctx context.Context, msg Message) error

type ConsumerOptions struct {
	Brokers        []string
	Topic          string
	Group          string
	RequestTimeout time.Duration
	Backoff        retry.Backoff
}

type ConsumerDeps struct {
	Handler Handler
	Logger  *slog.Logger
	Tracer  trace.Tracer
	Meter   metric.Meter
}

type worker struct {
	id      int32
	records chan []*kgo.Record
	quit    chan struct{}
	done    chan struct{}
	next    atomic.Int64
	high    atomic.Int64
}

type Consumer struct {
	opts   ConsumerOptions
	deps   ConsumerDeps
	client *kgo.Client

	mu      sync.Mutex
	workers map[int32]*worker

	handleCtx    context.Context
	cancelHandle context.CancelFunc
	cancelPoll   context.CancelFunc
	pollDone     chan struct{}
}

func NewConsumer(opts ConsumerOptions, deps ConsumerDeps) (*Consumer, error) {
	c := &Consumer{opts: opts, deps: deps, workers: make(map[int32]*worker)}

	_, err := deps.Meter.Int64ObservableGauge("tripgo.consumer.lag",
		metric.WithUnit("{message}"),
		metric.WithDescription("Messages in assigned partitions that are not processed yet."),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(c.lag())
			return nil
		}))
	if err != nil {
		return nil, fmt.Errorf("create consumer lag gauge: %w", err)
	}

	return c, nil
}

func (c *Consumer) Start(ctx context.Context) error {
	c.handleCtx, c.cancelHandle = context.WithCancel(ctx)

	var err error
	c.client, err = kgo.NewClient(
		kgo.SeedBrokers(c.opts.Brokers...),
		kgo.ConsumerGroup(c.opts.Group),
		kgo.ConsumeTopics(c.opts.Topic),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(fetchMaxWait),
		kgo.OnPartitionsAssigned(c.assigned),
		kgo.OnPartitionsRevoked(c.revoked),
		kgo.OnPartitionsLost(c.revoked),
	)
	if err != nil {
		c.cancelHandle()
		return fmt.Errorf("create kafka consumer: %w", err)
	}

	pollCtx, cancelPoll := context.WithCancel(ctx)
	c.cancelPoll = cancelPoll
	c.pollDone = make(chan struct{})

	go c.poll(pollCtx)

	return nil
}

func (c *Consumer) Stop(ctx context.Context) error {
	c.cancelPoll()
	<-c.pollDone

	c.mu.Lock()
	workers := c.workers
	c.workers = make(map[int32]*worker)
	c.mu.Unlock()

	err := stopWorkers(ctx, workers)
	c.cancelHandle()

	leaveCtx, cancel := context.WithTimeout(ctx, c.opts.RequestTimeout)
	defer cancel()

	if leaveErr := c.client.LeaveGroupContext(leaveCtx); leaveErr != nil {
		c.deps.Logger.WarnContext(ctx, "kafka consumer did not leave group", "error", leaveErr)
	}

	c.client.Close()

	if err != nil {
		return fmt.Errorf("stop consumer: %w", err)
	}

	return nil
}

func (c *Consumer) poll(ctx context.Context) {
	defer close(c.pollDone)

	for {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return
		}

		fetches.EachError(func(topic string, partition int32, err error) {
			c.deps.Logger.WarnContext(ctx, "kafka fetch failed", "topic", topic, "partition", partition, "error", err)
		})

		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			c.dispatch(ctx, p)
		})
	}
}

func (c *Consumer) dispatch(ctx context.Context, p kgo.FetchTopicPartition) {
	c.mu.Lock()
	w, ok := c.workers[p.Partition]
	c.mu.Unlock()

	if !ok || len(p.Records) == 0 {
		return
	}

	w.high.Store(p.HighWatermark)
	w.next.CompareAndSwap(-1, p.Records[0].Offset)
	c.client.PauseFetchPartitions(c.partitions(p.Partition))

	select {
	case w.records <- p.Records:
	case <-w.quit:
	case <-ctx.Done():
	}
}

func (c *Consumer) assigned(_ context.Context, client *kgo.Client, assigned map[string][]int32) {
	client.ResumeFetchPartitions(assigned)

	c.mu.Lock()
	defer c.mu.Unlock()

	for _, partitions := range assigned {
		for _, id := range partitions {
			w := &worker{
				id:      id,
				records: make(chan []*kgo.Record, 1),
				quit:    make(chan struct{}),
				done:    make(chan struct{}),
			}
			w.next.Store(-1)
			c.workers[id] = w

			go c.run(w)
		}
	}
}

func (c *Consumer) revoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	c.mu.Lock()
	workers := make(map[int32]*worker)

	for _, partitions := range revoked {
		for _, id := range partitions {
			if w, ok := c.workers[id]; ok {
				workers[id] = w
				delete(c.workers, id)
			}
		}
	}
	c.mu.Unlock()

	_ = stopWorkers(c.handleCtx, workers)
}

func stopWorkers(ctx context.Context, workers map[int32]*worker) error {
	for _, w := range workers {
		close(w.quit)
	}

	for _, w := range workers {
		select {
		case <-w.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return nil
}

func (c *Consumer) run(w *worker) {
	defer close(w.done)

	for {
		select {
		case <-w.quit:
			return
		case records := <-w.records:
			for _, r := range records {
				if stopped(w) || !c.process(w, r) {
					return
				}
			}

			c.client.ResumeFetchPartitions(c.partitions(w.id))
		}
	}
}

func (c *Consumer) process(w *worker, r *kgo.Record) bool {
	msg := fromRecord(r)

	for attempt := 0; ; attempt++ {
		err := c.handle(msg)
		if err == nil {
			break
		}

		delay := c.opts.Backoff.Delay(attempt)
		c.deps.Logger.WarnContext(c.handleCtx, "message handling failed, retrying",
			"topic", r.Topic, "partition", r.Partition, "offset", r.Offset,
			"attempt", attempt+1, "retry_in", delay.String(), "error", err)

		timer := time.NewTimer(delay)
		select {
		case <-w.quit:
			timer.Stop()
			return false
		case <-timer.C:
		}
	}

	ctx, cancel := context.WithTimeout(c.handleCtx, c.opts.RequestTimeout)
	defer cancel()

	if err := c.client.CommitRecords(ctx, r); err != nil {
		c.deps.Logger.WarnContext(ctx, "kafka offset commit failed",
			"topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "error", err)
	}

	w.next.Store(r.Offset + 1)

	return true
}

func (c *Consumer) handle(msg Message) error {
	ctx := propagation.TraceContext{}.Extract(c.handleCtx, headerCarrier{&msg.Headers})

	ctx, span := c.deps.Tracer.Start(ctx, "process "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingOperationTypeProcess,
			semconv.MessagingDestinationName(msg.Topic),
			semconv.MessagingDestinationPartitionID(strconv.Itoa(int(msg.Partition))),
			semconv.MessagingKafkaOffset(int(msg.Offset)),
			semconv.MessagingConsumerGroupName(c.opts.Group),
		))
	defer span.End()

	err := c.deps.Handler(ctx, msg)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "process")
	}

	return err
}

func (c *Consumer) partitions(ids ...int32) map[string][]int32 {
	return map[string][]int32{c.opts.Topic: ids}
}

func (c *Consumer) lag() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	var total int64

	for _, w := range c.workers {
		if next := w.next.Load(); next >= 0 {
			total += max(0, w.high.Load()-next)
		}
	}

	return total
}

func stopped(w *worker) bool {
	select {
	case <-w.quit:
		return true
	default:
		return false
	}
}
