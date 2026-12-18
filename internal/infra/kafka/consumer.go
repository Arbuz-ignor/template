package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Arbuz-ignor/template/internal/config"
)

const pollBatch = 8

type Consumer struct {
	cfg    config.Broker
	tracer trace.Tracer
	handle func(context.Context, *kgo.Record) error
	logger *slog.Logger
	lag    metric.Int64Gauge

	stopRead context.CancelFunc
	stopWork context.CancelFunc
	done     chan struct{}
}

func NewConsumer(cfg config.Broker, handle func(context.Context, *kgo.Record) error, logger *slog.Logger, meter metric.Meter, tracer trace.Tracer) (*Consumer, error) {
	lag, err := meter.Int64Gauge("tripgo.consumer.lag")
	if err != nil {
		return nil, err
	}
	return &Consumer{cfg: cfg, tracer: tracer, handle: handle, logger: logger, lag: lag}, nil
}

func (c *Consumer) Start(ctx context.Context) {
	read, stopRead := context.WithCancel(ctx)
	work, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	c.stopRead, c.stopWork, c.done = stopRead, stopWork, make(chan struct{})
	go func() {
		defer close(c.done)
		defer stopWork()
		c.run(read, work)
	}()
}

func (c *Consumer) StopReading() { c.stopRead() }

func (c *Consumer) Stop(ctx context.Context) error {
	c.StopReading()
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		c.stopWork()
		return ctx.Err()
	}
}

func (c *Consumer) run(read, work context.Context) {
	c.logger.InfoContext(work, "Kafka consumer started", "topic", c.cfg.CommandsTopic, "group", c.cfg.Group)
	defer c.logger.InfoContext(work, "Kafka consumer stopped", "topic", c.cfg.CommandsTopic, "group", c.cfg.Group)

	for read.Err() == nil {
		err := c.consume(read, work)
		if read.Err() != nil {
			return
		}
		c.logger.WarnContext(read, "Kafka consumer reconnecting", "error", err)
		timer := time.NewTimer(time.Second)
		select {
		case <-timer.C:
		case <-read.Done():
			timer.Stop()
			return
		}
	}
}

func (c *Consumer) consume(read, work context.Context) error {
	read, stop := context.WithCancel(read)
	defer stop()
	workers := newPartitionWorkers(c, read, work)
	client, err := kgo.NewClient(
		kgo.SeedBrokers(c.cfg.Addresses...), kgo.ConsumerGroup(c.cfg.Group),
		kgo.ConsumeTopics(c.cfg.CommandsTopic), kgo.DisableAutoCommit(),
		kgo.DialTimeout(c.cfg.Timeout), kgo.RequestTimeoutOverhead(min(max(c.cfg.Timeout, 100*time.Millisecond), 15*time.Minute)),
		kgo.BlockRebalanceOnPoll(), kgo.OnPartitionsRevoked(workers.revoke), kgo.OnPartitionsLost(workers.revoke),
	)
	if err != nil {
		return err
	}
	defer func() {
		stop()
		workers.group.Wait()
		leave, cancel := context.WithTimeout(work, c.cfg.Timeout)
		defer cancel()
		_ = client.LeaveGroupContext(leave)
		client.CloseAllowingRebalance()
	}()
	admin := kadm.NewClient(client)
	var nextLag time.Time
	for read.Err() == nil {
		available := workers.available()
		if available == 0 {
			select {
			case <-workers.changed:
			case <-read.Done():
			}
			continue
		}
		if time.Now().After(nextLag) {
			c.recordLag(read, admin)
			nextLag = time.Now().Add(5 * time.Second)
		}
		poll, cancel := context.WithTimeout(read, 200*time.Millisecond)
		batch := client.PollRecords(poll, available)
		cancel()
		batch.EachPartition(func(part kgo.FetchTopicPartition) {
			if len(part.Records) != 0 && read.Err() == nil {
				workers.start(client, part)
			}
		})
		client.AllowRebalance()
		if err := c.fetchError(read, batch); err != nil {
			return err
		}
	}
	return nil
}

func (c *Consumer) fetchError(read context.Context, batch kgo.Fetches) error {
	var fetchErr error
	batch.EachError(func(topic string, partition int32, err error) {
		var sessionErr *kgo.ErrGroupSession
		var dataLoss *kgo.ErrDataLoss
		switch {
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		case errors.As(err, &sessionErr), errors.As(err, &dataLoss):
			c.logger.WarnContext(read, "Kafka consumer recovering", "error", err, "topic", topic, "partition", partition)
		default:
			fetchErr = errors.Join(fetchErr, fmt.Errorf("fetch %s/%d: %w", topic, partition, err))
		}
	})
	return fetchErr
}

func (c *Consumer) recordLag(ctx context.Context, admin *kadm.Client) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	groups, err := admin.Lag(ctx, c.cfg.Group)
	if err != nil {
		return
	}
	group, ok := groups[c.cfg.Group]
	if !ok || group.Error() != nil {
		return
	}
	if total, ok := totalLag(group.Lag); ok {
		c.lag.Record(ctx, total)
	}
}

func totalLag(lag kadm.GroupLag) (int64, bool) {
	var total int64
	for _, partitions := range lag {
		if len(partitions) == 0 {
			return 0, false
		}
		for _, part := range partitions {
			if part.Err != nil || part.Start.Err != nil || part.End.Err != nil || part.Lag < 0 {
				return 0, false
			}
			total += part.Lag
		}
	}
	return total, len(lag) != 0
}

type pendingDLQ interface {
	RetryDLQ(context.Context) error
}

func (c *Consumer) process(read, work context.Context, record *kgo.Record) error {
	ctx := (propagation.TraceContext{}).Extract(work, recordHeaders{record: record})
	ctx, span := c.tracer.Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("messaging.source.name", record.Topic)))
	defer span.End()
	err := c.handle(ctx, record)
	var delivery pendingDLQ
	if errors.As(err, &delivery) {
		err = c.retryDLQ(read, ctx, record, delivery, err)
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "consume failed")
	}
	return err
}

func (c *Consumer) retryDLQ(read, work context.Context, record *kgo.Record, delivery pendingDLQ, err error) error {
	for err != nil {
		c.logger.WarnContext(work, "cannot send command to DLQ", "partition", record.Partition, "offset", record.Offset, "error", err)
		if !waitForRetry(read, work) {
			return err
		}
		err = delivery.RetryDLQ(work)
	}
	return nil
}
