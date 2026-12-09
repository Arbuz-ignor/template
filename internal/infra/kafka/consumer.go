package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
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

func (c *Consumer) Stop(ctx context.Context) error {
	c.stopRead()
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		c.stopWork()
		return ctx.Err()
	}
}

func (c *Consumer) run(read, work context.Context) {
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
	client, err := kgo.NewClient(
		kgo.SeedBrokers(c.cfg.Addresses...), kgo.ConsumerGroup(c.cfg.Group),
		kgo.ConsumeTopics(c.cfg.CommandsTopic), kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(), kgo.RequestTimeoutOverhead(c.cfg.Timeout),
	)
	if err != nil {
		return err
	}
	defer func() {
		leave, cancel := context.WithTimeout(work, c.cfg.Timeout)
		defer cancel()
		_ = client.LeaveGroupContext(leave)
		client.CloseAllowingRebalance()
	}()
	admin := kadm.NewClient(client)
	var nextLag time.Time
	for read.Err() == nil {
		if time.Now().After(nextLag) {
			c.recordLag(read, admin)
			nextLag = time.Now().Add(5 * time.Second)
		}
		poll, cancel := context.WithTimeout(read, time.Second)
		batch := client.PollRecords(poll, pollBatch)
		cancel()
		err := c.handleBatch(read, work, client, batch)
		client.AllowRebalance()
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Consumer) handleBatch(read, work context.Context, client *kgo.Client, batch kgo.Fetches) error {
	parts := make([]kgo.FetchTopicPartition, 0, pollBatch)
	var fetchErr error
	batch.EachPartition(func(part kgo.FetchTopicPartition) {
		var sessionErr *kgo.ErrGroupSession
		var dataLoss *kgo.ErrDataLoss
		switch {
		case part.Err == nil, errors.Is(part.Err, context.Canceled), errors.Is(part.Err, context.DeadlineExceeded):
		case errors.As(part.Err, &sessionErr), errors.As(part.Err, &dataLoss):
			c.logger.WarnContext(read, "Kafka consumer recovering", "error", part.Err)
		default:
			fetchErr = errors.Join(fetchErr, part.Err)
		}
		if len(part.Records) > 0 {
			parts = append(parts, part)
		}
	})
	offsets, processErr := c.processBatch(read, work, parts)
	if len(offsets) == 0 {
		return errors.Join(processErr, fetchErr)
	}
	commit, cancel := context.WithTimeout(work, c.cfg.Timeout)
	defer cancel()
	if err := client.CommitRecords(commit, offsets...); err != nil {
		return errors.Join(processErr, fetchErr, fmt.Errorf("commit command offsets: %w", err))
	}
	return errors.Join(processErr, fetchErr)
}

func (c *Consumer) processBatch(read, work context.Context, parts []kgo.FetchTopicPartition) ([]*kgo.Record, error) {
	type result struct {
		last *kgo.Record
		err  error
	}
	results := make([]result, len(parts))
	var group sync.WaitGroup
	for index, part := range parts {
		group.Go(func() {
			for _, record := range part.Records {
				if read.Err() != nil || work.Err() != nil {
					return
				}
				if err := c.process(work, record); err != nil {
					results[index].err = err
					return
				}
				results[index].last = record
			}
		})
	}
	group.Wait()
	offsets := make([]*kgo.Record, 0, len(results))
	var processErr error
	for _, result := range results {
		if result.last != nil {
			offsets = append(offsets, result.last)
		}
		processErr = errors.Join(processErr, result.err)
	}
	return offsets, processErr
}

func (c *Consumer) recordLag(ctx context.Context, admin *kadm.Client) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	groups, err := admin.Lag(ctx, c.cfg.Group)
	if err != nil {
		return
	}
	group, ok := groups[c.cfg.Group]
	if ok && group.Error() == nil {
		c.lag.Record(ctx, group.Lag.Total())
	}
}

func (c *Consumer) process(ctx context.Context, record *kgo.Record) error {
	ctx = (propagation.TraceContext{}).Extract(ctx, recordHeaders{record: record})
	ctx, span := c.tracer.Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("messaging.source.name", record.Topic)))
	defer span.End()
	if err := c.handle(ctx, record); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "consume failed")
		return err
	}
	return nil
}
