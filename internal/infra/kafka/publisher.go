package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Arbuz-ignor/template/internal/config"
	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

const (
	completedType = "trip.completed"
	destination   = "messaging.destination.name"
)

type Publisher struct {
	lifetime context.Context
	stop     context.CancelFunc
	client   *kgo.Client
	tracer   trace.Tracer
	topic    string
	timeout  time.Duration
	logger   *slog.Logger
	duration metric.Float64Histogram
	events   metric.Int64Counter
}

func NewPublisher(ctx context.Context, cfg config.Broker, logger *slog.Logger, meter metric.Meter, tracer trace.Tracer) (*Publisher, error) {
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	events, err := meter.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Addresses...), kgo.RecordDeliveryTimeout(max(cfg.Timeout, time.Second)),
		kgo.DialTimeout(cfg.Timeout), kgo.RequestTimeoutOverhead(min(max(cfg.Timeout, 100*time.Millisecond), 15*time.Minute)),
		kgo.MaxBufferedRecords(128), kgo.ProducerBatchMaxBytes(100<<20),
		kgo.ProducerBatchCompression(kgo.ZstdCompression(), kgo.SnappyCompression(), kgo.NoCompression()),
	)
	if err != nil {
		return nil, err
	}
	lifetime, stop := context.WithCancel(context.WithoutCancel(ctx))
	return &Publisher{lifetime: lifetime, stop: stop, client: client, tracer: tracer, topic: cfg.EventsTopic, timeout: cfg.Timeout, logger: logger, duration: duration, events: events}, nil
}

func (p *Publisher) Flush(ctx context.Context) error { return p.client.Flush(ctx) }

func (p *Publisher) Close() {
	p.stop()
	p.client.Close()
}

func (p *Publisher) Publish(ctx context.Context, record *kgo.Record) error {
	return p.publishSync(ctx, record, true)
}

func (p *Publisher) PublishDLQ(ctx context.Context, record *kgo.Record) error {
	return p.publishSync(ctx, record, false)
}

func (p *Publisher) publishSync(ctx context.Context, record *kgo.Record, propagate bool) error {
	result := make(chan error, 1)
	p.publish(ctx, record, propagate, func(err error) { result <- err })
	return <-result
}

func (p *Publisher) publish(ctx context.Context, record *kgo.Record, propagate bool, callback func(error)) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	attr := attribute.String(destination, record.Topic)
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attr))
	if propagate {
		(propagation.TraceContext{}).Inject(ctx, recordHeaders{record: record})
	}
	start := time.Now()
	var once sync.Once
	complete := func(err error) {
		once.Do(func() {
			defer cancel()
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, "publish failed")
			}
			p.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attr))
			span.End()
			callback(err)
		})
	}
	stop := context.AfterFunc(ctx, func() { complete(ctx.Err()) })
	p.client.TryProduce(ctx, record, func(_ *kgo.Record, err error) {
		stop()
		complete(err)
	})
}

type completedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func completedRecord(topic string, value trip.Trip) (*kgo.Record, error) {
	if value.FinishedAt == nil {
		return nil, fmt.Errorf("completed trip missing finished_at")
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(completedEvent{
		EventID: id, EventType: completedType, TripID: value.ID, UserID: value.UserID, DriverID: value.DriverID,
		Price: value.Price, StartedAt: value.StartedAt.UTC(), FinishedAt: value.FinishedAt.UTC(), OccurredAt: time.Now().UTC(),
	})
	if err != nil {
		return nil, err
	}
	return &kgo.Record{Topic: topic, Key: []byte(value.ID.String()), Value: encoded, Headers: []kgo.RecordHeader{
		{Key: "event_type", Value: []byte(completedType)},
		{Key: "event_id", Value: []byte(id.String())},
		{Key: "content-type", Value: []byte("application/json")},
	}}, nil
}

func (p *Publisher) Completed(ctx context.Context, value trip.Trip) {
	ctx = trace.ContextWithSpanContext(p.lifetime, trace.SpanContextFromContext(ctx))
	record, err := completedRecord(p.topic, value)
	if err != nil {
		p.observeCompleted(ctx, value.ID, err)
		return
	}
	p.publish(ctx, record, true, func(err error) {
		p.observeCompleted(ctx, value.ID, err)
	})
}

func (p *Publisher) observeCompleted(ctx context.Context, id uuid.UUID, err error) {
	result := "ok"
	if err != nil {
		result = "error"
		p.logger.ErrorContext(ctx, "publish trip completed", "trip_id", id, "error", err)
	}
	p.events.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", completedType), attribute.String("result", result)))
}
