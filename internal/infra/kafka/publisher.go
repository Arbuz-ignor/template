package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Arbuz-ignor/template/internal/config"
	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

const completedType = "trip.completed"

type Publisher struct {
	client   *kgo.Client
	topic    string
	timeout  time.Duration
	logger   *slog.Logger
	duration metric.Float64Histogram
	events   metric.Int64Counter
}

func NewPublisher(cfg config.Broker, logger *slog.Logger, meter metric.Meter) (*Publisher, error) {
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	events, err := meter.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Addresses...), kgo.RecordDeliveryTimeout(cfg.Timeout))
	if err != nil {
		return nil, err
	}
	return &Publisher{client: client, topic: cfg.EventsTopic, timeout: cfg.Timeout, logger: logger, duration: duration, events: events}, nil
}

func (p *Publisher) Close() { p.client.Close() }

func (p *Publisher) Publish(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	start := time.Now()
	err := p.client.ProduceSync(ctx, record).FirstErr()
	p.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	return err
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
	record, err := completedRecord(p.topic, value)
	if err == nil {
		err = p.Publish(ctx, record)
	}
	result := "ok"
	if err != nil {
		result = "error"
		p.logger.ErrorContext(ctx, "publish trip completed", "trip_id", value.ID, "error", err)
	}
	p.events.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", completedType), attribute.String("result", result)))
}
