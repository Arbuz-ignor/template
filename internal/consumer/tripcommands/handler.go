package tripcommands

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

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

const resultDLQ = "dlq"

type commandCreator interface {
	Execute(context.Context, uuid.UUID, trip.Trip) (bool, error)
}

type publisher interface {
	PublishDLQ(context.Context, *kgo.Record) error
}

type Handler struct {
	create   commandCreator
	publish  publisher
	topic    string
	logger   *slog.Logger
	consumed metric.Int64Counter
}

func New(create commandCreator, publish publisher, topic string, logger *slog.Logger, meter metric.Meter) (*Handler, error) {
	consumed, err := meter.Int64Counter("tripgo.commands.consumed")
	if err != nil {
		return nil, err
	}
	return &Handler{create: create, publish: publish, topic: topic, logger: logger, consumed: consumed}, nil
}

type createCommand struct {
	CommandID uuid.UUID    `json:"command_id"`
	UserID    uuid.UUID    `json:"user_id"`
	DriverID  uuid.UUID    `json:"driver_id"`
	Start     *coordinates `json:"start_point"`
	End       *coordinates `json:"end_point"`
	Price     *int64       `json:"price"`
	IssuedAt  time.Time    `json:"issued_at"`
}

type coordinates struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func (c *coordinates) present() bool {
	return c != nil && c.Latitude != nil && c.Longitude != nil
}

func (c createCommand) input(key string) (trip.Trip, error) {
	if c.CommandID == uuid.Nil || c.UserID == uuid.Nil || c.DriverID == uuid.Nil || c.IssuedAt.IsZero() ||
		c.Price == nil || !c.Start.present() || !c.End.present() {
		return trip.Trip{}, fmt.Errorf("missing required command fields")
	}
	driverID, err := uuid.Parse(key)
	if err != nil || driverID != c.DriverID {
		return trip.Trip{}, fmt.Errorf("record key must match driver_id")
	}
	input := trip.Trip{
		UserID: c.UserID, DriverID: c.DriverID, Price: *c.Price,
		StartPoint: trip.Coordinates{Latitude: *c.Start.Latitude, Longitude: *c.Start.Longitude},
		EndPoint:   trip.Coordinates{Latitude: *c.End.Latitude, Longitude: *c.End.Longitude},
	}
	return input, input.Validate()
}

func (h *Handler) Handle(ctx context.Context, record *kgo.Record) error {
	result, reason, err := h.process(ctx, record)
	if err == nil {
		h.recordResult(ctx, result)
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	delivery := h.newDLQDelivery(record, reason, err)
	if err := delivery.RetryDLQ(ctx); err != nil {
		return delivery
	}
	return nil
}

func (h *Handler) recordResult(ctx context.Context, result string) {
	h.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (h *Handler) process(ctx context.Context, record *kgo.Record) (result, reason string, err error) {
	var command createCommand
	if err := json.Unmarshal(record.Value, &command); err != nil {
		return "", "invalid_json", err
	}
	input, err := command.input(string(record.Key))
	if err != nil {
		return "", "invalid_command", err
	}
	duplicate, err := h.create.Execute(ctx, command.CommandID, input)
	if err != nil {
		return "", "processing_error", err
	}
	if duplicate {
		return "duplicate", "", nil
	}
	return "ok", "", nil
}
