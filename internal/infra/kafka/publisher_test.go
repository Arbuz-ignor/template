package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/Arbuz-ignor/template/internal/config"
	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

const unavailableTopic = "unavailable"

func TestCompletedRecord(t *testing.T) {
	at := time.Now().Truncate(time.Microsecond)
	value := trip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 100, StartedAt: at.Add(-time.Hour), FinishedAt: &at}
	record, err := completedRecord("events", value)
	if err != nil {
		t.Fatal(err)
	}
	var event completedEvent
	if err := json.Unmarshal(record.Value, &event); err != nil {
		t.Fatal(err)
	}
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	if record.Topic != "events" || string(record.Key) != value.ID.String() || event.TripID != value.ID ||
		event.UserID != value.UserID || event.DriverID != value.DriverID || event.Price != value.Price ||
		!event.StartedAt.Equal(value.StartedAt) || !event.FinishedAt.Equal(at) || event.OccurredAt.IsZero() {
		t.Fatalf("unexpected event: %+v", event)
	}
	if event.EventID == uuid.Nil || event.EventType != completedType || headers["event_id"] != event.EventID.String() ||
		headers["event_type"] != completedType || headers["content-type"] != "application/json" {
		t.Fatalf("unexpected headers: %v", headers)
	}
}

func TestPublishWaitIsBounded(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	publisher, err := NewPublisher(t.Context(), config.Broker{Addresses: []string{listener.Addr().String()}, Timeout: time.Second},
		slog.New(slog.DiscardHandler), metricnoop.NewMeterProvider().Meter("test"), tracenoop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if err := publisher.Publish(ctx, &kgo.Record{Topic: unavailableTopic}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("publish should stop on deadline, got %v", err)
	}
}

func TestSubsecondTimeoutDoesNotDelayTripCompletion(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	logger := slog.New(slog.DiscardHandler)
	p, err := NewPublisher(t.Context(), config.Broker{
		Addresses: []string{listener.Addr().String()}, EventsTopic: unavailableTopic, Timeout: 500 * time.Millisecond,
	}, logger, metricnoop.NewMeterProvider().Meter("test"), tracenoop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	now := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Completed(t.Context(), trip.Trip{ID: uuid.New(), FinishedAt: &now})
	}()
	select {
	case <-done:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("trip completion waited for Kafka")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if err := p.Publish(ctx, &kgo.Record{Topic: unavailableTopic}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("synchronous DLQ publish did not honor its deadline: %v", err)
	}
}
