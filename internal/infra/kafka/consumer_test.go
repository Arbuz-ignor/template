package kafka

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"

	"github.com/Arbuz-ignor/template/internal/config"
	"github.com/Arbuz-ignor/template/internal/consumer/tripcommands"
	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestConsumerLogsStartAndStop(t *testing.T) {
	var logs bytes.Buffer
	consumer := &Consumer{
		cfg:    config.Broker{CommandsTopic: "commands", Group: "trips"},
		logger: slog.New(slog.NewTextHandler(&logs, nil)),
	}
	read, stop := context.WithCancel(t.Context())
	stop()
	consumer.run(read, t.Context())
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "Kafka consumer started") || !strings.Contains(lines[1], "Kafka consumer stopped") {
		t.Fatalf("unexpected lifecycle logs: %s", logs.String())
	}
	for _, line := range lines {
		if !strings.Contains(line, "level=INFO") || !strings.Contains(line, "topic=commands") || !strings.Contains(line, "group=trips") {
			t.Fatalf("unexpected log: %s", line)
		}
	}
}

func TestTotalLagNeedsAllPartitions(t *testing.T) {
	const topic = "trip.commands.v1"
	lag := kadm.GroupLag{topic: {0: {Lag: 3}, 1: {Lag: 5}}}
	if total, ok := totalLag(lag); !ok || total != 8 {
		t.Fatalf("total lag: %d, ok=%v", total, ok)
	}
	missing := errors.New("missing offset")
	for _, part := range []kadm.GroupMemberLag{
		{Err: missing},
		{Lag: -1},
		{Start: kadm.ListedOffset{Err: missing}},
		{End: kadm.ListedOffset{Err: missing}},
	} {
		lag[topic][1] = part
		if total, ok := totalLag(lag); ok {
			t.Fatalf("accepted partial lag: %d", total)
		}
	}
	if _, ok := totalLag(nil); ok {
		t.Fatal("accepted empty lag")
	}
	if total, ok := totalLag(kadm.GroupLag{topic: {0: {Lag: 0}}}); !ok || total != 0 {
		t.Fatal("rejected zero lag")
	}
}

func TestGroupSessionErrorKeepsConsumerClient(t *testing.T) {
	consumer := &Consumer{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	batch := kgo.Fetches{{Topics: []kgo.FetchTopic{{Partitions: []kgo.FetchPartition{{
		Err: &kgo.ErrGroupSession{Err: errors.New("broker unavailable")},
	}}}}}}
	if err := consumer.fetchError(t.Context(), batch); err != nil {
		t.Fatalf("the client can rejoin on its own: %v", err)
	}
}

func TestCommitStopsAtFirstUnprocessedRecordInEachPartition(t *testing.T) {
	failure := errors.New("DLQ write failed")
	read, stop := context.WithCancel(t.Context())
	defer stop()
	consumer := &Consumer{
		cfg:    config.Broker{Timeout: time.Second},
		logger: slog.New(slog.DiscardHandler),
		tracer: noop.NewTracerProvider().Tracer("test"),
		handle: func(_ context.Context, record *kgo.Record) error {
			if record.Offset == 11 {
				stop()
				return failure
			}
			if record.Offset == 12 {
				t.Error("processed a later record in the failed partition")
			}
			return nil
		},
	}
	workers := newPartitionWorkers(consumer, read, t.Context())
	var committed []int64
	workers.consume(t.Context(), []*kgo.Record{{Offset: 10}, {Offset: 11}, {Offset: 12}}, func(_ context.Context, records ...*kgo.Record) error {
		committed = append(committed, records[0].Offset)
		return nil
	})
	if !slices.Equal(committed, []int64{10}) {
		t.Fatalf("committed %v", committed)
	}
}

func TestStopReadingFinishesOnlyTheRunningCommand(t *testing.T) {
	read, stop := context.WithCancel(t.Context())
	defer stop()
	consumer := &Consumer{
		cfg:    config.Broker{Timeout: time.Second},
		logger: slog.New(slog.DiscardHandler),
		tracer: noop.NewTracerProvider().Tracer("test"),
		handle: func(ctx context.Context, record *kgo.Record) error {
			if record.Offset != 10 {
				t.Fatalf("started offset %d during shutdown", record.Offset)
			}
			stop()
			if ctx.Err() != nil {
				t.Fatal("canceled the running command")
			}
			return nil
		},
	}
	workers := newPartitionWorkers(consumer, read, t.Context())
	var committed []int64
	workers.consume(t.Context(), []*kgo.Record{{Offset: 10}, {Offset: 11}}, func(ctx context.Context, records ...*kgo.Record) error {
		if ctx.Err() != nil {
			t.Fatal("canceled the running command's commit")
		}
		committed = append(committed, records[0].Offset)
		return nil
	})
	if !slices.Equal(committed, []int64{10}) {
		t.Fatalf("committed %v", committed)
	}
}

type failedTripCreator struct{ calls int }

func (c *failedTripCreator) Execute(context.Context, uuid.UUID, trip.Trip) (bool, error) {
	c.calls++
	if c.calls == 1 {
		return false, errors.New("database temporarily unavailable")
	}
	return false, nil
}

type intermittentDLQ struct{ calls int }

func (p *intermittentDLQ) PublishDLQ(context.Context, *kgo.Record) error {
	p.calls++
	if p.calls == 1 {
		return errors.New("DLQ temporarily unavailable")
	}
	return nil
}

func TestDLQFailureRetriesOnlyPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	creator, dlq := &failedTripCreator{}, &intermittentDLQ{}
	logger := slog.New(slog.DiscardHandler)
	handler, err := tripcommands.New(creator, dlq, "test.dlq", logger, metricnoop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	consumer := &Consumer{
		cfg: config.Broker{Timeout: time.Second}, tracer: noop.NewTracerProvider().Tracer("test"),
		handle: handler.Handle, logger: logger,
	}
	driver := uuid.NewString()
	value := []byte(`{"command_id":"` + uuid.NewString() + `","user_id":"` + uuid.NewString() + `","driver_id":"` + driver + `","start_point":{"latitude":1,"longitude":2},"end_point":{"latitude":2,"longitude":3},"price":1,"issued_at":"2026-12-09T15:00:00Z"}`)
	workers := newPartitionWorkers(consumer, ctx, ctx)
	committed := 0
	workers.consume(ctx, []*kgo.Record{{Topic: "test.commands", Key: []byte(driver), Value: value}}, func(context.Context, ...*kgo.Record) error {
		committed++
		return nil
	})
	if creator.calls != 1 || dlq.calls != 2 || committed != 1 {
		t.Fatalf("create=%d, DLQ=%d, commits=%d", creator.calls, dlq.calls, committed)
	}
}
