package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestGroupSessionErrorKeepsConsumerClient(t *testing.T) {
	consumer := &Consumer{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	batch := kgo.Fetches{{Topics: []kgo.FetchTopic{{Partitions: []kgo.FetchPartition{{
		Err: &kgo.ErrGroupSession{Err: errors.New("broker unavailable")},
	}}}}}}
	if err := consumer.handleBatch(t.Context(), t.Context(), nil, batch); err != nil {
		t.Fatalf("the client can rejoin on its own: %v", err)
	}
}

func TestCommitStopsAtFirstUnprocessedRecordInEachPartition(t *testing.T) {
	failure := errors.New("DLQ write failed")
	consumer := &Consumer{
		tracer: noop.NewTracerProvider().Tracer("test"),
		handle: func(_ context.Context, record *kgo.Record) error {
			if record.Partition == 0 && record.Offset == 11 {
				return failure
			}
			if record.Partition == 0 && record.Offset == 12 {
				t.Error("processed a later record in the failed partition")
			}
			return nil
		},
	}
	parts := []kgo.FetchTopicPartition{
		{FetchPartition: kgo.FetchPartition{Records: []*kgo.Record{{Partition: 0, Offset: 10}, {Partition: 0, Offset: 11}, {Partition: 0, Offset: 12}}}},
		{FetchPartition: kgo.FetchPartition{Records: []*kgo.Record{{Partition: 1, Offset: 15}, {Partition: 1, Offset: 16}}}},
	}
	offsets, err := consumer.processBatch(t.Context(), t.Context(), parts)
	if !errors.Is(err, failure) || len(offsets) != 2 || offsets[0].Offset != 10 || offsets[1].Offset != 16 {
		t.Fatalf("offsets=%v, error=%v", offsets, err)
	}
}
