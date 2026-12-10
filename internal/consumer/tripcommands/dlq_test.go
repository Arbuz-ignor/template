package tripcommands

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
)

type dlqFailureProbe struct {
	calls []int
}

func (p *dlqFailureProbe) PublishDLQ(_ context.Context, record *kgo.Record) error {
	var offset int
	for _, header := range record.Headers {
		if header.Key == "dlq.chunk_start" {
			offset, _ = strconv.Atoi(string(header.Value))
			break
		}
	}
	p.calls = append(p.calls, offset)
	switch len(p.calls) {
	case 1:
		return kerr.RecordListTooLarge
	case 3:
		return errors.New("DLQ unavailable between fragments")
	default:
		return nil
	}
}

func TestDLQRetryContinuesAtUnacknowledgedFragment(t *testing.T) {
	p := &dlqFailureProbe{}
	h, err := New(nil, p, "test.dlq", slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	original := &kgo.Record{Topic: "test.commands", Key: []byte("driver"), Value: bytes.Repeat([]byte{1}, 400<<10)}
	delivery := h.newDLQDelivery(original, "invalid_json", errors.New("invalid input"))
	if err := delivery.RetryDLQ(t.Context()); err == nil {
		t.Fatal("wanted a failure after the first fragment")
	}
	if err := delivery.RetryDLQ(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(p.calls, []int{0, 0, initialChunkSize, initialChunkSize, 2 * initialChunkSize}) {
		t.Fatalf("unexpected fragment attempts: %v", p.calls)
	}
}
