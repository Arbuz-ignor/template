package tripcommands

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
)

type dlqFailureProbe struct {
	calls []*kgo.Record
}

func (p *dlqFailureProbe) PublishDLQ(_ context.Context, record *kgo.Record) error {
	p.calls = append(p.calls, record)
	if len(p.calls) == 1 {
		return kerr.RecordListTooLarge
	}
	return nil
}

func TestDLQRetryKeepsOriginalRecord(t *testing.T) {
	p := &dlqFailureProbe{}
	h, err := New(nil, p, "test.dlq", slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	original := &kgo.Record{
		Topic: "test.commands", Key: []byte("driver"), Value: bytes.Repeat([]byte{'!'}, 1<<20),
		Headers: []kgo.RecordHeader{{Key: "binary", Value: []byte{0, 0xFF}}},
	}
	delivery := h.newDLQDelivery(original, "invalid_json", errors.New("invalid input"))
	if err := delivery.RetryDLQ(t.Context()); !errors.Is(err, kerr.RecordListTooLarge) || len(p.calls) != 1 {
		t.Fatalf("first attempt: %v, calls=%d", err, len(p.calls))
	}
	if err := delivery.RetryDLQ(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(p.calls) != 2 || !reflect.DeepEqual(p.calls[0], p.calls[1]) {
		t.Fatal("retry changed the DLQ record")
	}
	got := p.calls[1]
	if got.Topic != "test.dlq" || !bytes.Equal(got.Key, original.Key) || !bytes.Equal(got.Value, original.Value) ||
		len(got.Headers) != 7 || !reflect.DeepEqual(got.Headers[0], original.Headers[0]) {
		t.Fatal("DLQ record differs from input")
	}
}
