package tripcommands

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
)

type dlqDelivery struct {
	handler  *Handler
	original *kgo.Record
	metadata []kgo.RecordHeader
	reason   string
	failure  error
}

func (h *Handler) newDLQDelivery(record *kgo.Record, reason string, cause error) *dlqDelivery {
	return &dlqDelivery{
		handler: h, original: record, reason: reason,
		metadata: []kgo.RecordHeader{
			{Key: "dlq.reason", Value: []byte(reason)},
			{Key: "dlq.error", Value: []byte(limitError(cause))},
			{Key: "dlq.original_topic", Value: []byte(record.Topic)},
			{Key: "dlq.original_partition", Value: strconv.AppendInt(nil, int64(record.Partition), 10)},
			{Key: "dlq.original_offset", Value: strconv.AppendInt(nil, record.Offset, 10)},
			{Key: "dlq.occurred_at", Value: time.Now().UTC().AppendFormat(nil, time.RFC3339Nano)},
		},
	}
}

func (d *dlqDelivery) Error() string { return d.failure.Error() }

func (d *dlqDelivery) Unwrap() error { return d.failure }

func (d *dlqDelivery) RetryDLQ(ctx context.Context) error {
	headers := slices.Concat(d.original.Headers, d.metadata)
	record := &kgo.Record{Topic: d.handler.topic, Key: d.original.Key, Value: d.original.Value, Headers: headers}
	if err := d.handler.publish.PublishDLQ(ctx, record); err != nil {
		d.failure = fmt.Errorf("publish command to DLQ: %w", err)
		return d.failure
	}
	d.handler.recordResult(ctx, resultDLQ)
	d.handler.logger.ErrorContext(ctx, "trip command sent to DLQ", "reason", d.reason, "partition", d.original.Partition, "offset", d.original.Offset)
	return nil
}

func limitError(err error) string {
	message := err.Error()
	end := min(len(message), 512)
	for end < len(message) && !utf8.RuneStart(message[end]) {
		end--
	}
	return message[:end]
}
