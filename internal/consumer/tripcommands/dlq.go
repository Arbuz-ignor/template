package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const initialChunkSize = 256 << 10

type dlqDelivery struct {
	handler  *Handler
	original *kgo.Record
	metadata []kgo.RecordHeader
	reason   string
	failure  error

	archive    []byte
	chunkKey   []byte
	chunkStart int
	chunkSize  int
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
	if err := d.publish(ctx); err != nil {
		d.failure = fmt.Errorf("publish command to DLQ: %w", err)
		return d.failure
	}
	d.handler.recordResult(ctx, resultDLQ)
	d.handler.logger.ErrorContext(ctx, "trip command sent to DLQ", "reason", d.reason, "partition", d.original.Partition, "offset", d.original.Offset)
	return nil
}

func (d *dlqDelivery) publish(ctx context.Context) error {
	if d.archive == nil {
		headers := append(append([]kgo.RecordHeader(nil), d.original.Headers...), d.metadata...)
		record := &kgo.Record{Topic: d.handler.topic, Key: d.original.Key, Value: d.original.Value, Headers: headers}
		err := d.handler.publish.PublishDLQ(ctx, record)
		if !isSizeError(err) {
			return err
		}
		archive, err := encodeDLQArchive(d.original)
		if err != nil {
			return fmt.Errorf("encode original command: %w", err)
		}
		d.archive = archive
		d.chunkKey = fmt.Appendf(nil, "%s/%d/%d", d.original.Topic, d.original.Partition, d.original.Offset)
		d.chunkSize = initialChunkSize
	}
	return d.publishChunks(ctx)
}

type archivedHeader struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

func encodeDLQArchive(record *kgo.Record) ([]byte, error) {
	headers := make([]archivedHeader, len(record.Headers))
	for i, header := range record.Headers {
		headers[i] = archivedHeader{Key: []byte(header.Key), Value: header.Value}
	}
	return json.Marshal(struct {
		Key     []byte           `json:"key"`
		Value   []byte           `json:"value"`
		Headers []archivedHeader `json:"headers"`
	}{Key: record.Key, Value: record.Value, Headers: headers})
}

func (d *dlqDelivery) publishChunks(ctx context.Context) error {
	for d.chunkStart < len(d.archive) {
		end := min(d.chunkStart+d.chunkSize, len(d.archive))
		headers := append(append([]kgo.RecordHeader(nil), d.metadata...),
			kgo.RecordHeader{Key: "dlq.format", Value: []byte("fragmented-json-v2")},
			kgo.RecordHeader{Key: "dlq.chunk_start", Value: strconv.AppendInt(nil, int64(d.chunkStart), 10)},
			kgo.RecordHeader{Key: "dlq.chunk_total_bytes", Value: strconv.AppendInt(nil, int64(len(d.archive)), 10)},
		)
		record := &kgo.Record{Topic: d.handler.topic, Key: d.chunkKey, Value: d.archive[d.chunkStart:end], Headers: headers}
		err := d.handler.publish.PublishDLQ(ctx, record)
		if isSizeError(err) && end-d.chunkStart > 1 {
			d.chunkSize = (end - d.chunkStart) / 2
			continue
		}
		if err != nil {
			return err
		}
		d.chunkStart = end
	}
	return nil
}

func isSizeError(err error) bool {
	return errors.Is(err, kerr.MessageTooLarge) || errors.Is(err, kerr.RecordListTooLarge)
}

func limitError(err error) string {
	message := err.Error()
	end := min(len(message), 512)
	for end < len(message) && !utf8.RuneStart(message[end]) {
		end--
	}
	return message[:end]
}
