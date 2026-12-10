//go:build integration

package kafka_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/Arbuz-ignor/template/internal/config"
	"github.com/Arbuz-ignor/template/internal/infra/kafka"
)

func TestFastPartitionCanCommitWhileOtherPartitionIsBusy(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	cfg := config.Broker{
		Addresses: strings.Split(os.Getenv("BROKER_BROKERS"), ","), Timeout: 3 * time.Second,
		CommandsTopic: "partition-test-" + uuid.NewString(), Group: "partition-test-" + uuid.NewString(),
	}
	raw, err := kgo.NewClient(kgo.SeedBrokers(cfg.Addresses...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	admin := kadm.NewClient(raw)
	created, err := admin.CreateTopics(ctx, 2, 1, nil, cfg.CommandsTopic)
	if err != nil || created.Error() != nil {
		t.Fatalf("create topic: %v, %v", err, created.Error())
	}
	defer func() { _, _ = admin.DeleteTopics(ctx, cfg.CommandsTopic) }()
	slowStarted := make(chan struct{})
	release := make(chan struct{})
	consumer, err := kafka.NewConsumer(cfg, func(ctx context.Context, record *kgo.Record) error {
		if record.Partition == 0 {
			close(slowStarted)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}, slog.New(slog.DiscardHandler), metricnoop.NewMeterProvider().Meter("test"), tracenoop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	consumer.Start(ctx)
	defer func() {
		close(release)
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := consumer.Stop(stop); err != nil {
			t.Error(err)
		}
	}()
	for _, partition := range []int32{0, 1} {
		if err := raw.ProduceSync(ctx, &kgo.Record{Topic: cfg.CommandsTopic, Partition: partition}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-slowStarted:
	case <-ctx.Done():
		t.Fatal("slow partition never started")
	}
	if err := awaitOffset(ctx, admin, cfg, 1, 1); err != nil {
		t.Fatalf("fast partition could not commit: %v", err)
	}
	if err := raw.ProduceSync(ctx, &kgo.Record{Topic: cfg.CommandsTopic, Partition: 1}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := awaitOffset(ctx, admin, cfg, 1, 2); err != nil {
		t.Fatalf("fast partition could not read again: %v", err)
	}
}

func awaitOffset(ctx context.Context, admin *kadm.Client, cfg config.Broker, partition int32, expected int64) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		offsets, err := admin.FetchOffsets(ctx, cfg.Group)
		if offset, ok := offsets.Lookup(cfg.CommandsTopic, partition); err == nil && ok && offset.Err == nil && offset.At == expected {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func TestLargeMalformedCommandKeepsOneOriginalRecord(t *testing.T) {
	s := newScenario(t)
	topicLimit, err := s.admin.AlterTopicConfigs(s.ctx, []kadm.AlterConfig{
		{Op: kadm.SetConfig, Name: "max.message.bytes", Value: kadm.StringPtr("8388608")},
	}, s.cfg.DLQTopic)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := topicLimit.On(s.cfg.DLQTopic, nil); err != nil || result.Err != nil {
		t.Fatalf("configure DLQ headroom: %v, %v", err, result.Err)
	}
	raw, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Addresses...), kgo.ProducerBatchMaxBytes(1<<20),
		kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.ConsumeTopics(s.cfg.DLQTopic))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	value := make([]byte, 1048320)
	if _, err := rand.Read(value); err != nil {
		t.Fatal(err)
	}
	value[0] = '!'
	key := []byte("driver")
	originalHeaders := []kgo.RecordHeader{
		{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")},
		{Key: "custom", Value: []byte{0, 0xFF, 0xAA}},
	}
	if err := raw.ProduceSync(s.ctx, &kgo.Record{Topic: s.cfg.CommandsTopic, Key: key, Value: value, Headers: originalHeaders}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	s.waitCommit(t, 1)
	batch := raw.PollRecords(s.ctx, 1)
	if err := batch.Err(); err != nil {
		t.Fatal(err)
	}
	records := batch.Records()
	if len(records) != 1 {
		t.Fatalf("expected one record, found %d", len(records))
	}
	latest, err := s.admin.ListEndOffsets(s.ctx, s.cfg.DLQTopic)
	if end, ok := latest.Lookup(s.cfg.DLQTopic, 0); err != nil || !ok || end.Offset != 1 {
		t.Fatalf("expected exactly one DLQ record, got %v, %v", end, err)
	}
	dead := records[0]
	if !bytes.Equal(dead.Key, key) || !bytes.Equal(dead.Value, value) || len(dead.Headers) != len(originalHeaders)+6 {
		t.Fatalf("DLQ did not preserve the original record: key=%q bytes=%d headers=%d", dead.Key, len(dead.Value), len(dead.Headers))
	}
	if !slices.EqualFunc(dead.Headers[:len(originalHeaders)], originalHeaders, func(a, b kgo.RecordHeader) bool {
		return a.Key == b.Key && bytes.Equal(a.Value, b.Value)
	}) {
		t.Fatal("original headers, including traceparent, were changed")
	}
}

func TestCompressedMalformedCommandDoesNotBlockPartition(t *testing.T) {
	for _, tc := range []struct {
		name       string
		size       int
		fragmented bool
	}{
		{name: "one original record", size: 9 << 20},
		{name: "reconstruct oversized record", size: 17 << 20, fragmented: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newScenario(t)
			driver := uuid.New()
			defer func() {
				cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if _, err := s.pool.Exec(cleanup, "DELETE FROM trips WHERE driver_id = $1", driver); err != nil {
					t.Error(err)
				}
			}()
			client, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Addresses...), kgo.ProducerBatchMaxBytes(24<<20),
				kgo.ProducerBatchCompression(kgo.ZstdCompression()), kgo.ConsumeTopics(s.cfg.DLQTopic))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			original := &kgo.Record{
				Topic: s.cfg.CommandsTopic, Key: []byte(driver.String()), Value: bytes.Repeat([]byte{'!'}, tc.size),
				Headers: []kgo.RecordHeader{{Key: "binary", Value: []byte{0, 0xFE}}, {Key: "binary", Value: []byte{1, 0xFF}}},
			}
			if err := client.ProduceSync(s.ctx, original).FirstErr(); err != nil {
				t.Fatal(err)
			}
			s.send(t, driver, uuid.New())
			s.waitCommit(t, 2)
			var trips int
			if err := s.pool.QueryRow(s.ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", driver).Scan(&trips); err != nil || trips != 1 {
				t.Fatalf("following command created %d trips: %v", trips, err)
			}
			count, err := s.admin.ListEndOffsets(s.ctx, s.cfg.DLQTopic)
			end, ok := count.Lookup(s.cfg.DLQTopic, 0)
			if err != nil || !ok || end.Offset == 0 || (end.Offset > 1) != tc.fragmented {
				t.Fatalf("unexpected DLQ end offset: %v, %v", end, err)
			}
			var records []*kgo.Record
			for int64(len(records)) < end.Offset {
				batch := client.PollRecords(s.ctx, int(end.Offset)-len(records))
				if err := batch.Err(); err != nil {
					t.Fatal(err)
				}
				records = append(records, batch.Records()...)
			}
			if tc.fragmented {
				verifyDLQChunks(t, original, records)
			} else if !bytes.Equal(records[0].Key, original.Key) || !bytes.Equal(records[0].Value, original.Value) {
				t.Fatal("single DLQ record differs from input")
			}
		})
	}
}

func verifyDLQChunks(t *testing.T, original *kgo.Record, records []*kgo.Record) {
	t.Helper()
	var combined []byte
	var expected int
	for _, record := range records {
		headers := make(map[string]string, len(record.Headers))
		for _, header := range record.Headers {
			headers[header.Key] = string(header.Value)
		}
		start, startErr := strconv.Atoi(headers["dlq.chunk_start"])
		total, totalErr := strconv.Atoi(headers["dlq.chunk_total_bytes"])
		if startErr != nil || totalErr != nil || start != len(combined) || (start > 0 && total != expected) ||
			headers["dlq.format"] != "fragmented-json-v2" || headers["dlq.original_topic"] != original.Topic ||
			headers["dlq.original_offset"] != "0" || headers["dlq.original_partition"] != "0" {
			t.Fatalf("invalid DLQ chunk headers: %v", headers)
		}
		expected = total
		combined = append(combined, record.Value...)
	}
	var archived struct {
		Key, Value []byte
		Headers    []struct{ Key, Value []byte }
	}
	if len(combined) != expected {
		t.Fatalf("received %d of %d archive bytes", len(combined), expected)
	}
	if err := json.Unmarshal(combined, &archived); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(archived.Key, original.Key) || !bytes.Equal(archived.Value, original.Value) ||
		len(archived.Headers) != len(original.Headers) {
		t.Fatal("reconstructed DLQ record differs from input")
	}
	for i, header := range archived.Headers {
		if string(header.Key) != original.Headers[i].Key || !bytes.Equal(header.Value, original.Headers[i].Value) {
			t.Fatalf("reconstructed DLQ header %d differs from input", i)
		}
	}
}
