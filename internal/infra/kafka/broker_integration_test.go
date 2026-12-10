//go:build integration

package kafka_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/Arbuz-ignor/template/internal/config"
	"github.com/Arbuz-ignor/template/internal/consumer/tripcommands"
	"github.com/Arbuz-ignor/template/internal/infra/kafka"
	"github.com/Arbuz-ignor/template/internal/infra/postgres"
	"github.com/Arbuz-ignor/template/internal/infra/telemetry"
	triprepo "github.com/Arbuz-ignor/template/internal/repository/trip"
	"github.com/Arbuz-ignor/template/internal/usecase/trip/create"
)

type events struct{}

func (events) Created(context.Context) {}

type scenario struct {
	ctx       context.Context
	cfg       config.Broker
	admin     *kadm.Client
	pool      *pgxpool.Pool
	publisher *kafka.Publisher
	traces    *tracetest.SpanRecorder
}

func newScenario(t *testing.T) scenario {
	t.Helper()
	brokers, db := os.Getenv("BROKER_BROKERS"), os.Getenv("DATABASE_URL")
	if brokers == "" || db == "" {
		t.Fatal("BROKER_BROKERS and DATABASE_URL are required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	t.Cleanup(cancel)
	prefix := "lab04-test-" + uuid.NewString()
	cfg := config.Broker{
		Addresses: strings.Split(brokers, ","), Timeout: 3 * time.Second,
		EventsTopic: prefix + "-events", CommandsTopic: prefix + "-commands", DLQTopic: prefix + "-dlq", Group: prefix,
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Addresses...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	topics := []string{cfg.CommandsTopic, cfg.DLQTopic, cfg.EventsTopic}
	created, err := admin.CreateTopics(ctx, 1, 1, nil, topics...)
	if err != nil || created.Error() != nil {
		t.Fatalf("create topics: %v, %v", err, created.Error())
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, _ = admin.DeleteTopics(cleanup, topics...)
	})
	recorder := tracetest.NewSpanRecorder()
	tracing := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	meters := noop.NewMeterProvider()
	dbTracer, err := telemetry.NewDatabaseTracer(tracing, meters)
	if err != nil {
		t.Fatal(err)
	}
	pgCfg, err := pgxpool.ParseConfig(db)
	if err != nil {
		t.Fatal(err)
	}
	pgCfg.ConnConfig.Tracer = dbTracer
	pool, err := pgxpool.NewWithConfig(ctx, pgCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	logger := slog.New(slog.DiscardHandler)
	meter := meters.Meter("test")
	tracer := tracing.Tracer("test")
	publisher, err := kafka.NewPublisher(ctx, cfg, logger, meter, tracer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(publisher.Close)
	repo := triprepo.NewRepository(pool, 2*time.Second)
	tx := postgres.NewTxManager(pool, 2*time.Second)
	handler, err := tripcommands.New(create.NewCommand(create.New(repo, tx, logger, events{}), repo), publisher, cfg.DLQTopic, logger, meter)
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := kafka.NewConsumer(cfg, handler.Handle, logger, meter, tracer)
	if err != nil {
		t.Fatal(err)
	}
	consumer.Start(ctx)
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := consumer.Stop(stop); err != nil {
			t.Error(err)
		}
	})
	return scenario{ctx: ctx, cfg: cfg, admin: admin, pool: pool, publisher: publisher, traces: recorder}
}

func (s scenario) send(t *testing.T, driver, commandID uuid.UUID) {
	t.Helper()
	point := map[string]float64{"latitude": 10, "longitude": 20}
	value, err := json.Marshal(map[string]any{
		"command_id": commandID, "user_id": uuid.New(), "driver_id": driver, "price": 100,
		"start_point": point, "end_point": point, "issued_at": time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.publisher.Publish(s.ctx, &kgo.Record{Topic: s.cfg.CommandsTopic, Key: []byte(driver.String()), Value: value}); err != nil {
		t.Fatal(err)
	}
}

func (s scenario) waitCommit(t *testing.T, expected int64) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		offsets, err := s.admin.FetchOffsets(s.ctx, s.cfg.Group)
		if err == nil {
			if got, ok := offsets.Lookup(s.cfg.CommandsTopic, 0); ok && got.Err == nil && got.At == expected {
				return
			}
		}
		select {
		case <-s.ctx.Done():
			t.Fatalf("command offset did not reach %d: %v", expected, s.ctx.Err())
		case <-ticker.C:
		}
	}
}

func TestCommandThroughBroker(t *testing.T) {
	s := newScenario(t)
	driver, commandID, nextDriver := uuid.New(), uuid.New(), uuid.New()
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := s.pool.Exec(cleanup, "DELETE FROM trips WHERE driver_id IN ($1, $2)", driver, nextDriver); err != nil {
			t.Error(err)
		}
	}()
	s.send(t, driver, commandID)
	s.waitCommit(t, 1)
	s.send(t, driver, commandID)
	if err := s.publisher.Publish(s.ctx, &kgo.Record{Topic: s.cfg.CommandsTopic, Key: []byte(driver.String()), Value: []byte("{broken")}); err != nil {
		t.Fatal(err)
	}
	s.send(t, nextDriver, uuid.New())
	s.waitCommit(t, 4)
	for _, id := range []uuid.UUID{driver, nextDriver} {
		var count int
		if err := s.pool.QueryRow(s.ctx, "SELECT count(*) FROM trips WHERE driver_id=$1", id).Scan(&count); err != nil || count != 1 {
			t.Fatalf("driver trips = %d, err = %v", count, err)
		}
	}
	s.checkDLQ(t)
	s.checkTrace(t)
}

func (s scenario) checkDLQ(t *testing.T) {
	t.Helper()
	reader, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Addresses...), kgo.ConsumeTopics(s.cfg.DLQTopic))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	records := reader.PollRecords(s.ctx, 1).Records()
	if len(records) != 1 || string(records[0].Value) != "{broken" {
		t.Fatalf("unexpected DLQ records: %v", records)
	}
	headers := make(map[string]string, len(records[0].Headers))
	for _, header := range records[0].Headers {
		headers[header.Key] = string(header.Value)
	}
	if headers["dlq.original_offset"] != "2" || headers["dlq.reason"] != "invalid_json" ||
		headers["dlq.original_topic"] != s.cfg.CommandsTopic || headers["dlq.original_partition"] != "0" ||
		headers["dlq.error"] == "" || headers["dlq.occurred_at"] == "" {
		t.Fatalf("unexpected DLQ headers: %v", headers)
	}
	latest, err := s.admin.ListEndOffsets(s.ctx, s.cfg.DLQTopic)
	if end, ok := latest.Lookup(s.cfg.DLQTopic, 0); err != nil || !ok || end.Offset != 1 {
		t.Fatalf("expected one DLQ record, got %v, %v", end, err)
	}
}

func (s scenario) checkTrace(t *testing.T) {
	t.Helper()
	published := make(map[trace.SpanID]trace.TraceID)
	consumed := make(map[trace.SpanID]trace.TraceID)
	spans := s.traces.Ended()
	for _, span := range spans {
		if span.Name() == "publish" {
			published[span.SpanContext().SpanID()] = span.SpanContext().TraceID()
		}
		if span.Name() == "consume" {
			consumed[span.SpanContext().SpanID()] = span.SpanContext().TraceID()
		}
	}
	linkedDB := false
	for _, span := range spans {
		if span.Name() == "consume" && published[span.Parent().SpanID()] != span.SpanContext().TraceID() {
			t.Fatal("consume is not a child of publish")
		}
		if consumed[span.Parent().SpanID()] != span.SpanContext().TraceID() {
			continue
		}
		for _, tag := range span.Attributes() {
			if tag.Key == "db.operation.name" && strings.EqualFold(tag.Value.AsString(), "insert") {
				linkedDB = true
			}
		}
	}
	if !linkedDB {
		for _, span := range spans {
			t.Logf("span=%s trace=%s parent=%s attrs=%v", span.Name(), span.SpanContext().TraceID(), span.Parent().SpanID(), span.Attributes())
		}
		t.Fatal("missing publish → consume → INSERT chain")
	}
}
