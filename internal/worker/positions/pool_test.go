package positions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func request() trip.PositionRequest {
	return trip.PositionRequest{TripID: uuid.New(), DriverID: uuid.New()}
}

func newTestPool(t *testing.T, size, workers int, timeout time.Duration, push gateway) *pool {
	t.Helper()
	s, err := newSignals(tracenoop.NewTracerProvider().Tracer("test"), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return newPool(size, workers, timeout, push, slog.New(slog.DiscardHandler), s)
}

func TestQueueDeduplicatesCancelsAndDrops(t *testing.T) {
	cancelled, kept := request(), request()
	push := NewMockgateway(gomock.NewController(t))
	push.EXPECT().RequestPosition(gomock.Any(), kept).Return(nil)
	p := newTestPool(t, 2, 1, time.Second, push)
	if first, second := p.enqueue(t.Context(), cancelled), p.enqueue(t.Context(), kept); first != queued || second != queued {
		t.Fatalf("first=%s second=%s", first, second)
	}
	if result := p.enqueue(t.Context(), kept); result != duplicate {
		t.Fatalf("duplicate: %s", result)
	}
	if result := p.enqueue(t.Context(), request()); result != dropped {
		t.Fatalf("full queue: %s", result)
	}
	p.cancel(cancelled.TripID)
	p.close()
	p.run(t.Context())
}

func TestCancelledTaskCanBeQueuedAgainBeforeItIsConsumed(t *testing.T) {
	first := request()
	replacement := trip.PositionRequest{TripID: first.TripID, DriverID: uuid.New()}
	push := NewMockgateway(gomock.NewController(t))
	push.EXPECT().RequestPosition(gomock.Any(), replacement).Return(nil)
	p := newTestPool(t, 2, 1, time.Second, push)

	ctx := t.Context()
	if got := p.enqueue(ctx, first); got != queued {
		t.Fatalf("first enqueue: %s", got)
	}
	p.cancel(first.TripID)
	if got := p.enqueue(ctx, replacement); got != queued {
		t.Fatalf("replacement enqueue: %s", got)
	}
	p.close()
	p.run(ctx)
}

func TestPoolContinuesAfterPushError(t *testing.T) {
	first, next := request(), request()
	push := NewMockgateway(gomock.NewController(t))
	gomock.InOrder(
		push.EXPECT().RequestPosition(gomock.Any(), first).Return(errors.New("push unavailable")),
		push.EXPECT().RequestPosition(gomock.Any(), next).Return(nil),
	)
	p := newTestPool(t, 2, 1, time.Second, push)
	p.enqueue(t.Context(), first)
	p.enqueue(t.Context(), next)
	p.close()
	p.run(t.Context())
}

func TestPoolRecoversFromPushPanic(t *testing.T) {
	first, next := request(), request()
	push := NewMockgateway(gomock.NewController(t))
	gomock.InOrder(
		push.EXPECT().RequestPosition(gomock.Any(), first).
			DoAndReturn(func(context.Context, trip.PositionRequest) error { panic("push crashed") }),
		push.EXPECT().RequestPosition(gomock.Any(), next).Return(nil),
	)
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	signals, err := newSignals(tracenoop.NewTracerProvider().Tracer("test"), provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	p := newPool(2, 1, time.Second, push, logger, signals)
	p.enqueue(t.Context(), first)
	p.enqueue(t.Context(), next)
	p.close()
	p.run(t.Context())

	var log struct {
		Level  string
		Error  string
		Stack  string
		TripID string `json:"trip_id"`
	}
	if err := json.Unmarshal(logs.Bytes(), &log); err != nil {
		t.Fatal(err)
	}
	if log.Level != "ERROR" || log.Error != "position push panicked: push crashed" || log.Stack == "" || log.TripID != first.TripID.String() {
		t.Fatalf("panic log: %+v", log)
	}

	counts := requestCounts(t, reader)
	if len(counts) != 2 || counts["error"] != 1 || counts["success"] != 1 {
		t.Fatalf("push results: %v", counts)
	}
}

func requestCounts(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]int64)
	for _, scope := range data.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "tripgo.position_requests" {
				continue
			}
			sum, ok := metric.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("unexpected metric data: %T", metric.Data)
			}
			for _, point := range sum.DataPoints {
				result, ok := point.Attributes.Value("result")
				if !ok {
					t.Fatal("push result attribute is missing")
				}
				counts[result.AsString()] += point.Value
			}
		}
	}
	return counts
}

func TestPoolUsesFixedNumberOfWorkers(t *testing.T) {
	const workers, jobs = 2, 6
	started := make(chan trip.PositionRequest, jobs)
	release := make(chan struct{})
	var active, peak atomic.Int32
	push := NewMockgateway(gomock.NewController(t))
	push.EXPECT().RequestPosition(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, job trip.PositionRequest) error {
		current := active.Add(1)
		for previous := peak.Load(); current > previous && !peak.CompareAndSwap(previous, current); previous = peak.Load() {
		}
		defer active.Add(-1)
		started <- job
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}).Times(jobs)
	p := newTestPool(t, jobs, workers, 5*time.Second, push)
	for range jobs {
		p.enqueue(t.Context(), request())
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.run(ctx)
	}()
	p.close()
	for range workers {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("workers did not start")
		}
	}
	close(release)
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("queue did not drain")
	}
	if got := peak.Load(); got != workers || len(started) != jobs-workers {
		t.Fatalf("peak workers=%d processed=%d", got, len(started)+workers)
	}
}
