package positions

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

type pushFunc func(context.Context, trip.PositionRequest) error

func (f pushFunc) RequestPosition(ctx context.Context, job trip.PositionRequest) error {
	return f(ctx, job)
}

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
	calls := make(chan trip.PositionRequest, 3)
	push := pushFunc(func(_ context.Context, job trip.PositionRequest) error {
		calls <- job
		return nil
	})
	p := newTestPool(t, 2, 1, time.Second, push)
	cancelled, kept := request(), request()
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
	close(calls)
	var sent []trip.PositionRequest
	for job := range calls {
		sent = append(sent, job)
	}
	if len(sent) != 1 || sent[0] != kept {
		t.Fatalf("sent: %+v", sent)
	}
}

func TestPoolContinuesAfterPushError(t *testing.T) {
	var calls int
	push := pushFunc(func(context.Context, trip.PositionRequest) error {
		calls++
		return errors.New("push unavailable")
	})
	p := newTestPool(t, 2, 1, time.Second, push)
	p.enqueue(t.Context(), request())
	p.enqueue(t.Context(), request())
	p.close()
	p.run(t.Context())
	if calls != 2 {
		t.Fatalf("push attempts: %d", calls)
	}
}

func TestPoolUsesFixedNumberOfWorkers(t *testing.T) {
	const workers, jobs = 2, 6
	started := make(chan trip.PositionRequest, jobs)
	release := make(chan struct{})
	var active, peak atomic.Int32
	push := pushFunc(func(ctx context.Context, job trip.PositionRequest) error {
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
	})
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
