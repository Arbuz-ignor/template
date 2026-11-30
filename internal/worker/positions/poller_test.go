package positions

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

type sourceFunc func(context.Context, time.Duration) ([]trip.PositionRequest, error)

func (f sourceFunc) StaleTrips(ctx context.Context, staleAfter time.Duration) ([]trip.PositionRequest, error) {
	return f(ctx, staleAfter)
}

type manualTicker struct {
	ticks <-chan time.Time
}

func (t manualTicker) Ticks() <-chan time.Time { return t.ticks }

func (manualTicker) Stop() {}

func newTestPoller(t *testing.T, settings Settings, src source, push gateway) *Poller {
	t.Helper()
	p, err := New(settings, src, push, slog.New(slog.DiscardHandler), tracenoop.NewTracerProvider().Tracer("test"), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestArrivalDuringDatabaseScanCancelsStaleResult(t *testing.T) {
	ticks := make(chan time.Time)
	scanning := make(chan struct{}, 1)
	results := make(chan []trip.PositionRequest)
	calls := make(chan trip.PositionRequest, 2)
	source := sourceFunc(func(ctx context.Context, staleAfter time.Duration) ([]trip.PositionRequest, error) {
		if staleAfter != time.Minute {
			return nil, fmt.Errorf("unexpected stale interval: %s", staleAfter)
		}
		scanning <- struct{}{}
		select {
		case candidates := <-results:
			return candidates, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	push := pushFunc(func(_ context.Context, job trip.PositionRequest) error {
		calls <- job
		return nil
	})
	p := newTestPoller(t, Settings{
		CheckInterval: time.Hour, StaleAfter: time.Minute,
		RequestTimeout: time.Second, Workers: 1, QueueSize: 2,
	}, source, push)
	p.newTicker = func(time.Duration) ticker { return manualTicker{ticks: ticks} }

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p.Start(ctx)
	fresh, stale := request(), request()
	sendTick(t, ctx, ticks)
	select {
	case <-scanning:
	case <-ctx.Done():
		t.Fatal("scanner did not start")
	}
	p.PositionSaved(ctx, fresh.TripID)
	select {
	case results <- []trip.PositionRequest{fresh, stale}:
	case <-ctx.Done():
		t.Fatal("scanner did not receive result")
	}
	sendTick(t, ctx, ticks)
	if err := p.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	close(calls)
	var sent []trip.PositionRequest
	for job := range calls {
		sent = append(sent, job)
	}
	if len(sent) != 1 || sent[0] != stale {
		t.Fatalf("sent: %+v", sent)
	}
}

func sendTick(t *testing.T, ctx context.Context, ticks chan<- time.Time) {
	t.Helper()
	select {
	case ticks <- time.Now():
	case <-ctx.Done():
		t.Fatal("scanner did not receive tick")
	}
}

func TestShutdownDrainsQueue(t *testing.T) {
	calls := make(chan trip.PositionRequest, 3)
	push := pushFunc(func(_ context.Context, job trip.PositionRequest) error {
		calls <- job
		return nil
	})
	src := sourceFunc(func(context.Context, time.Duration) ([]trip.PositionRequest, error) {
		return nil, nil
	})
	p := newTestPoller(t, Settings{CheckInterval: time.Hour, RequestTimeout: time.Second, Workers: 1, QueueSize: 3}, src, push)
	jobs := make([]trip.PositionRequest, 0, 3)
	for range 3 {
		job := request()
		p.pool.enqueue(t.Context(), job)
		jobs = append(jobs, job)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p.Start(ctx)
	if err := p.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	for _, want := range jobs {
		select {
		case got := <-calls:
			if got != want {
				t.Fatalf("job: got=%+v want=%+v", got, want)
			}
		default:
			t.Fatal("task left in the queue")
		}
	}
}
