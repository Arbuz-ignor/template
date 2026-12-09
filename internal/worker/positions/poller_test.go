package positions

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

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
	scanning := make(chan struct{})
	results := make(chan []trip.PositionRequest)
	sent := make(chan struct{})
	fresh, stale := request(), request()
	ctrl := gomock.NewController(t)
	source := NewMocksource(ctrl)
	source.EXPECT().StaleTrips(gomock.Any(), time.Minute).
		DoAndReturn(func(ctx context.Context, _ time.Duration) ([]trip.PositionRequest, error) {
			close(scanning)
			select {
			case candidates := <-results:
				return candidates, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
	push := NewMockgateway(ctrl)
	push.EXPECT().RequestPosition(gomock.Any(), stale).
		Do(func(context.Context, trip.PositionRequest) { close(sent) }).Return(nil)
	p := newTestPoller(t, Settings{
		CheckInterval: time.Hour, StaleAfter: time.Minute,
		RequestTimeout: time.Second, Workers: 1, QueueSize: 2,
	}, source, push)
	p.newTicker = func(time.Duration) ticker { return manualTicker{ticks: ticks} }

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p.Start(ctx)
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
	select {
	case <-sent:
	case <-ctx.Done():
		t.Fatal("stale trip was not sent")
	}
	if err := p.Stop(ctx); err != nil {
		t.Fatal(err)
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
	ctrl := gomock.NewController(t)
	src, push := NewMocksource(ctrl), NewMockgateway(ctrl)
	first, second, third := request(), request(), request()
	gomock.InOrder(
		push.EXPECT().RequestPosition(gomock.Any(), first).Return(nil),
		push.EXPECT().RequestPosition(gomock.Any(), second).Return(nil),
		push.EXPECT().RequestPosition(gomock.Any(), third).Return(nil),
	)
	p := newTestPoller(t, Settings{CheckInterval: time.Hour, RequestTimeout: time.Second, Workers: 1, QueueSize: 3}, src, push)
	for _, job := range []trip.PositionRequest{first, second, third} {
		if got := p.pool.enqueue(t.Context(), job); got != queued {
			t.Fatalf("enqueue: %s", got)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p.Start(ctx)
	if err := p.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestParentCancellationStopsScannerAndPoolDuringPush(t *testing.T) {
	ctrl := gomock.NewController(t)
	src, push := NewMocksource(ctrl), NewMockgateway(ctrl)
	job := request()
	src.EXPECT().StaleTrips(gomock.Any(), time.Minute).Return([]trip.PositionRequest{job}, nil)
	sending := make(chan struct{})
	push.EXPECT().RequestPosition(gomock.Any(), job).
		DoAndReturn(func(ctx context.Context, _ trip.PositionRequest) error {
			close(sending)
			<-ctx.Done()
			return ctx.Err()
		})
	p := newTestPoller(t, Settings{
		CheckInterval: time.Hour, StaleAfter: time.Minute,
		RequestTimeout: time.Minute, Workers: 1, QueueSize: 1,
	}, src, push)
	ticks := make(chan time.Time)
	p.newTicker = func(time.Duration) ticker { return manualTicker{ticks: ticks} }
	var logs bytes.Buffer
	p.logger = slog.New(slog.NewTextHandler(&logs, nil))

	deadline, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	parent, cancel := context.WithCancel(deadline)
	defer cancel()
	p.Start(parent)
	sendTick(t, deadline, ticks)
	select {
	case <-sending:
	case <-deadline.Done():
		t.Fatal("push did not start")
	}

	cancel()
	if err := wait(deadline, p.scanDone); err != nil {
		t.Fatalf("scanner did not stop: %v", err)
	}
	if err := wait(deadline, p.poolDone); err != nil {
		t.Fatalf("pool did not stop: %v", err)
	}
	for _, event := range []string{
		"position scanner started", "position scanner stopped",
		"position worker pool started", "position worker pool stopped",
	} {
		if !strings.Contains(logs.String(), `level=INFO msg="`+event+`"`) {
			t.Errorf("missing Info log %q", event)
		}
	}
}
