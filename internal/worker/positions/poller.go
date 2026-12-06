package positions

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type ticker interface {
	Ticks() <-chan time.Time
	Stop()
}

type clockTicker struct {
	*time.Ticker
}

func (t clockTicker) Ticks() <-chan time.Time {
	return t.C
}

type Settings struct {
	CheckInterval  time.Duration
	StaleAfter     time.Duration
	RequestTimeout time.Duration
	Workers        int
	QueueSize      int
}

type Poller struct {
	source     source
	pool       *pool
	logger     *slog.Logger
	newTicker  func(time.Duration) ticker
	settings   Settings
	signals    signals
	scanDone   chan struct{}
	poolDone   chan struct{}
	stopScan   context.CancelFunc
	stopPool   context.CancelFunc
	scanMu     sync.Mutex
	duringScan map[uuid.UUID]struct{}
}

func New(settings Settings, source source, push gateway, logger *slog.Logger, tracer trace.Tracer, meter metric.Meter) (*Poller, error) {
	signals, err := newSignals(tracer, meter)
	if err != nil {
		return nil, err
	}
	pool := newPool(settings.QueueSize, settings.Workers, settings.RequestTimeout, push, logger, signals)
	if err := registerPoolMetrics(meter, pool); err != nil {
		return nil, err
	}
	return &Poller{
		source:   source,
		pool:     pool,
		logger:   logger,
		settings: settings,
		signals:  signals,
		newTicker: func(interval time.Duration) ticker {
			return clockTicker{time.NewTicker(interval)}
		},
	}, nil
}

func (p *Poller) Start(ctx context.Context) {
	scanCtx, stopScan := context.WithCancel(ctx)
	poolCtx, stopPool := context.WithCancel(ctx)
	p.stopScan, p.stopPool = stopScan, stopPool
	p.scanDone, p.poolDone = make(chan struct{}), make(chan struct{})
	go func() {
		defer close(p.poolDone)
		p.logger.InfoContext(poolCtx, "position worker pool started", "workers", p.settings.Workers)
		defer p.logger.InfoContext(poolCtx, "position worker pool stopped")
		p.pool.run(poolCtx)
	}()
	go func() {
		defer close(p.scanDone)
		p.logger.InfoContext(scanCtx, "position scanner started", "interval", p.settings.CheckInterval)
		defer p.logger.InfoContext(scanCtx, "position scanner stopped")
		p.runScanner(scanCtx)
	}()
}

func (p *Poller) Stop(ctx context.Context) error {
	p.stopScan()
	defer p.stopPool()
	err := wait(ctx, p.scanDone)
	p.pool.close()
	if err != nil {
		return err
	}
	return wait(ctx, p.poolDone)
}

func wait(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Poller) PositionSaved(ctx context.Context, id uuid.UUID) {
	p.scanMu.Lock()
	if p.duringScan != nil {
		p.duringScan[id] = struct{}{}
	}
	p.pool.cancel(id)
	p.scanMu.Unlock()
	p.signals.saved.Add(ctx, 1)
}

func (p *Poller) runScanner(ctx context.Context) {
	clock := p.newTicker(p.settings.CheckInterval)
	defer clock.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-clock.Ticks():
			if ctx.Err() != nil {
				return
			}
			p.scan(ctx)
		}
	}
}

func (p *Poller) scan(ctx context.Context) {
	ctx, span := p.signals.tracer.Start(ctx, "positions.scan")
	defer span.End()

	p.scanMu.Lock()
	p.duringScan = make(map[uuid.UUID]struct{})
	p.scanMu.Unlock()
	defer func() {
		p.scanMu.Lock()
		p.duringScan = nil
		p.scanMu.Unlock()
	}()

	candidates, err := p.source.StaleTrips(ctx, p.settings.StaleAfter)
	if err != nil {
		if ctx.Err() == nil {
			p.logger.WarnContext(ctx, "stale trip selection failed", "error", err)
		}
		return
	}

	for _, candidate := range candidates {
		if ctx.Err() != nil {
			return
		}
		p.scanMu.Lock()
		_, fresh := p.duringScan[candidate.TripID]
		if fresh {
			p.scanMu.Unlock()
			continue
		}
		result := p.pool.enqueue(ctx, candidate)
		p.scanMu.Unlock()
		p.signals.checked.Add(ctx, 1, metric.WithAttributes(attribute.String("result", string(result))))
		if result == dropped {
			p.logger.WarnContext(ctx, "position queue full", "trip_id", candidate.TripID)
		}
	}
}
