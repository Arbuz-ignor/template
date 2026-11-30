package positions

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

type source interface {
	StaleTrips(context.Context, time.Duration) ([]trip.PositionRequest, error)
}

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
	scanDone   chan struct{}
	poolDone   chan struct{}
	stopScan   context.CancelFunc
	stopPool   context.CancelFunc
	scanMu     sync.Mutex
	duringScan map[uuid.UUID]struct{}
}

func New(settings Settings, source source, push gateway, logger *slog.Logger) *Poller {
	return &Poller{
		source:   source,
		pool:     newPool(settings.QueueSize, settings.Workers, settings.RequestTimeout, push, logger),
		logger:   logger,
		settings: settings,
		newTicker: func(interval time.Duration) ticker {
			return clockTicker{time.NewTicker(interval)}
		},
	}
}

func (p *Poller) Start(ctx context.Context) {
	scanCtx, stopScan := context.WithCancel(ctx)
	poolCtx, stopPool := context.WithCancel(ctx)
	p.stopScan, p.stopPool = stopScan, stopPool
	p.scanDone, p.poolDone = make(chan struct{}), make(chan struct{})
	go func() {
		defer close(p.poolDone)
		p.pool.run(poolCtx)
	}()
	go func() {
		defer close(p.scanDone)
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

func (p *Poller) PositionSaved(id uuid.UUID) {
	p.scanMu.Lock()
	defer p.scanMu.Unlock()
	if p.duringScan != nil {
		p.duringScan[id] = struct{}{}
	}
	p.pool.cancel(id)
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
		result := p.pool.enqueue(candidate)
		p.scanMu.Unlock()
		if result == dropped {
			p.logger.WarnContext(ctx, "position queue full", "trip_id", candidate.TripID)
		}
	}
}
