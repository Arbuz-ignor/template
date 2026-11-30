package positions

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

type gateway interface {
	RequestPosition(context.Context, trip.PositionRequest) error
}

type queueResult string

const (
	queued    queueResult = "queued"
	duplicate queueResult = "duplicate"
	dropped   queueResult = "dropped"
)

type task struct {
	request   trip.PositionRequest
	running   bool
	cancelled bool
}

type pool struct {
	queue   chan *task
	push    gateway
	logger  *slog.Logger
	pending map[uuid.UUID]*task
	timeout time.Duration
	workers int
	mu      sync.Mutex
	closed  bool
}

func newPool(size, workers int, timeout time.Duration, push gateway, logger *slog.Logger) *pool {
	return &pool{
		queue:   make(chan *task, size),
		push:    push,
		logger:  logger,
		pending: make(map[uuid.UUID]*task),
		timeout: timeout,
		workers: workers,
	}
}

func (p *pool) enqueue(request trip.PositionRequest) queueResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return dropped
	}
	if _, exists := p.pending[request.TripID]; exists {
		return duplicate
	}
	job := &task{request: request}
	select {
	case p.queue <- job:
		p.pending[request.TripID] = job
		return queued
	default:
		return dropped
	}
}

func (p *pool) cancel(id uuid.UUID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if job := p.pending[id]; job != nil && !job.running {
		job.cancelled = true
	}
}

func (p *pool) take(job *task) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if job.cancelled {
		delete(p.pending, job.request.TripID)
		return false
	}
	job.running = true
	return true
}

func (p *pool) done(id uuid.UUID) {
	p.mu.Lock()
	delete(p.pending, id)
	p.mu.Unlock()
}

func (p *pool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		close(p.queue)
		p.closed = true
	}
}

func (p *pool) run(ctx context.Context) {
	var group sync.WaitGroup
	for range p.workers {
		group.Go(func() { p.work(ctx) })
	}
	group.Wait()
}

func (p *pool) work(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case job, ok := <-p.queue:
			if !ok {
				return
			}
			p.handle(ctx, job)
		}
	}
}

func (p *pool) handle(ctx context.Context, job *task) {
	if !p.take(job) {
		return
	}
	defer p.done(job.request.TripID)
	requestCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	if err := p.push.RequestPosition(requestCtx, job.request); err != nil {
		p.logger.WarnContext(requestCtx, "position push failed", "trip_id", job.request.TripID, "error", err)
	}
}
