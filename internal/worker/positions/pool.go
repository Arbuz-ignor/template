package positions

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

type queueResult string

const (
	queued    queueResult = "queued"
	duplicate queueResult = "duplicate"
	dropped   queueResult = "dropped"
)

type task struct {
	request  trip.PositionRequest
	scanSpan trace.SpanContext
	running  bool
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
	active  atomic.Int64
	signals signals
}

func newPool(size, workers int, timeout time.Duration, push gateway, logger *slog.Logger, signals signals) *pool {
	return &pool{
		queue:   make(chan *task, size),
		push:    push,
		logger:  logger,
		pending: make(map[uuid.UUID]*task),
		timeout: timeout,
		workers: workers,
		signals: signals,
	}
}

func (p *pool) enqueue(ctx context.Context, request trip.PositionRequest) queueResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return dropped
	}
	if _, exists := p.pending[request.TripID]; exists {
		return duplicate
	}
	job := &task{request: request, scanSpan: trace.SpanContextFromContext(ctx)}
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
		delete(p.pending, id)
	}
}

func (p *pool) take(job *task) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending[job.request.TripID] != job {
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
		p.signals.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "cancelled")))
		return
	}
	defer p.done(job.request.TripID)
	p.active.Add(1)
	defer p.active.Add(-1)

	ctx, workerSpan := p.signals.tracer.Start(ctx, "positions.worker", trace.WithLinks(trace.Link{SpanContext: job.scanSpan}))
	defer workerSpan.End()
	requestCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	requestCtx, pushSpan := p.signals.tracer.Start(requestCtx, "push.request_position", trace.WithSpanKind(trace.SpanKindClient))
	defer pushSpan.End()

	start := time.Now()
	var pushErr error
	defer func() {
		if problem := recover(); problem != nil {
			pushErr = fmt.Errorf("position push panicked: %v", problem)
			p.logger.ErrorContext(requestCtx, "position push panicked", "trip_id", job.request.TripID, "error", pushErr, "stack", string(debug.Stack()))
		}
		result := "success"
		if pushErr != nil {
			result = "error"
			pushSpan.RecordError(pushErr)
			pushSpan.SetStatus(codes.Error, "push failed")
			workerSpan.SetStatus(codes.Error, "push failed")
		}
		p.signals.pushCompleted(requestCtx, result, time.Since(start))
	}()

	if pushErr = p.push.RequestPosition(requestCtx, job.request); pushErr != nil {
		p.logger.WarnContext(requestCtx, "position push failed", "trip_id", job.request.TripID, "error", pushErr)
	}
}
