package watchpositions

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	tripv1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/codec"
)

const (
	subscriberBuffer = 16
	sendTimeout      = 2 * time.Second
)

type subscription struct {
	points chan trip.Position
	done   chan struct{}
	err    error
}

type Watchers struct {
	mu     sync.Mutex
	closed bool
	trips  map[uuid.UUID]map[*subscription]struct{}
}

func NewWatchers() *Watchers {
	return &Watchers{trips: make(map[uuid.UUID]map[*subscription]struct{})}
}

func (w *Watchers) subscribe(id uuid.UUID) (*subscription, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, status.Error(codes.Unavailable, "service is stopping")
	}
	sub := &subscription{points: make(chan trip.Position, subscriberBuffer), done: make(chan struct{})}
	if w.trips[id] == nil {
		w.trips[id] = make(map[*subscription]struct{})
	}
	w.trips[id][sub] = struct{}{}
	return sub, nil
}

func (w *Watchers) unsubscribe(id uuid.UUID, sub *subscription) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.remove(id, sub, nil)
}

func (w *Watchers) remove(id uuid.UUID, sub *subscription, err error) {
	if _, ok := w.trips[id][sub]; !ok {
		return
	}
	delete(w.trips[id], sub)
	if len(w.trips[id]) == 0 {
		delete(w.trips, id)
	}
	sub.err = err
	if err != nil {
		close(sub.done)
	}
	close(sub.points)
}

func (w *Watchers) Publish(point trip.Position) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for sub := range w.trips[point.TripID] {
		select {
		case sub.points <- point:
		default:
			w.remove(point.TripID, sub, status.Error(codes.ResourceExhausted, "coordinate subscriber too slow"))
		}
	}
}

func (w *Watchers) Finish(id uuid.UUID) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for sub := range w.trips[id] {
		w.remove(id, sub, nil)
	}
}

func (w *Watchers) Close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	for id, subs := range w.trips {
		for sub := range subs {
			w.remove(id, sub, status.Error(codes.Unavailable, "service is stopping"))
		}
	}
}

type usecase interface {
	Execute(context.Context, uuid.UUID) (trip.Trip, error)
}

type Handler struct {
	get      usecase
	watchers *Watchers
}

func New(scenario usecase, watchers *Watchers) Handler {
	return Handler{get: scenario, watchers: watchers}
}

func (s Handler) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	ctx := stream.Context()
	id, err := codec.ParseID(req.GetTripId(), "trip_id")
	if err != nil {
		return codec.RPCError(ctx, err)
	}
	sub, err := s.watchers.subscribe(id)
	if err != nil {
		return err
	}
	defer s.watchers.unsubscribe(id, sub)
	current, err := s.get.Execute(ctx, id)
	if err != nil {
		return codec.RPCError(ctx, err)
	}
	if current.Status == trip.Completed {
		return codec.RPCError(ctx, trip.ErrCompleted)
	}
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	return sendPositions(ctx, sub, stream.Send)
}

func sendPositions(ctx context.Context, sub *subscription, send func(*tripv1.Position) error) error {
	for {
		select {
		case <-sub.done:
			return sub.err
		default:
		}
		select {
		case <-sub.done:
			return sub.err
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case point, ok := <-sub.points:
			if !ok {
				return sub.err
			}
			if err := sendPoint(ctx, sub, codec.PositionOutput(point), send); err != nil {
				return err
			}
		}
	}
}

func sendPoint(ctx context.Context, sub *subscription, point *tripv1.Position, send func(*tripv1.Position) error) error {
	sent := make(chan error, 1)
	go func() { sent <- send(point) }()
	timer := time.NewTimer(sendTimeout)
	defer timer.Stop()
	select {
	case <-sub.done:
		return sub.err
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-timer.C:
		return status.Error(codes.ResourceExhausted, "coordinate subscriber too slow")
	case err := <-sent:
		return err
	}
}
