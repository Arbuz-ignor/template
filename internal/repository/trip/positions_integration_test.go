//go:build integration

package triprepo_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	triprepo "github.com/Arbuz-ignor/template/internal/repository/trip"
	"github.com/Arbuz-ignor/template/internal/usecase/trip/positions"
)

type failingPositionInsert struct {
	*triprepo.Repository
	err error
}

func (r failingPositionInsert) InsertPosition(ctx context.Context, point trip.Position) (trip.Position, error) {
	saved, err := r.Repository.InsertPosition(ctx, point)
	if err != nil {
		return trip.Position{}, err
	}
	return saved, r.err
}

func TestPositionRollback(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	ride, err := s.create.Execute(ctx, s.input(t))
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("force rollback after position insert")
	u := positions.New(failingPositionInsert{Repository: s.repo, err: failure}, s.tx)
	if _, err := u.Save(ctx, trip.Position{TripID: ride.ID, RecordedAt: time.Now()}); !errors.Is(err, failure) {
		t.Fatalf("save: %v", err)
	}
	got, err := s.repo.Get(ctx, ride.ID)
	if err != nil || got.LastPositionAt != nil {
		t.Fatalf("trip after rollback: %+v, err=%v", got, err)
	}
	points, err := s.repo.ListPositions(ctx, ride.ID)
	if err != nil || len(points) != 0 {
		t.Fatalf("positions after rollback: %v, err=%v", points, err)
	}
}

func TestPositionOrderAndLastRecordedAt(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	ride, err := s.create.Execute(ctx, s.input(t))
	if err != nil {
		t.Fatal(err)
	}
	u := positions.New(s.repo, s.tx)
	newer := time.Now().UTC().Truncate(time.Microsecond)
	point := trip.Position{TripID: ride.ID, RecordedAt: newer}
	first, err := u.Save(ctx, point)
	if err != nil {
		t.Fatal(err)
	}
	point.RecordedAt = newer.Add(-time.Second)
	second, err := u.Save(ctx, point)
	if err != nil {
		t.Fatal(err)
	}
	third, err := u.Save(ctx, point)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.repo.Get(ctx, ride.ID)
	if err != nil || got.LastPositionAt == nil || !got.LastPositionAt.Equal(newer) {
		t.Fatalf("last position: %v, err=%v", got.LastPositionAt, err)
	}
	points, err := u.List(ctx, ride.ID)
	if err != nil || len(points) != 3 || points[0].ID != second.ID || points[1].ID != third.ID || points[2].ID != first.ID {
		t.Fatalf("route: %v, err=%v", points, err)
	}
	if _, err := s.finish.Execute(ctx, ride.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := u.Save(ctx, point); !errors.Is(err, trip.ErrCompleted) {
		t.Fatalf("save for completed trip: %v", err)
	}
}
