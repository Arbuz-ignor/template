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

func TestStaleTripsUseLatestPositionOrStartTime(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	now := time.Now()
	fresh := s.input(t)
	fresh.StartedAt = now.Add(-5 * time.Minute)
	noPosition := s.input(t)
	noPosition.StartedAt = now.Add(-4 * time.Minute)
	stalePosition := s.input(t)
	stalePosition.StartedAt = now.Add(-6 * time.Minute)
	completed := s.input(t)
	completed.StartedAt = now.Add(-10 * time.Minute)
	for _, ride := range []trip.Trip{fresh, noPosition, stalePosition, completed} {
		if err := s.repo.Create(ctx, ride); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.repo.UpdateLastPosition(ctx, fresh.ID, now); err != nil {
		t.Fatal(err)
	}
	if err := s.repo.UpdateLastPosition(ctx, stalePosition.ID, now.Add(-2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.finish.Execute(ctx, completed.ID); err != nil {
		t.Fatal(err)
	}

	got, err := s.repo.StaleTrips(ctx, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var stale []trip.PositionRequest
	for _, candidate := range got {
		switch candidate.TripID {
		case fresh.ID, completed.ID:
			t.Fatalf("unexpected trip in stale selection: %+v", candidate)
		case noPosition.ID, stalePosition.ID:
			stale = append(stale, candidate)
		}
	}
	if len(stale) != 2 || stale[0].TripID != noPosition.ID || stale[1].TripID != stalePosition.ID || stale[0].DriverID != noPosition.DriverID {
		t.Fatalf("unexpected stale trips: %+v", stale)
	}
}

func TestPositionRangeUsesInclusiveBoundsAndLimit(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	ride, err := s.create.Execute(ctx, s.input(t))
	if err != nil {
		t.Fatal(err)
	}
	u := positions.New(s.repo, s.tx)
	first := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Hour)
	for step := range 3 {
		_, err := u.Save(ctx, trip.Position{TripID: ride.ID, RecordedAt: first.Add(time.Duration(step) * time.Microsecond)})
		if err != nil {
			t.Fatal(err)
		}
	}
	from := first.Add(time.Nanosecond)
	to := first.Add(2 * time.Microsecond)
	selected, err := u.ListFiltered(ctx, ride.ID, trip.PositionFilter{From: &from, To: &to, Limit: 1})
	if err != nil || len(selected) != 1 || !selected[0].RecordedAt.Equal(first.Add(time.Microsecond)) {
		t.Fatalf("unexpected filtered route: %v, %v", selected, err)
	}
	selected, err = u.ListFiltered(ctx, ride.ID, trip.PositionFilter{To: &first})
	if err != nil || len(selected) != 1 || !selected[0].RecordedAt.Equal(first) {
		t.Fatalf("route at inclusive upper edge: %v, %v", selected, err)
	}
	zero := time.Time{}
	selected, err = u.ListFiltered(ctx, ride.ID, trip.PositionFilter{To: &zero})
	if err != nil || len(selected) != 0 {
		t.Fatalf("route at zero upper bound: %v, %v", selected, err)
	}
}
