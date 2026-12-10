package positions

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	"github.com/Arbuz-ignor/template/internal/usecase/trip/sequence"
)

type repository interface {
	Get(context.Context, uuid.UUID) (trip.Trip, error)
	UpdateLastPosition(context.Context, uuid.UUID, time.Time) error
	InsertPosition(context.Context, trip.Position) (trip.Position, error)
	ListFilteredPositions(context.Context, uuid.UUID, trip.PositionFilter) ([]trip.Position, error)
}

type transactionManager interface {
	Do(context.Context, func(context.Context) error) error
}

type Usecase struct {
	sequence *sequence.Sequence
	repo     repository
	tx       transactionManager
	onSaved  func(context.Context, trip.Position)
}

func New(repo repository, tx transactionManager) *Usecase {
	return &Usecase{repo: repo, tx: tx}
}

func (u *Usecase) SerializeWith(order *sequence.Sequence) { u.sequence = order }

func (u *Usecase) OnSaved(observer func(context.Context, trip.Position)) {
	u.onSaved = observer
}

func (u *Usecase) Save(ctx context.Context, point trip.Position) (trip.Position, error) {
	if err := point.Validate(time.Now()); err != nil {
		return trip.Position{}, err
	}

	release, err := u.sequence.Acquire(ctx, point.TripID)
	if err != nil {
		return trip.Position{}, err
	}
	defer release()
	var saved trip.Position
	err = u.tx.Do(ctx, func(ctx context.Context) error {
		if err := u.repo.UpdateLastPosition(ctx, point.TripID, point.RecordedAt); err != nil {
			return err
		}
		result, err := u.repo.InsertPosition(ctx, point)
		saved = result
		return err
	})
	if err != nil {
		return trip.Position{}, err
	}
	if u.onSaved != nil {
		u.onSaved(ctx, saved)
	}
	return saved, nil
}

func (u *Usecase) List(ctx context.Context, id uuid.UUID) ([]trip.Position, error) {
	return u.ListFiltered(ctx, id, trip.PositionFilter{})
}

func (u *Usecase) ListFiltered(ctx context.Context, id uuid.UUID, filter trip.PositionFilter) ([]trip.Position, error) {
	if err := trip.ValidateTripID(id); err != nil {
		return nil, err
	}
	if err := filter.Validate(); err != nil {
		return nil, err
	}
	if _, err := u.repo.Get(ctx, id); err != nil {
		return nil, err
	}
	return u.repo.ListFilteredPositions(ctx, id, filter)
}
