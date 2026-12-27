package create

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

type Usecase struct {
	logger *slog.Logger
	events eventRecorder
	repo   tripRepository
	tx     txManager
}

func New(repo tripRepository, tx txManager, logger *slog.Logger, events eventRecorder) *Usecase {
	return &Usecase{repo: repo, tx: tx, logger: logger, events: events}
}

func (u *Usecase) Execute(ctx context.Context, input trip.Trip) (trip.Trip, error) {
	value, err := prepare(input)
	if err != nil {
		return trip.Trip{}, err
	}
	if err := u.tx.Do(ctx, func(ctx context.Context) error { return u.save(ctx, value) }); err != nil {
		return trip.Trip{}, fmt.Errorf("create trip: %w", err)
	}
	u.created(ctx, value)
	return value, nil
}

func prepare(input trip.Trip) (trip.Trip, error) {
	if err := input.Validate(); err != nil {
		return trip.Trip{}, err
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return trip.Trip{}, fmt.Errorf("generate trip id: %w", err)
	}
	input.ID = id
	input.Status = trip.Active
	input.StartedAt = time.Now().UTC().Truncate(time.Microsecond)
	return input, nil
}

func (u *Usecase) save(ctx context.Context, value trip.Trip) error {
	if err := u.repo.Create(ctx, value); err != nil {
		return err
	}
	return u.repo.AddStatus(ctx, value.ID, nil, trip.Active, "trip created")
}

func (u *Usecase) created(ctx context.Context, value trip.Trip) {
	u.events.Created(ctx)
	u.logger.InfoContext(ctx, "trip created", "trip_id", value.ID.String())
}
