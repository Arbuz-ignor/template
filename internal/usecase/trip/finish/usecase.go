package finish

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	"github.com/Arbuz-ignor/template/internal/usecase/trip/sequence"
)

type Usecase struct {
	sequence    *sequence.Sequence
	onCompleted func(context.Context, trip.Trip)
	logger      *slog.Logger
	events      eventRecorder
	repo        tripRepository
	tx          txManager
}

func New(repo tripRepository, tx txManager, logger *slog.Logger, events eventRecorder) *Usecase {
	return &Usecase{repo: repo, tx: tx, logger: logger, events: events}
}

func (u *Usecase) SerializeWith(order *sequence.Sequence) { u.sequence = order }

func (u *Usecase) OnCompleted(observer func(context.Context, trip.Trip)) {
	u.onCompleted = observer
}

func (u *Usecase) Execute(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
	if err := trip.ValidateTripID(id); err != nil {
		return trip.Trip{}, err
	}
	release, err := u.sequence.Acquire(ctx, id)
	if err != nil {
		return trip.Trip{}, err
	}
	defer release()
	var result trip.Trip
	err = u.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		result, err = u.repo.GetForUpdate(ctx, id)
		if err != nil {
			return err
		}
		if err = result.Finish(time.Now().UTC().Truncate(time.Microsecond)); err != nil {
			return err
		}
		if err = u.repo.SaveCompleted(ctx, result); err != nil {
			return err
		}
		from := trip.Active
		return u.repo.AddStatus(ctx, id, &from, trip.Completed, "trip finished")
	})
	if err != nil {
		return trip.Trip{}, fmt.Errorf("finish trip: %w", err)
	}
	u.events.Completed(ctx)
	u.logger.InfoContext(ctx, "trip completed", "trip_id", result.ID.String())
	if u.onCompleted != nil {
		u.onCompleted(ctx, result)
	}
	return result, nil
}
