package triprepo

import (
	"context"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	domain "github.com/Arbuz-ignor/template/internal/domain/trip"
	"github.com/Arbuz-ignor/template/internal/infra/postgres"
)

func (r *Repository) UpdateLastPosition(ctx context.Context, tripID uuid.UUID, recordedAt time.Time) error {
	query, args, err := sql.Update("trips").
		Set("last_position_at", sq.Expr("GREATEST(last_position_at, ?)", recordedAt)).
		Set("updated_at", sq.Expr("now()")).
		Where(sq.Eq{"id": tripID, "status": domain.Active}).ToSql()
	if err != nil {
		return fmt.Errorf("build last position update: %w", err)
	}

	queryCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	tag, err := postgres.FromContext(ctx, r.pool).Exec(queryCtx, query, args...)
	if err != nil {
		return fmt.Errorf("update last position: %w", err)
	}
	if tag.RowsAffected() == 0 {
		if _, err := r.Get(ctx, tripID); err != nil {
			return err
		}
		return domain.ErrCompleted
	}
	return nil
}

func (r *Repository) InsertPosition(ctx context.Context, point domain.Position) (domain.Position, error) {
	query, args, err := sql.Insert("trip_positions").
		Columns("trip_id", "latitude", "longitude", "recorded_at").
		Values(point.TripID, point.Coordinates.Latitude, point.Coordinates.Longitude, point.RecordedAt).
		Suffix("RETURNING id, recorded_at").ToSql()
	if err != nil {
		return domain.Position{}, fmt.Errorf("build position insert: %w", err)
	}

	queryCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if err := postgres.FromContext(ctx, r.pool).QueryRow(queryCtx, query, args...).Scan(&point.ID, &point.RecordedAt); err != nil {
		return domain.Position{}, fmt.Errorf("insert position: %w", err)
	}
	return point, nil
}

func (r *Repository) ListPositions(ctx context.Context, tripID uuid.UUID) ([]domain.Position, error) {
	return r.ListFilteredPositions(ctx, tripID, domain.PositionFilter{})
}

func (r *Repository) ListFilteredPositions(ctx context.Context, tripID uuid.UUID, filter domain.PositionFilter) ([]domain.Position, error) {
	stmt := sql.Select("id", "latitude", "longitude", "recorded_at").
		From("trip_positions").Where(sq.Eq{"trip_id": tripID}).OrderBy("recorded_at", "id")
	if !filter.From.IsZero() {
		from := filter.From.Truncate(time.Microsecond)
		if from.Before(filter.From) {
			from = from.Add(time.Microsecond)
		}
		stmt = stmt.Where(sq.GtOrEq{"recorded_at": from})
	}
	if !filter.To.IsZero() {
		stmt = stmt.Where(sq.LtOrEq{"recorded_at": filter.To.Truncate(time.Microsecond)})
	}
	if filter.Limit > 0 {
		stmt = stmt.Limit(uint64(filter.Limit))
	}
	query, args, err := stmt.ToSql()
	if err != nil {
		return nil, fmt.Errorf("build positions select: %w", err)
	}

	queryCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	rows, err := postgres.FromContext(ctx, r.pool).Query(queryCtx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select positions: %w", err)
	}
	points, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Position, error) {
		point := domain.Position{TripID: tripID}
		err := row.Scan(&point.ID, &point.Coordinates.Latitude, &point.Coordinates.Longitude, &point.RecordedAt)
		return point, err
	})
	if err != nil {
		return nil, fmt.Errorf("read positions: %w", err)
	}
	return points, nil
}
