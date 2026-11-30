package triprepo

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	domain "github.com/Arbuz-ignor/template/internal/domain/trip"
)

const positionAge = "COALESCE(last_position_at, started_at)"

func (r *Repository) StaleTrips(ctx context.Context, staleAfter time.Duration) ([]domain.PositionRequest, error) {
	query, args, err := sql.Select("id", "driver_id").From("trips").
		Where("status = 'active'").
		Where(positionAge+" < now() - (?::bigint * interval '1 microsecond')", staleAfter.Microseconds()).
		OrderBy(positionAge, "id").ToSql()
	if err != nil {
		return nil, fmt.Errorf("build stale trips select: %w", err)
	}

	queryCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	rows, err := r.pool.Query(queryCtx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select stale trips: %w", err)
	}
	trips, err := pgx.CollectRows(rows, pgx.RowToStructByPos[domain.PositionRequest])
	if err != nil {
		return nil, fmt.Errorf("read stale trips: %w", err)
	}
	return trips, nil
}
