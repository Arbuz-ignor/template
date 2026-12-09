-- +goose Up
CREATE INDEX trips_active_position_at_idx
    ON trips ((COALESCE(last_position_at, started_at)), id)
    WHERE status = 'active';

-- +goose Down
DROP INDEX trips_active_position_at_idx;
