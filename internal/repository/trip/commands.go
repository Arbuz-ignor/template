package triprepo

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/infra/postgres"
)

func (r *Repository) LockCommand(ctx context.Context, id uuid.UUID) error {
	queryCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	db := postgres.FromContext(ctx, r.pool)
	if _, err := db.Exec(queryCtx, "SELECT pg_advisory_xact_lock(hashtextextended('trip-command:' || $1::text, 0))", id.String()); err != nil {
		return fmt.Errorf("lock trip command: %w", err)
	}
	return nil
}

func (r *Repository) CommandProcessed(ctx context.Context, id uuid.UUID) (bool, error) {
	queryCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var exists bool
	if err := postgres.FromContext(ctx, r.pool).QueryRow(queryCtx, "SELECT EXISTS(SELECT 1 FROM processed_commands WHERE command_id = $1)", id).Scan(&exists); err != nil {
		return false, fmt.Errorf("check processed command: %w", err)
	}
	return exists, nil
}

func (r *Repository) RecordCommand(ctx context.Context, commandID, tripID uuid.UUID) error {
	queryCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	if _, err := postgres.FromContext(ctx, r.pool).Exec(queryCtx, "INSERT INTO processed_commands (command_id, trip_id) VALUES ($1, $2)", commandID, tripID); err != nil {
		return fmt.Errorf("record processed command: %w", err)
	}
	return nil
}
