package create

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

type inbox interface {
	LockCommand(context.Context, uuid.UUID) error
	CommandProcessed(context.Context, uuid.UUID) (bool, error)
	RecordCommand(context.Context, uuid.UUID, uuid.UUID) error
}

type Command struct {
	create *Usecase
	inbox  inbox
}

func NewCommand(create *Usecase, inbox inbox) *Command {
	return &Command{create: create, inbox: inbox}
}

func (c *Command) Execute(ctx context.Context, id uuid.UUID, input trip.Trip) (bool, error) {
	if id == uuid.Nil {
		return false, &trip.ValidationError{Field: "command_id", Reason: "must be a nonzero UUID"}
	}
	var duplicate bool
	var value trip.Trip
	err := c.create.tx.Do(ctx, func(ctx context.Context) error {
		if err := c.inbox.LockCommand(ctx, id); err != nil {
			return err
		}
		exists, err := c.inbox.CommandProcessed(ctx, id)
		if err != nil {
			return err
		}
		if exists {
			duplicate = true
			return nil
		}
		value, err = prepare(input)
		if err != nil {
			return err
		}
		if err := c.create.save(ctx, value); err != nil {
			return err
		}
		return c.inbox.RecordCommand(ctx, id, value.ID)
	})
	if err != nil {
		return false, fmt.Errorf("execute create trip command: %w", err)
	}
	if !duplicate {
		c.create.created(ctx, value)
	}
	return duplicate, nil
}
