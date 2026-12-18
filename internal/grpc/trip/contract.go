//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=tripgrpc

package tripgrpc

import (
	"context"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

type createTrip interface {
	Execute(context.Context, trip.Trip) (trip.Trip, error)
}

type readTrip interface {
	Execute(context.Context, uuid.UUID) (trip.Trip, error)
}

type positions interface {
	Save(context.Context, trip.Position) (trip.Position, error)
	ListFiltered(context.Context, uuid.UUID, trip.PositionFilter) ([]trip.Position, error)
}
