//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=positions

package positions

import (
	"context"
	"time"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

type gateway interface {
	RequestPosition(context.Context, trip.PositionRequest) error
}

type source interface {
	StaleTrips(context.Context, time.Duration) ([]trip.PositionRequest, error)
}
