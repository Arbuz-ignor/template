package trip

import (
	"time"

	"github.com/google/uuid"
)

type Position struct {
	RecordedAt  time.Time
	TripID      uuid.UUID
	Coordinates Coordinates
	ID          int64
}

func (p Position) Validate(now time.Time) error {
	if p.TripID == uuid.Nil {
		return &ValidationError{Field: "trip_id", Reason: "must be a nonzero UUID"}
	}
	if !(p.Coordinates.Latitude >= -90 && p.Coordinates.Latitude <= 90) {
		return &ValidationError{Field: "coordinates.latitude", Reason: "must be between -90 and 90"}
	}
	if !(p.Coordinates.Longitude >= -180 && p.Coordinates.Longitude <= 180) {
		return &ValidationError{Field: "coordinates.longitude", Reason: "must be between -180 and 180"}
	}
	if p.RecordedAt.IsZero() || p.RecordedAt.After(now.Add(time.Minute)) {
		return &ValidationError{Field: "recorded_at", Reason: "required and cannot be more than one minute in the future"}
	}
	return nil
}

type PositionRequest struct {
	TripID   uuid.UUID
	DriverID uuid.UUID
}
