package tripgrpc

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	tripv1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
)

func parseID(raw, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, &trip.ValidationError{Field: field, Reason: "must be a nonzero UUID"}
	}
	return id, nil
}

func tripInput(req *tripv1.CreateTripRequest) (trip.Trip, error) {
	user, err := parseID(req.GetUserId(), "user_id")
	if err != nil {
		return trip.Trip{}, err
	}
	driver, err := parseID(req.GetDriverId(), "driver_id")
	if err != nil {
		return trip.Trip{}, err
	}
	start, err := readCoordinates(req.GetStartPoint(), "start_point")
	if err != nil {
		return trip.Trip{}, err
	}
	end, err := readCoordinates(req.GetEndPoint(), "end_point")
	if err != nil {
		return trip.Trip{}, err
	}
	return trip.Trip{UserID: user, DriverID: driver, StartPoint: start, EndPoint: end, Price: req.GetPrice()}, nil
}

func positionInput(req *tripv1.AddPositionRequest) (trip.Position, error) {
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return trip.Position{}, err
	}
	point, err := readCoordinates(req.GetCoordinates(), "coordinates")
	if err != nil {
		return trip.Position{}, err
	}
	recorded, err := readTime(req.GetRecordedAt(), "recorded_at")
	if err != nil {
		return trip.Position{}, err
	}
	return trip.Position{TripID: id, Coordinates: point, RecordedAt: recorded}, nil
}

func readCoordinates(value *tripv1.Coordinates, field string) (trip.Coordinates, error) {
	if value == nil {
		return trip.Coordinates{}, &trip.ValidationError{Field: field, Reason: "is required"}
	}
	return trip.Coordinates{Latitude: value.GetLatitude(), Longitude: value.GetLongitude()}, nil
}

func readTime(value *timestamppb.Timestamp, field string) (time.Time, error) {
	if value == nil {
		return time.Time{}, nil
	}
	if err := value.CheckValid(); err != nil {
		return time.Time{}, &trip.ValidationError{Field: field, Reason: "invalid timestamp"}
	}
	return value.AsTime(), nil
}

func writeTime(value *time.Time) *timestamppb.Timestamp {
	if value == nil || value.IsZero() {
		return nil
	}
	return timestamppb.New(*value)
}

func writeCoordinates(point trip.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: point.Latitude, Longitude: point.Longitude}
}

func tripOutput(value trip.Trip) *tripv1.Trip {
	status := tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch value.Status {
	case trip.Active:
		status = tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.Completed:
		status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &tripv1.Trip{
		Id: value.ID.String(), UserId: value.UserID.String(), DriverId: value.DriverID.String(),
		StartPoint: writeCoordinates(value.StartPoint), EndPoint: writeCoordinates(value.EndPoint),
		Price: value.Price, Status: status, StartedAt: writeTime(&value.StartedAt),
		FinishedAt: writeTime(value.FinishedAt), LastPositionAt: writeTime(value.LastPositionAt),
	}
}

func positionOutput(value trip.Position) *tripv1.Position {
	return &tripv1.Position{Id: value.ID, TripId: value.TripID.String(), Coordinates: writeCoordinates(value.Coordinates), RecordedAt: writeTime(&value.RecordedAt)}
}
