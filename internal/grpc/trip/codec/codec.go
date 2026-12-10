package codec

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	tripv1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
)

const required = "is required"

func ParseID(raw, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, &trip.ValidationError{Field: field, Reason: "must be a nonzero UUID"}
	}
	return id, nil
}

func TripInput(req *tripv1.CreateTripRequest) (trip.Trip, error) {
	user, err := ParseID(req.GetUserId(), "user_id")
	if err != nil {
		return trip.Trip{}, err
	}
	driver, err := ParseID(req.GetDriverId(), "driver_id")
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
	if req.Price == nil {
		return trip.Trip{}, &trip.ValidationError{Field: "price", Reason: required}
	}
	return trip.Trip{UserID: user, DriverID: driver, StartPoint: start, EndPoint: end, Price: req.GetPrice()}, nil
}

func PositionInput(req *tripv1.AddPositionRequest) (trip.Position, error) {
	id, err := ParseID(req.GetTripId(), "trip_id")
	if err != nil {
		return trip.Position{}, err
	}
	point, err := readCoordinates(req.GetCoordinates(), "coordinates")
	if err != nil {
		return trip.Position{}, err
	}
	recorded, err := ReadTime(req.GetRecordedAt(), "recorded_at")
	if err != nil {
		return trip.Position{}, err
	}
	return trip.Position{TripID: id, Coordinates: point, RecordedAt: recorded}, nil
}

func readCoordinates(value *tripv1.Coordinates, field string) (trip.Coordinates, error) {
	if value == nil {
		return trip.Coordinates{}, &trip.ValidationError{Field: field, Reason: required}
	}
	if value.Latitude == nil {
		return trip.Coordinates{}, &trip.ValidationError{Field: field + ".latitude", Reason: required}
	}
	if value.Longitude == nil {
		return trip.Coordinates{}, &trip.ValidationError{Field: field + ".longitude", Reason: required}
	}
	return trip.Coordinates{Latitude: value.GetLatitude(), Longitude: value.GetLongitude()}, nil
}

func ReadTime(value *timestamppb.Timestamp, field string) (time.Time, error) {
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
	return &tripv1.Coordinates{Latitude: proto.Float64(point.Latitude), Longitude: proto.Float64(point.Longitude)}
}

func TripOutput(value trip.Trip) *tripv1.Trip {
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

func PositionOutput(value trip.Position) *tripv1.Position {
	return &tripv1.Position{Id: value.ID, TripId: value.TripID.String(), Coordinates: writeCoordinates(value.Coordinates), RecordedAt: writeTime(&value.RecordedAt)}
}

type rpcFailure struct {
	public *status.Status
	cause  error
}

func (e rpcFailure) Error() string { return e.public.Err().Error() }

func (e rpcFailure) Unwrap() error { return e.cause }

func (e rpcFailure) GRPCStatus() *status.Status { return e.public }

func RPCError(ctx context.Context, err error) error {
	if cause := ctx.Err(); cause != nil && errors.Is(err, cause) {
		return rpcFailure{public: status.FromContextError(cause), cause: err}
	}
	var validation *trip.ValidationError
	switch {
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, validation.Error())
	case errors.Is(err, trip.ErrNotFound):
		return status.Error(codes.NotFound, trip.ErrNotFound.Error())
	case errors.Is(err, trip.ErrCompleted):
		return status.Error(codes.FailedPrecondition, trip.ErrCompleted.Error())
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, trip.ErrDriverBusy.Error())
	default:
		return rpcFailure{public: status.New(codes.Internal, "internal error"), cause: err}
	}
}
