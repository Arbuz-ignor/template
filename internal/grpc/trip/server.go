package tripgrpc

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	tripv1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
)

type createTrip interface {
	Execute(context.Context, trip.Trip) (trip.Trip, error)
}

type readTrip interface {
	Execute(context.Context, uuid.UUID) (trip.Trip, error)
}

type positions interface {
	Save(context.Context, trip.Position) (trip.Position, error)
	List(context.Context, uuid.UUID) ([]trip.Position, error)
}

type Server struct {
	tripv1.UnimplementedTripServiceServer
	create   createTrip
	get      readTrip
	finish   readTrip
	points   positions
	watchers *Watchers
}

func New(create createTrip, get, finish readTrip, points positions, watchers *Watchers) *Server {
	return &Server{create: create, get: get, finish: finish, points: points, watchers: watchers}
}

func (s *Server) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	input, err := tripInput(req)
	if err != nil {
		return nil, rpcError(err)
	}
	result, err := s.create.Execute(ctx, input)
	if err != nil {
		return nil, rpcError(err)
	}
	return tripOutput(result), nil
}

func (s *Server) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return executeByID(ctx, s.get, req.GetTripId())
}

func (s *Server) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return executeByID(ctx, s.finish, req.GetTripId())
}

func executeByID(ctx context.Context, usecase readTrip, rawID string) (*tripv1.Trip, error) {
	id, err := parseID(rawID, "trip_id")
	if err != nil {
		return nil, rpcError(err)
	}
	result, err := usecase.Execute(ctx, id)
	if err != nil {
		return nil, rpcError(err)
	}
	return tripOutput(result), nil
}

func (s *Server) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	point, err := positionInput(req)
	if err != nil {
		return nil, rpcError(err)
	}
	result, err := s.points.Save(ctx, point)
	if err != nil {
		return nil, rpcError(err)
	}
	return positionOutput(result), nil
}

func (s *Server) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, rpcError(err)
	}
	from, err := readTime(req.GetFrom(), "from")
	if err != nil {
		return nil, rpcError(err)
	}
	to, err := readTime(req.GetTo(), "to")
	if err != nil {
		return nil, rpcError(err)
	}
	if req.GetLimit() < 0 || (!from.IsZero() && !to.IsZero() && from.After(to)) {
		return nil, rpcError(&trip.ValidationError{Field: "positions", Reason: "invalid range or limit"})
	}
	points, err := s.points.List(ctx, id)
	if err != nil {
		return nil, rpcError(err)
	}
	result := make([]*tripv1.Position, 0, len(points))
	for _, point := range points {
		if (!from.IsZero() && point.RecordedAt.Before(from)) || (!to.IsZero() && point.RecordedAt.After(to)) {
			continue
		}
		result = append(result, positionOutput(point))
		if req.GetLimit() > 0 && len(result) == int(req.GetLimit()) {
			break
		}
	}
	return &tripv1.ListPositionsResponse{Positions: result}, nil
}

func rpcError(err error) error {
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
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return status.Error(codes.Internal, "internal error")
	}
}
