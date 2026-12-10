package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	v1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/codec"
)

type usecase interface {
	Execute(context.Context, uuid.UUID) (trip.Trip, error)
}

type Handler struct{ usecase usecase }

func New(scenario usecase) Handler { return Handler{usecase: scenario} }

func (h Handler) FinishTrip(ctx context.Context, req *v1.FinishTripRequest) (*v1.Trip, error) {
	input, err := codec.ParseID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, codec.RPCError(ctx, err)
	}
	value, err := h.usecase.Execute(ctx, input)
	if err != nil {
		return nil, codec.RPCError(ctx, err)
	}
	return codec.TripOutput(value), nil
}
