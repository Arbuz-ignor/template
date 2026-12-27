package create

import (
	"context"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	v1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/codec"
)

type usecase interface {
	Execute(context.Context, trip.Trip) (trip.Trip, error)
}

type Handler struct{ usecase usecase }

func New(scenario usecase) Handler { return Handler{usecase: scenario} }

func (h Handler) CreateTrip(ctx context.Context, req *v1.CreateTripRequest) (*v1.Trip, error) {
	input, err := codec.TripInput(req)
	if err != nil {
		return nil, codec.RPCError(ctx, err)
	}
	value, err := h.usecase.Execute(ctx, input)
	if err != nil {
		return nil, codec.RPCError(ctx, err)
	}
	return codec.TripOutput(value), nil
}
