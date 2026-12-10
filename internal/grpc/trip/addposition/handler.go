package addposition

import (
	"context"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	v1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/codec"
)

type usecase interface {
	Save(context.Context, trip.Position) (trip.Position, error)
}

type Handler struct{ usecase usecase }

func New(scenario usecase) Handler { return Handler{usecase: scenario} }

func (h Handler) AddPosition(ctx context.Context, req *v1.AddPositionRequest) (*v1.Position, error) {
	input, err := codec.PositionInput(req)
	if err != nil {
		return nil, codec.RPCError(ctx, err)
	}
	value, err := h.usecase.Save(ctx, input)
	if err != nil {
		return nil, codec.RPCError(ctx, err)
	}
	return codec.PositionOutput(value), nil
}
