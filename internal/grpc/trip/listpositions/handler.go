package listpositions

import (
	"context"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	v1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/codec"
)

type usecase interface {
	ListFiltered(context.Context, uuid.UUID, trip.PositionFilter) ([]trip.Position, error)
}

type Handler struct{ usecase usecase }

func New(scenario usecase) Handler { return Handler{usecase: scenario} }

func (h Handler) ListPositions(ctx context.Context, req *v1.ListPositionsRequest) (*v1.ListPositionsResponse, error) {
	id, err := codec.ParseID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, codec.RPCError(ctx, err)
	}
	from, err := codec.ReadTime(req.GetFrom(), "from")
	if err != nil {
		return nil, codec.RPCError(ctx, err)
	}
	to, err := codec.ReadTime(req.GetTo(), "to")
	if err != nil {
		return nil, codec.RPCError(ctx, err)
	}
	filter := trip.PositionFilter{Limit: req.GetLimit()}
	if req.GetFrom() != nil {
		filter.From = &from
	}
	if req.GetTo() != nil {
		filter.To = &to
	}
	points, err := h.usecase.ListFiltered(ctx, id, filter)
	if err != nil {
		return nil, codec.RPCError(ctx, err)
	}
	result := make([]*v1.Position, len(points))
	for i, point := range points {
		result[i] = codec.PositionOutput(point)
	}
	return &v1.ListPositionsResponse{Positions: result}, nil
}
