package positions

import (
	"context"
	"net/http"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	api "github.com/Arbuz-ignor/template/internal/generated"
	"github.com/Arbuz-ignor/template/internal/http/domainerror"
	"github.com/Arbuz-ignor/template/internal/http/response"
)

type usecase interface {
	Save(context.Context, trip.Position) (trip.Position, error)
	List(context.Context, uuid.UUID) ([]trip.Position, error)
}

type Handler struct {
	positions usecase
	onSaved   func(context.Context, uuid.UUID)
}

func New(positions usecase, onSaved func(context.Context, uuid.UUID)) *Handler {
	return &Handler{positions: positions, onSaved: onSaved}
}

func (h *Handler) Save(w http.ResponseWriter, r *http.Request, id api.TripId) {
	data, err := decode(w, r)
	if err != nil {
		domainerror.Write(w, r, err)
		return
	}

	point := trip.Position{
		TripID:     id,
		RecordedAt: data.RecordedAt,
		Coordinates: trip.Coordinates{
			Latitude:  data.Coordinates.Latitude,
			Longitude: data.Coordinates.Longitude,
		},
	}
	saved, err := h.positions.Save(r.Context(), point)
	if err != nil {
		domainerror.Write(w, r, err)
		return
	}
	h.onSaved(r.Context(), saved.TripID)
	response.JSON(w, http.StatusCreated, toAPI(saved))
}

func (h *Handler) List(w http.ResponseWriter, r *http.Request, id api.TripId) {
	points, err := h.positions.List(r.Context(), id)
	if err != nil {
		domainerror.Write(w, r, err)
		return
	}
	result := make([]api.TripPosition, len(points))
	for i, point := range points {
		result[i] = toAPI(point)
	}
	response.JSON(w, http.StatusOK, api.TripPositionsResponse{Positions: result})
}

func toAPI(point trip.Position) api.TripPosition {
	return api.TripPosition{
		Id:         point.ID,
		TripId:     point.TripID,
		RecordedAt: point.RecordedAt,
		Coordinates: api.Coordinates{
			Latitude:  point.Coordinates.Latitude,
			Longitude: point.Coordinates.Longitude,
		},
	}
}
