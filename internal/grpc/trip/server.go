package tripgrpc

import (
	"context"

	v1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/addposition"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/create"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/finish"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/get"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/listpositions"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/watchpositions"
)

type Server struct {
	v1.UnimplementedTripServiceServer
	create         create.Handler
	get            get.Handler
	finish         finish.Handler
	addposition    addposition.Handler
	listpositions  listpositions.Handler
	watchpositions watchpositions.Handler
}

func New(createTripCase createTrip, getTripCase, finishTripCase readTrip, points positions, watchers *watchpositions.Watchers) *Server {
	return &Server{
		create:         create.New(createTripCase),
		get:            get.New(getTripCase),
		finish:         finish.New(finishTripCase),
		addposition:    addposition.New(points),
		listpositions:  listpositions.New(points),
		watchpositions: watchpositions.New(getTripCase, watchers),
	}
}

func (s *Server) CreateTrip(ctx context.Context, req *v1.CreateTripRequest) (*v1.Trip, error) {
	return s.create.CreateTrip(ctx, req)
}

func (s *Server) GetTrip(ctx context.Context, req *v1.GetTripRequest) (*v1.Trip, error) {
	return s.get.GetTrip(ctx, req)
}

func (s *Server) FinishTrip(ctx context.Context, req *v1.FinishTripRequest) (*v1.Trip, error) {
	return s.finish.FinishTrip(ctx, req)
}

func (s *Server) AddPosition(ctx context.Context, req *v1.AddPositionRequest) (*v1.Position, error) {
	return s.addposition.AddPosition(ctx, req)
}

func (s *Server) ListPositions(ctx context.Context, req *v1.ListPositionsRequest) (*v1.ListPositionsResponse, error) {
	return s.listpositions.ListPositions(ctx, req)
}

func (s *Server) WatchTripPositions(req *v1.WatchTripPositionsRequest, stream v1.TripService_WatchTripPositionsServer) error {
	return s.watchpositions.WatchTripPositions(req, stream)
}
