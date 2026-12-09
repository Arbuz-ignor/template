package tripgrpc

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	tripv1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
)

var errDatabase = errors.New("private database failure")

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type fixture struct {
	server *Server
	create *MockcreateTrip
	get    *MockreadTrip
	finish *MockreadTrip
	points *Mockpositions
	value  trip.Trip
	point  trip.Position
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	f := fixture{
		create: NewMockcreateTrip(ctrl), get: NewMockreadTrip(ctrl),
		finish: NewMockreadTrip(ctrl), points: NewMockpositions(ctrl),
		value: trip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Status: trip.Active, Price: 190},
	}
	f.point = trip.Position{ID: 1, TripID: f.value.ID, RecordedAt: time.Now().UTC()}
	f.server = New(f.create, f.get, f.finish, f.points, NewWatchers())
	return f
}

func TestMethodsAndStatusMapping(t *testing.T) {
	for _, method := range []string{"create", "get", "finish", "save", "list"} {
		for _, result := range []struct {
			name string
			err  error
			code codes.Code
		}{
			{"ok", nil, codes.OK},
			{"validation", &trip.ValidationError{Field: "trip_id", Reason: "invalid"}, codes.InvalidArgument},
			{"not_found", trip.ErrNotFound, codes.NotFound},
			{"completed", trip.ErrCompleted, codes.FailedPrecondition},
			{"busy", trip.ErrDriverBusy, codes.AlreadyExists},
			{"internal", errDatabase, codes.Internal},
		} {
			t.Run(method+"/"+result.name, func(t *testing.T) {
				f := newFixture(t)
				out, err := f.call(t.Context(), method, result.err)
				if status.Code(err) != result.code || (err == nil && out != f.value.ID.String()) {
					t.Fatalf("id=%q, code=%s, error=%v", out, status.Code(err), err)
				}
				if result.code == codes.Internal && status.Convert(err).Message() != "internal error" {
					t.Fatal("internal error leaked")
				}
			})
		}
	}
}

func (f fixture) call(ctx context.Context, method string, failure error) (string, error) {
	id := f.value.ID.String()
	switch method {
	case "create":
		input := trip.Trip{UserID: f.value.UserID, DriverID: f.value.DriverID, Price: f.value.Price}
		f.create.EXPECT().Execute(gomock.Any(), input).Return(f.value, failure)
		result, err := f.server.CreateTrip(ctx, &tripv1.CreateTripRequest{
			UserId: input.UserID.String(), DriverId: input.DriverID.String(), Price: input.Price,
			StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{},
		})
		return result.GetId(), err
	case "get":
		f.get.EXPECT().Execute(gomock.Any(), f.value.ID).Return(f.value, failure)
		result, err := f.server.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id})
		return result.GetId(), err
	case "finish":
		f.finish.EXPECT().Execute(gomock.Any(), f.value.ID).Return(f.value, failure)
		result, err := f.server.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id})
		return result.GetId(), err
	case "save":
		input := f.point
		input.ID = 0
		f.points.EXPECT().Save(gomock.Any(), input).Return(f.point, failure)
		result, err := f.server.AddPosition(ctx, &tripv1.AddPositionRequest{
			TripId: id, Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(f.point.RecordedAt),
		})
		return result.GetTripId(), err
	default:
		f.points.EXPECT().List(gomock.Any(), f.value.ID).Return([]trip.Position{f.point}, failure)
		result, err := f.server.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id})
		if err != nil || len(result.GetPositions()) != 1 {
			return "", err
		}
		return result.GetPositions()[0].GetTripId(), nil
	}
}

func TestConversionRejectsMissingFieldsAndInvalidTimes(t *testing.T) {
	if _, err := tripInput(nil); err == nil {
		t.Fatal("nil trip accepted")
	}
	if _, err := positionInput(&tripv1.AddPositionRequest{TripId: uuid.NewString()}); err == nil {
		t.Fatal("missing coordinates accepted")
	}
	if _, err := readTime(&timestamppb.Timestamp{Nanos: 1000000000}, "recorded_at"); err == nil {
		t.Fatal("invalid protobuf timestamp accepted")
	}
	point := trip.Position{ID: 1, TripID: uuid.New(), Coordinates: trip.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: time.Now().UTC()}
	result := positionOutput(point)
	back, err := positionInput(&tripv1.AddPositionRequest{TripId: result.GetTripId(), Coordinates: result.GetCoordinates(), RecordedAt: result.GetRecordedAt()})
	if err != nil || back.TripID != point.TripID || back.Coordinates != point.Coordinates || !back.RecordedAt.Equal(point.RecordedAt) {
		t.Fatalf("round trip: %+v, %v", back, err)
	}
	value := tripOutput(trip.Trip{})
	if value.GetStartedAt() != nil || value.GetFinishedAt() != nil || value.GetLastPositionAt() != nil || value.GetStatus() != tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED {
		t.Fatalf("zero value: %v", value)
	}
}

func TestWatchReceivesPositionsAndFinishes(t *testing.T) {
	f := newFixture(t)
	f.get.EXPECT().Execute(gomock.Any(), f.value.ID).Return(f.value, nil).Times(2)
	listener := bufconn.Listen(1 << 16)
	server := grpc.NewServer()
	tripv1.RegisterTripServiceServer(server, f.server)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); <-done })
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := tripv1.NewTripServiceClient(conn)
	req := &tripv1.WatchTripPositionsRequest{TripId: f.value.ID.String()}
	a, err := client.WatchTripPositions(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := client.WatchTripPositions(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	for _, stream := range []tripv1.TripService_WatchTripPositionsClient{a, b} {
		if _, err := stream.Header(); err != nil {
			t.Fatal(err)
		}
	}
	f.server.watchers.Publish(f.point)
	for _, stream := range []tripv1.TripService_WatchTripPositionsClient{a, b} {
		got, err := stream.Recv()
		if err != nil || got.GetId() != f.point.ID {
			t.Fatalf("got %v, %v", got, err)
		}
	}
	f.server.watchers.Finish(f.value.ID)
	for _, stream := range []tripv1.TripService_WatchTripPositionsClient{a, b} {
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("stream did not finish: %v", err)
		}
	}
}

func TestSlowSubscriberDoesNotBlockOthers(t *testing.T) {
	w := NewWatchers()
	id := uuid.New()
	slow, err := w.subscribe(id)
	if err != nil {
		t.Fatal(err)
	}
	fast, err := w.subscribe(id)
	if err != nil {
		t.Fatal(err)
	}
	for i := range subscriberBuffer + 2 {
		w.Publish(trip.Position{TripID: id, ID: int64(i)})
		select {
		case got := <-fast.points:
			if got.ID != int64(i) {
				t.Fatalf("unexpected point %v", got)
			}
		default:
			t.Fatal("fast watcher did not receive a point")
		}
	}
	select {
	case <-slow.done:
		if status.Code(slow.err) != codes.ResourceExhausted {
			t.Fatal(slow.err)
		}
	default:
		t.Fatal("slow watcher still subscribed")
	}
	w.Close()
	select {
	case <-fast.done:
	default:
		t.Fatal("watcher survived shutdown")
	}
}
