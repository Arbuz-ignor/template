package push

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	pushv1 "github.com/Arbuz-ignor/template/internal/generated/push/v1"
)

func TestRequestPosition(t *testing.T) {
	job := trip.PositionRequest{TripID: uuid.New(), DriverID: uuid.New()}
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			client, err := New("passthrough:///unused", time.Second, func(ctx context.Context, method string, req, _ any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
				message, ok := req.(*pushv1.SendPushRequest)
				if !ok || method != pushv1.PushService_SendPush_FullMethodName {
					t.Fatalf("unexpected call: %s %T", method, req)
				}
				id, err := uuid.Parse(message.GetRequestId())
				if err != nil || id == uuid.Nil || message.GetRecipientId() != job.DriverID.String() ||
					message.GetData()["trip_id"] != job.TripID.String() || message.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION {
					t.Fatalf("unexpected request: %v", message)
				}
				if _, hasDeadline := ctx.Deadline(); !hasDeadline {
					t.Fatal("missing deadline")
				}
				return status.Error(code, "test push response")
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			if err := client.RequestPosition(t.Context(), job); status.Code(err) != code {
				t.Fatalf("code = %s, error = %v", status.Code(err), err)
			}
		})
	}
}
