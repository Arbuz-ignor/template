package push

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	pushv1 "github.com/Arbuz-ignor/template/internal/generated/push/v1"
)

type Client struct {
	conn    *grpc.ClientConn
	push    pushv1.PushServiceClient
	timeout time.Duration
}

func New(address string, timeout time.Duration, interceptor grpc.UnaryClientInterceptor) (*Client, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(interceptor))
	if err != nil {
		return nil, fmt.Errorf("create push gRPC client: %w", err)
	}
	return &Client{conn: conn, push: pushv1.NewPushServiceClient(conn), timeout: timeout}, nil
}

func (c *Client) RequestPosition(ctx context.Context, job trip.PositionRequest) error {
	id, err := uuid.NewRandom()
	if err != nil {
		return fmt.Errorf("generate push request id: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	_, err = c.push.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   id.String(),
		RecipientId: job.DriverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": job.TripID.String()},
	})
	if err != nil {
		return fmt.Errorf("push SendPush (%s): %w", status.Code(err), err)
	}
	return nil
}

func (c *Client) Close() error { return c.conn.Close() }
