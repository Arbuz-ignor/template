package tripgrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	v1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
	"github.com/Arbuz-ignor/template/internal/infra/rpctrace"
)

func TestGRPCDiagnosticsStayInServerLog(t *testing.T) {
	const diagnostic = "private database diagnostic"
	for _, tc := range []struct {
		name  string
		cause error
		code  codes.Code
		ctx   func(context.Context) (context.Context, context.CancelFunc)
	}{
		{"database failure", errors.New(diagnostic), codes.Internal, context.WithCancel},
		{"database timeout", fmt.Errorf("%s: %w", diagnostic, context.DeadlineExceeded), codes.Internal, context.WithCancel},
		{"database context canceled", fmt.Errorf("%s: %w", diagnostic, context.Canceled), codes.Internal, context.WithCancel},
		{"client deadline", fmt.Errorf("%s: %w", diagnostic, context.DeadlineExceeded), codes.DeadlineExceeded, func(ctx context.Context) (context.Context, context.CancelFunc) {
			return context.WithTimeout(ctx, -time.Second)
		}},
		{"client cancellation", fmt.Errorf("%s: %w", diagnostic, context.Canceled), codes.Canceled, func(ctx context.Context) (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(ctx)
			cancel()
			return ctx, cancel
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := tc.ctx(t.Context())
			defer cancel()
			var log bytes.Buffer
			interceptor, err := rpctrace.NewServer(tracenoop.NewTracerProvider().Tracer("test"), noop.NewMeterProvider().Meter("test"), slog.New(slog.NewJSONHandler(&log, nil)))
			if err != nil {
				t.Fatal(err)
			}
			f := newFixture(t)
			f.get.EXPECT().Execute(gomock.Any(), f.value.ID).Return(trip.Trip{}, tc.cause)
			req := &v1.GetTripRequest{TripId: f.value.ID.String()}
			_, err = interceptor.Unary(ctx, req, &grpc.UnaryServerInfo{FullMethod: v1.TripService_GetTrip_FullMethodName},
				func(ctx context.Context, _ any) (any, error) { return f.server.GetTrip(ctx, req) })
			if status.Code(err) != tc.code || strings.Contains(status.Convert(err).Message(), diagnostic) {
				t.Fatalf("unexpected public status: %v", err)
			}
			if !strings.Contains(log.String(), diagnostic) {
				t.Fatalf("server log lacks the original cause: %s", &log)
			}
		})
	}
}
