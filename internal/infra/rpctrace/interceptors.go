package rpctrace

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type carrier metadata.MD

func (c carrier) Get(key string) string {
	if values := metadata.MD(c).Get(key); len(values) != 0 {
		return values[0]
	}
	return ""
}

func (c carrier) Set(key, value string) { metadata.MD(c).Set(key, value) }

func (c carrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}

type Server struct {
	tracer   trace.Tracer
	duration metric.Float64Histogram
	logger   *slog.Logger
}

func NewServer(tracer trace.Tracer, meter metric.Meter, logger *slog.Logger) (*Server, error) {
	duration, err := meter.Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return &Server{tracer: tracer, duration: duration, logger: logger}, nil
}

func (s *Server) Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (response any, err error) {
	ctx, done := s.start(ctx, info.FullMethod)
	defer done(&err)
	return next(ctx, req)
}

type streamContext struct {
	grpc.ServerStream
	ctx context.Context
}

func (s streamContext) Context() context.Context { return s.ctx }

func (s *Server) Stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) (err error) {
	ctx, done := s.start(stream.Context(), info.FullMethod)
	defer done(&err)
	return next(srv, streamContext{ServerStream: stream, ctx: ctx})
}

func (s *Server) start(ctx context.Context, method string) (context.Context, func(*error)) {
	md, _ := metadata.FromIncomingContext(ctx)
	ctx = (propagation.TraceContext{}).Extract(ctx, carrier(md))
	ctx, span := s.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindServer))
	start := time.Now()
	return ctx, func(err *error) {
		defer span.End()
		if problem := recover(); problem != nil {
			*err = status.Error(grpcCodes.Internal, "internal error")
			s.logger.ErrorContext(ctx, "gRPC handler panicked", "method", method, "panic_type", slog.AnyValue(problem).Kind().String(), "stack", string(debug.Stack()))
		} else {
			code := status.Code(*err)
			level := slog.LevelInfo
			if code == grpcCodes.Internal {
				level = slog.LevelError
			}
			attrs := []slog.Attr{slog.String("method", method), slog.String("code", code.String()), slog.Int64("duration_ms", time.Since(start).Milliseconds())}
			if cause := errors.Unwrap(*err); cause != nil {
				attrs = append(attrs, slog.Any("error", cause))
			}
			s.logger.LogAttrs(ctx, level, "gRPC request handled", attrs...)
		}
		observe(ctx, s.duration, span, method, start, *err)
	}
}

func NewClient(tracer trace.Tracer, meter metric.Meter) (grpc.UnaryClientInterceptor, error) {
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, next grpc.UnaryInvoker, options ...grpc.CallOption) error {
		ctx, span := tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient))
		defer span.End()
		md, _ := metadata.FromOutgoingContext(ctx)
		md = md.Copy()
		(propagation.TraceContext{}).Inject(ctx, carrier(md))
		ctx = metadata.NewOutgoingContext(ctx, md)
		start := time.Now()
		err := next(ctx, method, req, reply, conn, options...)
		observe(ctx, duration, span, method, start, err)
		return err
	}, nil
}

func observe(ctx context.Context, duration metric.Float64Histogram, span trace.Span, method string, start time.Time, err error) {
	attrs := []attribute.KeyValue{
		attribute.String("rpc.method", method),
		attribute.Int("rpc.grpc.status_code", int(status.Code(err))),
	}
	span.SetAttributes(attrs...)
	if err != nil {
		span.SetStatus(codes.Error, status.Code(err).String())
	}
	duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
}
