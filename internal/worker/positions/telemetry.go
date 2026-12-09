package positions

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type signals struct {
	tracer   trace.Tracer
	checked  metric.Int64Counter
	requests metric.Int64Counter
	saved    metric.Int64Counter
	duration metric.Float64Histogram
}

func newSignals(tracer trace.Tracer, meter metric.Meter) (signals, error) {
	s := signals{tracer: tracer}
	var err error
	if s.checked, err = meter.Int64Counter("tripgo.stale_checks"); err != nil {
		return s, err
	}
	if s.requests, err = meter.Int64Counter("tripgo.position_requests"); err != nil {
		return s, err
	}
	if s.saved, err = meter.Int64Counter("tripgo.positions.saved"); err != nil {
		return s, err
	}
	s.duration, err = meter.Float64Histogram("tripgo.position_requests.duration", metric.WithUnit("s"))
	return s, err
}

func registerPoolMetrics(meter metric.Meter, p *pool) error {
	_, err := meter.Int64ObservableGauge("tripgo.position_requests.queue.size", metric.WithInt64Callback(
		func(_ context.Context, observer metric.Int64Observer) error {
			observer.Observe(int64(len(p.queue)))
			return nil
		},
	))
	if err != nil {
		return err
	}
	_, err = meter.Int64ObservableGauge("tripgo.position_requests.workers.active", metric.WithInt64Callback(
		func(_ context.Context, observer metric.Int64Observer) error {
			observer.Observe(p.active.Load())
			return nil
		},
	))
	return err
}

func (s signals) pushCompleted(ctx context.Context, result string, elapsed time.Duration) {
	labels := metric.WithAttributes(attribute.String("result", result))
	s.requests.Add(ctx, 1, labels)
	s.duration.Record(ctx, elapsed.Seconds(), labels)
}
