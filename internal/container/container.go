package container

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/Arbuz-ignor/template/internal/config"
	"github.com/Arbuz-ignor/template/internal/consumer/tripcommands"
	"github.com/Arbuz-ignor/template/internal/domain/trip"
	"github.com/Arbuz-ignor/template/internal/gateway/push"
	tripv1 "github.com/Arbuz-ignor/template/internal/generated/trip/v1"
	tripgrpc "github.com/Arbuz-ignor/template/internal/grpc/trip"
	"github.com/Arbuz-ignor/template/internal/grpc/trip/watchpositions"
	httpserver "github.com/Arbuz-ignor/template/internal/http"
	"github.com/Arbuz-ignor/template/internal/http/middleware"
	createhandler "github.com/Arbuz-ignor/template/internal/http/trip/create"
	finishhandler "github.com/Arbuz-ignor/template/internal/http/trip/finish"
	gethandler "github.com/Arbuz-ignor/template/internal/http/trip/get"
	positionshandler "github.com/Arbuz-ignor/template/internal/http/trip/positions"
	"github.com/Arbuz-ignor/template/internal/infra/kafka"
	"github.com/Arbuz-ignor/template/internal/infra/postgres"
	"github.com/Arbuz-ignor/template/internal/infra/rpctrace"
	"github.com/Arbuz-ignor/template/internal/infra/telemetry"
	triprepo "github.com/Arbuz-ignor/template/internal/repository/trip"
	"github.com/Arbuz-ignor/template/internal/usecase/trip/create"
	"github.com/Arbuz-ignor/template/internal/usecase/trip/finish"
	"github.com/Arbuz-ignor/template/internal/usecase/trip/get"
	"github.com/Arbuz-ignor/template/internal/usecase/trip/positions"
	"github.com/Arbuz-ignor/template/internal/usecase/trip/sequence"
	polling "github.com/Arbuz-ignor/template/internal/worker/positions"
)

type App struct {
	Server    *http.Server
	GRPC      *grpc.Server
	Health    *health.Server
	Pool      *pgxpool.Pool
	Logger    *slog.Logger
	Telemetry *telemetry.Telemetry
	Poller    *polling.Poller
	Push      *push.Client
	Publisher *kafka.Publisher
	Consumer  *kafka.Consumer
	Watchers  *watchpositions.Watchers
}

func New(ctx context.Context, cfg config.Config) (app *App, err error) {
	signals, err := telemetry.New(ctx, cfg.LogLevel)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = signals.Shutdown(ctx)
		}
	}()
	clientTrace, err := rpctrace.NewClient(signals.Traces.Tracer("trip-service/push"), signals.Meters.Meter("trip-service/push"))
	if err != nil {
		return nil, err
	}
	pushClient, err := push.New(cfg.Positions.PushGRPCAddr, cfg.Positions.RequestTimeout, clientTrace)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = pushClient.Close()
		}
	}()
	logger := signals.Logger
	dbTracer, err := telemetry.NewDatabaseTracer(signals.Traces, signals.Meters)
	if err != nil {
		return nil, err
	}
	pool, err := postgres.Open(ctx, cfg, dbTracer)
	if err != nil {
		return nil, err
	}
	business, err := telemetry.NewBusiness(signals.Meters.Meter("trip-service/business"))
	if err != nil {
		pool.Close()
		return nil, err
	}
	middlewares, err := middleware.New(logger, signals.Traces, signals.Meters)
	if err != nil {
		pool.Close()
		return nil, err
	}
	repo := triprepo.NewRepository(pool, cfg.DatabaseQueryTime)
	_, err = signals.Meters.Meter("trip-service/business").Int64ObservableGauge("tripgo.trips.active", metric.WithInt64Callback(func(ctx context.Context, observer metric.Int64Observer) error {
		count, err := repo.CountActive(ctx)
		if err == nil {
			observer.Observe(count)
		}
		return err
	}))
	if err != nil {
		pool.Close()
		return nil, err
	}
	tx := postgres.NewTxManager(pool, cfg.DatabaseQueryTime)
	createTrip := create.New(repo, tx, logger, business)
	getTrip := get.New(repo)
	finishTrip := finish.New(repo, tx, logger, business)
	poller, err := polling.New(polling.Settings{
		CheckInterval:  cfg.Positions.CheckInterval,
		StaleAfter:     cfg.Positions.StaleAfter,
		RequestTimeout: cfg.Positions.RequestTimeout,
		Workers:        cfg.Positions.Workers,
		QueueSize:      cfg.Positions.QueueSize,
	}, repo, pushClient, logger, signals.Traces.Tracer("trip-service/positions"), signals.Meters.Meter("trip-service/positions"))
	if err != nil {
		pool.Close()
		return nil, err
	}
	watchers := watchpositions.NewWatchers()
	points := positions.New(repo, tx)
	order := &sequence.Sequence{}
	points.SerializeWith(order)
	finishTrip.SerializeWith(order)
	points.OnSaved(func(ctx context.Context, point trip.Position) {
		poller.PositionSaved(ctx, point.TripID)
		watchers.Publish(point)
	})
	positionHandler := positionshandler.New(points)
	rpc, err := rpctrace.NewServer(signals.Traces.Tracer("trip-service/grpc"), signals.Meters.Meter("trip-service/grpc"), logger)
	if err != nil {
		pool.Close()
		return nil, err
	}
	publisher, err := kafka.NewPublisher(ctx, cfg.Broker, logger, signals.Meters.Meter("trip-service/kafka"), signals.Traces.Tracer("trip-service/kafka"))
	if err != nil {
		pool.Close()
		return nil, err
	}
	commandHandler, err := tripcommands.New(create.NewCommand(createTrip, repo), publisher, cfg.Broker.DLQTopic, logger, signals.Meters.Meter("trip-service/kafka"))
	if err != nil {
		publisher.Close()
		pool.Close()
		return nil, err
	}
	consumer, err := kafka.NewConsumer(cfg.Broker, commandHandler.Handle, logger, signals.Meters.Meter("trip-service/kafka"), signals.Traces.Tracer("trip-service/kafka"))
	if err != nil {
		publisher.Close()
		pool.Close()
		return nil, err
	}
	finishTrip.OnCompleted(func(ctx context.Context, value trip.Trip) {
		watchers.Finish(value.ID)
		publisher.Completed(ctx, value)
	})
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(rpc.Unary), grpc.StreamInterceptor(rpc.Stream))
	tripv1.RegisterTripServiceServer(grpcServer, tripgrpc.New(createTrip, getTrip, finishTrip, points, watchers))
	healthServer := health.NewServer()
	healthServer.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(grpcServer, healthServer)
	reflection.Register(grpcServer)
	handlers := httpserver.Handlers{
		Create:        createhandler.New(createTrip).Handle,
		Get:           gethandler.New(getTrip).Handle,
		Finish:        finishhandler.New(finishTrip).Handle,
		SavePosition:  positionHandler.Save,
		ListPositions: positionHandler.List,
	}
	router := httpserver.Router(
		pool, handlers, cfg.DatabaseQueryTime,
		middlewares.Recover,
		middlewares.Tracing,
		middlewares.Logging,
		middlewares.Metrics,
	)
	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadTimeout:       cfg.HTTPReadTimeout,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}
	return &App{Server: server, GRPC: grpcServer, Health: healthServer, Pool: pool, Logger: logger, Telemetry: signals, Poller: poller, Push: pushClient, Publisher: publisher, Consumer: consumer, Watchers: watchers}, nil
}
