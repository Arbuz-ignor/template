package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"github.com/Arbuz-ignor/template/internal/config"
	"github.com/Arbuz-ignor/template/internal/container"
	"github.com/Arbuz-ignor/template/internal/infra/telemetry"
)

func main() {
	if err := run(); err != nil {
		telemetry.NewServiceLogger(slog.LevelInfo).Error("trip service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	defer func() { _ = listener.Close() }()
	app, err := container.New(ctx, cfg)
	if err != nil {
		return err
	}
	app.Poller.Start(context.WithoutCancel(ctx))
	app.Consumer.Start(ctx)
	server, logger := app.Server, app.Logger
	serveErr := make(chan error, 2)
	go func() { serveErr <- server.ListenAndServe() }()
	go func() { serveErr <- app.GRPC.Serve(listener) }()
	logger.Info("servers starting", "http", cfg.HTTPAddr, "grpc", cfg.GRPCAddr)

	var errServing error
	select {
	case <-ctx.Done():
		logger.Info("shutdown requested")
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, grpc.ErrServerStopped) {
			errServing = err
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
	defer cancel()
	return errors.Join(errServing, shutdown(shutdownCtx, app))
}

func shutdown(ctx context.Context, app *container.App) error {
	app.Consumer.StopReading()
	return withinShutdownBudget(ctx, func() error {
		app.Health.Shutdown()
		app.Watchers.Close()
		grpcStopped := make(chan struct{})
		go func() { app.GRPC.GracefulStop(); close(grpcStopped) }()

		consumerStopped := make(chan error, 1)
		pollerStopped := make(chan error, 1)
		go func() { consumerStopped <- app.Consumer.Stop(ctx) }()
		go func() { pollerStopped <- app.Poller.Stop(ctx) }()

		errHTTP := app.Server.Shutdown(ctx)
		<-grpcStopped
		errBackground := errors.Join(<-consumerStopped, <-pollerStopped)
		errPush := app.Push.Close()
		errPublish := app.Publisher.Flush(ctx)
		app.Publisher.Close()
		errTelemetry := app.Telemetry.Shutdown(ctx)
		app.Pool.Close()
		return errors.Join(errHTTP, errBackground, errPush, errPublish, errTelemetry)
	}, func() { _ = app.Server.Close() }, app.GRPC.Stop)
}

func withinShutdownBudget(ctx context.Context, drain func() error, force ...func()) error {
	done := make(chan error, 1)
	go func() { done <- drain() }()
	select {
	case err := <-done:
		if ctx.Err() == nil {
			return err
		}
	case <-ctx.Done():
	}
	for _, stop := range force {
		go stop()
	}
	return ctx.Err()
}
