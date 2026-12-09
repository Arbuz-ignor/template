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
)

func main() {
	if err := run(); err != nil {
		slog.Error("trip service stopped", "error", err)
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
	app.Consumer.Start(context.WithoutCancel(ctx))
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
	app.Health.Shutdown()
	app.Watchers.Close()
	grpcStopped := make(chan struct{})
	go func() { app.GRPC.GracefulStop(); close(grpcStopped) }()
	errHTTP := app.Server.Shutdown(ctx)
	if errHTTP != nil {
		errHTTP = errors.Join(errHTTP, app.Server.Close())
	}
	select {
	case <-grpcStopped:
	case <-ctx.Done():
		app.GRPC.Stop()
		<-grpcStopped
	}
	errConsumer := app.Consumer.Stop(ctx)
	errPoller := app.Poller.Stop(ctx)
	errPush := app.Push.Close()
	app.Publisher.Close()
	errTelemetry := app.Telemetry.Shutdown(ctx)
	poolClosed := make(chan struct{})
	go func() {
		app.Pool.Close()
		close(poolClosed)
	}()
	select {
	case <-poolClosed:
		return errors.Join(errHTTP, errConsumer, errPoller, errPush, errTelemetry)
	case <-ctx.Done():
		return errors.Join(errHTTP, errConsumer, errPoller, errPush, errTelemetry, ctx.Err())
	}
}
