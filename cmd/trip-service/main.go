package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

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
	app, err := container.New(ctx, cfg)
	if err != nil {
		return err
	}
	app.Poller.Start(context.WithoutCancel(ctx))
	server, logger := app.Server, app.Logger
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.ListenAndServe() }()
	logger.Info("HTTP server starting", "address", cfg.HTTPAddr)

	var errServing error
	select {
	case <-ctx.Done():
		logger.Info("shutdown requested")
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			errServing = err
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
	defer cancel()
	return errors.Join(errServing, shutdown(shutdownCtx, app))
}

func shutdown(ctx context.Context, app *container.App) error {
	errHTTP := app.Server.Shutdown(ctx)
	if errHTTP != nil {
		errHTTP = errors.Join(errHTTP, app.Server.Close())
	}
	errPoller := app.Poller.Stop(ctx)
	app.Push.Close()
	errTelemetry := app.Telemetry.Shutdown(ctx)
	poolClosed := make(chan struct{})
	go func() {
		app.Pool.Close()
		close(poolClosed)
	}()
	select {
	case <-poolClosed:
		return errors.Join(errHTTP, errPoller, errTelemetry)
	case <-ctx.Done():
		return errors.Join(errHTTP, errPoller, errTelemetry, ctx.Err())
	}
}
