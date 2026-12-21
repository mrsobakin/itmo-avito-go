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
	"sync"
	"syscall"

	"github.com/mrsobakin/itmo-avito-go/internal/config"
	"github.com/mrsobakin/itmo-avito-go/internal/container"
)

const servers = 2

func main() {
	if err := run(); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("trip service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	appCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	c, err := container.New(appCtx, cfg)
	if err != nil {
		return err
	}

	logger := c.Logger

	listener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return errors.Join(fmt.Errorf("listen gRPC: %w", err), c.Close(appCtx))
	}

	if err := c.Commands.Start(context.WithoutCancel(appCtx)); err != nil {
		return errors.Join(err, listener.Close(), c.Close(appCtx))
	}

	c.Positions.Start(context.WithoutCancel(appCtx))
	c.Outbox.Start(context.WithoutCancel(appCtx))

	serverErrors := make(chan error, servers)
	go func() {
		logger.Info("HTTP server started", "address", cfg.HTTP.Addr)
		err := c.Server.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}

		serverErrors <- err
	}()

	go func() {
		logger.Info("gRPC server started", "address", cfg.GRPCAddr)
		serverErrors <- c.GRPCServer.Serve(listener)
	}()

	running := servers

	select {
	case err = <-serverErrors:
		running--
	case <-appCtx.Done():
		logger.Info("shutting down")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	if shutdownErr := shutdownServers(shutdownCtx, c); shutdownErr != nil {
		logger.Error("graceful shutdown timed out, forcing exit", "error", shutdownErr)
		err = errors.Join(err, shutdownErr)
	}

	for range running {
		err = errors.Join(err, <-serverErrors)
	}

	if stopErr := c.Commands.Stop(shutdownCtx); stopErr != nil {
		logger.Error("trip command consumer did not stop in time, forcing exit", "error", stopErr)
		err = errors.Join(err, stopErr)
	}

	if stopErr := c.Positions.Stop(shutdownCtx); stopErr != nil {
		logger.Error("position poller did not drain in time, forcing exit", "error", stopErr)
		err = errors.Join(err, stopErr)
	}

	if stopErr := c.Outbox.Stop(shutdownCtx); stopErr != nil {
		logger.Error("outbox publisher did not stop in time, forcing exit", "error", stopErr)
		err = errors.Join(err, stopErr)
	}

	err = errors.Join(err, c.Close(shutdownCtx))
	if err == nil {
		logger.Info("trip service stopped")
	}

	return err
}

func shutdownServers(ctx context.Context, c *container.Container) error {
	var httpErr, grpcErr error
	var wg sync.WaitGroup

	wg.Go(func() {
		if httpErr = c.Server.Shutdown(ctx); httpErr != nil {
			httpErr = errors.Join(httpErr, c.Server.Close())
		}
	})
	wg.Go(func() {
		grpcErr = c.GRPCServer.Shutdown(ctx)
	})
	wg.Wait()

	return errors.Join(httpErr, grpcErr)
}
