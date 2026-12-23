// Command kafscope runs the Kafscope server.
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
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/api"
	"github.com/MengseuThoeng/kafscope/backend/internal/config"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
	"github.com/MengseuThoeng/kafscope/backend/internal/web"
)

// version is set at build time with -ldflags.
var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "kafscope:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel})))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(ctx, cfg.DataDir, cfg.SecretKey)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	pool := kafka.NewPool()
	defer pool.Close()
	clusters := service.NewClusters(cfg.Clusters, db, kafka.Check)
	conns := service.NewConnections(clusters, pool)

	srv := &http.Server{
		Addr: cfg.Addr,
		Handler: api.New(api.Options{
			Version:      version,
			UI:           web.Handler(),
			Clusters:     clusters,
			Brokers:      service.NewBrokers(conns),
			Topics:       service.NewTopics(conns),
			Messages:     service.NewMessages(conns),
			Groups:       service.NewGroups(conns),
			AllowedHosts: cfg.AllowedHosts,
		}),
		// No WriteTimeout: live streams stay open for as long as the page does.
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		// Ends open streams on shutdown.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}

	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	slog.Info("Kafscope is running", "addr", cfg.Addr, "version", version, "data", cfg.DataDir)

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	stop() // a second Ctrl+C quits at once

	slog.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("shut down: %w", err)
	}
	return nil
}
