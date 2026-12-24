// Command kafscope runs the Kafscope server.
package main

import (
	"context"
	"errors"
	"flag"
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
	showVersion := flag.Bool("version", false, "print the version and exit")
	healthcheck := flag.Bool("healthcheck", false, "exit 0 if the server on KAFSCOPE_ADDR answers, for container health checks")
	flag.Parse()
	var err error
	switch {
	case *showVersion:
		fmt.Println("kafscope", version)
	case *healthcheck:
		err = checkHealth()
	default:
		err = run()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "kafscope:", err)
		os.Exit(1)
	}
}

// checkHealth asks the running server for its health. The image has no shell
// or curl, so the binary does it itself.
func checkHealth() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	host, port, err := net.SplitHostPort(cfg.Addr)
	if err != nil {
		return err
	}
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		host = "127.0.0.1"
	}
	client := http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + net.JoinHostPort(host, port) + "/api/v1/health")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health check answered %s", resp.Status)
	}
	return nil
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
			Connect:      service.NewConnect(conns),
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
