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
	"sync"
	"syscall"
	"time"

	"github.com/MengseuThoeng/kafscope/backend/internal/api"
	"github.com/MengseuThoeng/kafscope/backend/internal/config"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/service"
	"github.com/MengseuThoeng/kafscope/backend/internal/sso"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
	"github.com/MengseuThoeng/kafscope/backend/internal/web"
)

// version is set at build time with -ldflags.
var version = "dev"

func main() {
	showVersion := flag.Bool("version", false, "print the version and exit")
	healthcheck := flag.Bool("healthcheck", false, "exit 0 if the server on KAFSCOPE_ADDR answers, for container health checks")
	resetPassword := flag.String("reset-password", "", "give this `user` a new password, print it and exit")
	flag.Parse()
	var err error
	switch {
	case *showVersion:
		fmt.Println("kafscope", version)
	case *healthcheck:
		err = checkHealth()
	case *resetPassword != "":
		err = newPassword(*resetPassword)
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

// newPassword is the way back in if nobody can sign in anymore. The server may
// keep running.
func newPassword(user string) error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	slog.SetDefault(slog.New(slog.DiscardHandler))
	ctx := context.Background()
	db, err := store.Open(ctx, cfg.DataDir, cfg.SecretKey)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	auth, err := service.NewAuth(ctx, db, service.NewAudit(db, cfg.AuditKeep))
	if err != nil {
		return err
	}
	password, err := auth.ResetPassword(ctx, user)
	if err != nil {
		return err
	}
	fmt.Printf("The new password of %s is %s\nChange it after signing in.\n", user, password)
	return nil
}

// firstAdmin turns login on with the account from the environment, unless there
// already are users.
func firstAdmin(ctx context.Context, cfg config.Config, auth *service.Auth) error {
	if cfg.AdminUsername == "" {
		return nil
	}
	if on, err := auth.Required(ctx); on || err != nil {
		return err
	}
	if _, _, err := auth.SetUp(ctx, cfg.AdminUsername, cfg.AdminPassword); err != nil {
		return fmt.Errorf("KAFSCOPE_ADMIN_USERNAME and KAFSCOPE_ADMIN_PASSWORD: %w", err)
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

	audit := service.NewAudit(db, cfg.AuditKeep)
	auth, err := service.NewAuth(ctx, db, audit)
	if err != nil {
		return err
	}
	if err := firstAdmin(ctx, cfg, auth); err != nil {
		return err
	}

	// After the first admin, who can't be set up anymore once this is on.
	if cfg.SSO != nil {
		auth.SSO = sso.New(*cfg.SSO)
		if err := auth.CheckSSO(ctx); err != nil {
			return err
		}
		go func() {
			// It is tried again when someone signs in.
			if _, err := auth.SSO.Discover(ctx); err != nil {
				slog.Error("single sign-on does not work", "issuer", cfg.SSO.Issuer, "error", err)
			}
		}()
	}

	pool := kafka.NewPool()
	defer pool.Close()
	clusters := service.NewClusters(cfg.Clusters, db, kafka.Check, audit)
	auth.Clusters = clusters
	conns := service.NewConnections(clusters, pool)

	groups := service.NewGroups(conns)
	monitor := service.NewMonitor(groups, db, cfg.LagKeep)
	var background sync.WaitGroup
	background.Go(func() { monitor.Run(ctx) })
	// Before the database closes. A failed start also has to end it.
	defer func() {
		stop()
		background.Wait()
	}()

	srv := &http.Server{
		Addr: cfg.Addr,
		Handler: api.New(api.Options{
			Version:      version,
			UI:           web.Handler(),
			Auth:         auth,
			Audit:        audit,
			Clusters:     clusters,
			Brokers:      service.NewBrokers(conns),
			Topics:       service.NewTopics(conns),
			Messages:     service.NewMessages(conns),
			Groups:       groups,
			Monitor:      monitor,
			Connect:      service.NewConnect(conns),
			Schemas:      service.NewSchemas(conns),
			ACLs:         service.NewACLs(conns),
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
