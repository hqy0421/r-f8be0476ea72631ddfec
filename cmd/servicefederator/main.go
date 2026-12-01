package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"servicefederator/internal/app"
	"servicefederator/internal/store"
)

func main() {
	var address, databasePath, clusterID string
	flag.StringVar(&address, "listen", env("SERVICEFEDERATOR_LISTEN", ":8080"), "HTTP listen address")
	flag.StringVar(&databasePath, "db", env("SERVICEFEDERATOR_DB", "var/servicefederator.db"), "SQLite database path")
	flag.StringVar(&clusterID, "cluster", env("SERVICEFEDERATOR_CLUSTER", "cluster-a"), "local cluster identity")
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	database, err := store.Open(ctx, databasePath, clusterID)
	if err != nil {
		logger.Error("open store", "error", err)
		os.Exit(1)
	}
	defer database.Close()
	service := app.New(app.Config{Store: database, Logger: logger, ExchangeTimeout: 4 * time.Second, ProbeTimeout: 2 * time.Second, ProbeLease: 15 * time.Second})
	server := &http.Server{Addr: address, Handler: service.Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	go func() {
		logger.Info("servicefederator listening", "address", address, "cluster_id", clusterID, "database", databasePath)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "error", err)
			stop()
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("http shutdown failed", "error", err)
	}
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
