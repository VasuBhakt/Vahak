package main

import (
	"context"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/VasuBhakt/vahak/config"
	"github.com/VasuBhakt/vahak/internal/api"
	"github.com/VasuBhakt/vahak/internal/forwarder"
	"github.com/VasuBhakt/vahak/internal/metrics"
	"github.com/VasuBhakt/vahak/internal/queue"
	"github.com/VasuBhakt/vahak/internal/store"
	"github.com/VasuBhakt/vahak/ui"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

func runMigrations(dbUrl string, logger *zap.Logger) {
	m, err := migrate.New("file://migrations", dbUrl)
	if err != nil {
		logger.Fatal("failed to init migrations", zap.Error(err))
	}
	defer m.Close()

	if err := m.Up(); err != nil && err != migrate.ErrNoChange {
		logger.Fatal("failed to run migrations", zap.Error(err))
	}

	logger.Info("migrations applied successfully")
}

func main() {
	// load config
	cfg := config.Load()

	// init logger
	logger, err := zap.NewProduction()
	if err != nil {
		log.Fatal("failed to init logger:", err)
	}
	defer logger.Sync()

	// Validate API_KEY at startup
	if cfg.APIKey == "" {
		logger.Fatal("startup failed: API_KEY environment variable is required")
	}
	if cfg.APIKey == "docker_test_key" && !cfg.AllowInsecureKey {
		logger.Fatal("startup failed: API_KEY cannot use default 'docker_test_key'. Set a secure API_KEY or set ALLOW_INSECURE_DEFAULT_KEY=true for development/testing")
	}

	logger.Info("vahak starting", zap.String("engine", cfg.DBEngine), zap.String("ack_mode", cfg.AckMode))

	var st store.Storage
	if cfg.DBEngine == "sqlite" {
		sqliteStore, err := store.NewSQLiteWithSync(cfg.DBPath, cfg.SQLiteSynchronous)
		if err != nil {
			logger.Fatal("failed to init sqlite store", zap.Error(err))
		}
		defer sqliteStore.Close()
		st = sqliteStore
		logger.Info("connected to embedded SQLite database", zap.String("path", cfg.DBPath), zap.String("synchronous", cfg.SQLiteSynchronous))
	} else {
		// init db pool
		pool, err := store.NewPool(cfg.DBPoolUrl)
		if err != nil {
			logger.Fatal("failed to init db pool", zap.Error(err))
		}
		defer pool.Close()
		logger.Info("connected to postgres database")

		runMigrations(cfg.DBUrl, logger)

		st = store.New(pool)
	}

	// init hub and queue
	hub := api.NewHub()
	jq := queue.NewJobQueue(50000)
	ingestCh := make(chan *store.IngestItem, 50000)

	metrics.RegisterQueueGauges(
		func() int { return len(ingestCh) },
		func() int { return len(jq.Jobs) },
	)

	h := api.New(st, logger, hub, jq, ingestCh, cfg.AckMode)

	// middleware for protected routes
	apiKeyMiddleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := r.Header.Get("X-API-Key")
			if key != cfg.APIKey {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}

	// init chi router
	r := chi.NewRouter()
	r.Use(middleware.Recoverer)

	// health check & prometheus metrics
	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})
	r.Handle("/metrics", promhttp.Handler())

	// public - webhook capture
	r.Post("/hooks/{id}", h.CaptureWebhook)

	// protected
	r.Route("/api", func(r chi.Router) {
		r.Use(middleware.Logger)
		r.Use(apiKeyMiddleware)
		r.Post("/endpoints", h.CreateEndpoint)
		r.Get("/endpoints", h.ListEndpoints)
		r.Get("/endpoints/{id}", h.GetEndpoint)
		r.Put("/endpoints/{id}", h.UpdateEndpoint)
		r.Delete("/endpoints/{id}", h.DeleteEndpoint)
		r.Get("/endpoints/{id}/requests", h.GetRequests)
		r.Post("/endpoints/{id}/replay/{request_id}", h.ReplayRequest)
		r.Get("/ws/{id}", h.ServeWS)
	})

	// serve embedded UI
	staticFS, err := fs.Sub(ui.StaticFiles, "dist")
	if err != nil {
		logger.Fatal("failed to load static files", zap.Error(err))
	}
	r.Handle("/*", http.FileServer(http.FS(staticFS)))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// start batch ingester background worker (must be after ctx is created)
	st.StartBatchWorker(ctx, ingestCh)

	// start forwarder
	fwd := forwarder.New(st, logger, jq, cfg.AllowLocalTargets)
	fwd.Start(ctx)

	// start automated retention cleaner (runs every hour)
	if cfg.RetentionDays > 0 {
		go func() {
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if err := st.PruneExpired(ctx, cfg.RetentionDays); err != nil {
						logger.Error("retention pruning failed", zap.Error(err))
					}
				}
			}
		}()
	}

	// graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

	// start server
	addr := fmt.Sprintf(":%s", cfg.Port)
	srv := &http.Server{
		Addr:    addr,
		Handler: r,
	}

	go func() {
		<-quit
		logger.Info("shutting down HTTP server...")

		// Step 1: Stop accepting new HTTP requests and wait for in-flight requests to finish
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()

		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Error("server shutdown failed", zap.Error(err))
		}
	}()

	logger.Info("starting server", zap.String("addr", addr))
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Fatal("server failed", zap.Error(err))
	}

	// Step 2: Stop background loops and trigger queue drainage
	logger.Info("draining queues and background workers...")
	cancel()

	// Step 3: Close storage engine (waits for batch worker to drain remaining items to disk)
	if err := st.Close(); err != nil {
		logger.Error("error closing storage", zap.Error(err))
	}
	logger.Info("vahak shutdown complete")
}
