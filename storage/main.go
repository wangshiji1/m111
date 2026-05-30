package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"distributed-log-tracing/pkg/config"
)

func main() {
	configPath := flag.String("config", "./configs/config.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		fmt.Printf("Failed to load config: %v\n", err)
		os.Exit(1)
	}

	store, err := NewClickHouseStore(&cfg.Storage.ClickHouse)
	if err != nil {
		fmt.Printf("Failed to create ClickHouse store: %v\n", err)
		os.Exit(1)
	}

	handler := NewHandler(store, &cfg.Storage)

	r := gin.Default()

	r.Use(func(c *gin.Context) {
		c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}
		c.Next()
	})

	api := r.Group("/api/v1")
	{
		api.GET("/health", handler.Health)
		api.GET("/metrics", handler.Metrics)
		api.POST("/logs/batch", handler.InsertBatch)
		api.GET("/logs/trace/:trace_id", handler.QueryByTraceID)
		api.GET("/logs", handler.QueryLogs)
	}

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Storage.RESTPort),
		Handler:      r,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	fmt.Println("Log storage service started successfully")
	fmt.Printf("REST port: %d\n", cfg.Storage.RESTPort)
	fmt.Printf("ClickHouse: %s\n", cfg.Storage.ClickHouse.Addr)
	fmt.Printf("Connection pool - MaxOpen: %d, MaxIdle: %d\n",
		cfg.Storage.ClickHouse.MaxOpenConns, cfg.Storage.ClickHouse.MaxIdleConns)

	if cfg.Storage.SlowQuery.Enabled {
		fmt.Printf("Slow query monitor enabled - Threshold: %dms, Webhook: %s\n",
			cfg.Storage.SlowQuery.ThresholdMs, cfg.Storage.SlowQuery.WebhookURL)
	}

	fmt.Println("Press Ctrl+C to stop")

	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			storeMetrics := store.GetMetrics()
			fmt.Printf("[Storage Metrics] Inserts: %d (failed: %d), Queries: %d (failed: %d)\n",
				storeMetrics.InsertCount, storeMetrics.InsertFailCount,
				storeMetrics.QueryCount, storeMetrics.QueryFailCount)

			if slowMonitor := handler.GetSlowQueryMonitor(); slowMonitor != nil {
				slowMetrics := slowMonitor.GetMetrics()
				fmt.Printf("[Slow Query] Total: %d, Slow: %d, Alerts: %d (dropped: %d)\n",
					slowMetrics.TotalQueries, slowMetrics.SlowQueries,
					slowMetrics.AlertsSent, slowMetrics.AlertsDropped)
			}
		}
	}()

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Printf("Failed to run server: %v\n", err)
			os.Exit(1)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	fmt.Println("\nShutting down...")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		fmt.Printf("Server shutdown error: %v\n", err)
	}

	if err := store.Close(); err != nil {
		fmt.Printf("Store close error: %v\n", err)
	}

	metrics := store.GetMetrics()
	fmt.Printf("Final metrics - Inserts: %d (failed: %d), Queries: %d (failed: %d)\n",
		metrics.InsertCount, metrics.InsertFailCount, metrics.QueryCount, metrics.QueryFailCount)

	if slowMonitor := handler.GetSlowQueryMonitor(); slowMonitor != nil {
		slowMetrics := slowMonitor.GetMetrics()
		fmt.Printf("Final slow query metrics - Total: %d, Slow: %d, Alerts: %d (dropped: %d)\n",
			slowMetrics.TotalQueries, slowMetrics.SlowQueries,
			slowMetrics.AlertsSent, slowMetrics.AlertsDropped)
	}

	fmt.Println("Storage service stopped")
}
