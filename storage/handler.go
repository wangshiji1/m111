package main

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"distributed-log-tracing/pkg/config"
	"distributed-log-tracing/pkg/slowquery"
)

type Handler struct {
	store            *ClickHouseStore
	cfg              *config.StorageConfig
	slowQueryMonitor *slowquery.Monitor
}

func NewHandler(store *ClickHouseStore, cfg *config.StorageConfig) *Handler {
	var slowQueryMonitor *slowquery.Monitor
	if cfg.SlowQuery.Enabled {
		slowQueryMonitor = slowquery.NewMonitor(&cfg.SlowQuery)
	}

	return &Handler{
		store:            store,
		cfg:              cfg,
		slowQueryMonitor: slowQueryMonitor,
	}
}

func (h *Handler) observeSlowQuery(startTime time.Time, endpoint, method, queryParams, traceID string, err error) {
	if h.slowQueryMonitor == nil {
		return
	}
	duration := time.Since(startTime)
	h.slowQueryMonitor.Observe(context.Background(), duration, endpoint, method, queryParams, traceID, err)
}

func (h *Handler) Health(c *gin.Context) {
	startTime := time.Now()
	defer func() {
		h.observeSlowQuery(startTime, "/api/v1/health", c.Request.Method, "", "", nil)
	}()

	if err := h.store.HealthCheck(); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"status": "unhealthy",
			"error":  err.Error(),
			"time":   time.Now().Format(time.RFC3339),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status": "ok",
		"time":   time.Now().Format(time.RFC3339),
	})
}

func (h *Handler) Metrics(c *gin.Context) {
	startTime := time.Now()
	defer func() {
		h.observeSlowQuery(startTime, "/api/v1/metrics", c.Request.Method, "", "", nil)
	}()

	storeMetrics := h.store.GetMetrics()
	response := gin.H{
		"success": true,
		"data": gin.H{
			"insert_count":       storeMetrics.InsertCount,
			"insert_fail_count":  storeMetrics.InsertFailCount,
			"query_count":        storeMetrics.QueryCount,
			"query_fail_count":   storeMetrics.QueryFailCount,
			"active_connections": storeMetrics.ActiveConns,
			"idle_connections":   storeMetrics.IdleConns,
		},
	}

	if h.slowQueryMonitor != nil {
		slowMetrics := h.slowQueryMonitor.GetMetrics()
		response["data"].(gin.H)["slow_query"] = gin.H{
			"total_queries":   slowMetrics.TotalQueries,
			"slow_queries":    slowMetrics.SlowQueries,
			"alerts_sent":     slowMetrics.AlertsSent,
			"alerts_dropped":  slowMetrics.AlertsDropped,
			"threshold_ms":    h.slowQueryMonitor.GetThresholdMs(),
			"enabled":         true,
		}
		if !slowMetrics.LastAlertTime.IsZero() {
			response["data"].(gin.H)["slow_query"].(gin.H)["last_alert_time"] = slowMetrics.LastAlertTime.Format(time.RFC3339)
		}
	}

	c.JSON(http.StatusOK, response)
}

type BatchLogRequest []map[string]interface{}

func (h *Handler) InsertBatch(c *gin.Context) {
	startTime := time.Now()
	traceID := c.GetHeader("X-Trace-ID")
	queryParams := c.Request.URL.RawQuery
	var handlerErr error

	defer func() {
		h.observeSlowQuery(startTime, "/api/v1/logs/batch", c.Request.Method, queryParams, traceID, handlerErr)
	}()

	var logs BatchLogRequest
	if err := c.ShouldBindJSON(&logs); err != nil {
		handlerErr = err
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Invalid request body: " + err.Error(),
		})
		return
	}

	if len(logs) == 0 {
		c.JSON(http.StatusOK, gin.H{
			"success": true,
			"message": "No logs to insert",
		})
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(),
		time.Duration(h.cfg.QueryTimeoutSec)*time.Second)
	defer cancel()

	if err := h.store.InsertBatch(logs); err != nil {
		handlerErr = err
		if ctx.Err() != nil {
			c.JSON(http.StatusRequestTimeout, gin.H{
				"error": "Request timeout",
			})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to insert logs: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"count":   len(logs),
	})
}

func (h *Handler) QueryByTraceID(c *gin.Context) {
	startTime := time.Now()
	traceID := c.Param("trace_id")
	queryParams := c.Request.URL.RawQuery
	var handlerErr error

	defer func() {
		h.observeSlowQuery(startTime, "/api/v1/logs/trace/:trace_id", c.Request.Method, queryParams, traceID, handlerErr)
	}()

	if traceID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "trace_id is required",
		})
		return
	}

	limit := h.cfg.MaxQueryRows
	if limitStr := c.Query("limit"); limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(),
		time.Duration(h.cfg.QueryTimeoutSec)*time.Second)
	defer cancel()

	logs, err := h.store.QueryByTraceID(traceID, limit)
	if err != nil {
		handlerErr = err
		if ctx.Err() != nil {
			c.JSON(http.StatusRequestTimeout, gin.H{
				"error": "Query timeout",
			})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to query logs: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"data":    logs,
		"count":   len(logs),
	})
}

func (h *Handler) QueryLogs(c *gin.Context) {
	startTime := time.Now()
	traceID := c.GetHeader("X-Trace-ID")
	queryParams := c.Request.URL.RawQuery
	var handlerErr error

	defer func() {
		h.observeSlowQuery(startTime, "/api/v1/logs", c.Request.Method, queryParams, traceID, handlerErr)
	}()

	serviceName := c.Query("service_name")
	level := c.Query("level")

	var startTimeFilter, endTime time.Time
	if startStr := c.Query("start_time"); startStr != "" {
		if t, err := time.Parse(time.RFC3339, startStr); err == nil {
			startTimeFilter = t
		}
	}
	if endStr := c.Query("end_time"); endStr != "" {
		if t, err := time.Parse(time.RFC3339, endStr); err == nil {
			endTime = t
		}
	}

	limit := h.cfg.MaxQueryRows
	if limitStr := c.Query("limit"); limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(),
		time.Duration(h.cfg.QueryTimeoutSec)*time.Second)
	defer cancel()

	logs, err := h.store.Query(serviceName, level, startTimeFilter, endTime, limit)
	if err != nil {
		handlerErr = err
		if ctx.Err() != nil {
			c.JSON(http.StatusRequestTimeout, gin.H{
				"error": "Query timeout",
			})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to query logs: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"data":    logs,
		"count":   len(logs),
	})
}

func (h *Handler) GetSlowQueryMonitor() *slowquery.Monitor {
	return h.slowQueryMonitor
}
