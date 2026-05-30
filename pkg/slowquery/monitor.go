package slowquery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"distributed-log-tracing/pkg/config"
)

type SlowQueryAlert struct {
	Timestamp     time.Time `json:"timestamp"`
	DurationMs    int64     `json:"duration_ms"`
	Endpoint      string    `json:"endpoint"`
	Method        string    `json:"method"`
	QueryParams   string    `json:"query_params,omitempty"`
	TraceID       string    `json:"trace_id,omitempty"`
	Error         string    `json:"error,omitempty"`
	AlertID       string    `json:"alert_id"`
}

type MonitorMetrics struct {
	TotalQueries     uint64
	SlowQueries      uint64
	AlertsSent       uint64
	AlertsDropped    uint64
	LastAlertTime    time.Time
}

type Monitor struct {
	cfg        *config.SlowQueryConfig
	client     *http.Client
	metrics    *MonitorMetrics
	lastAlert  int64
	alertCount int64
	windowStart int64
	mu         sync.Mutex
}

func NewMonitor(cfg *config.SlowQueryConfig) *Monitor {
	return &Monitor{
		cfg: cfg,
		client: &http.Client{
			Timeout: time.Duration(cfg.WebhookTimeoutMs) * time.Millisecond,
		},
		metrics: &MonitorMetrics{},
	}
}

func (m *Monitor) Observe(ctx context.Context, duration time.Duration, endpoint, method, queryParams, traceID string, err error) {
	if !m.cfg.Enabled {
		return
	}

	durationMs := duration.Milliseconds()

	atomic.AddUint64(&m.metrics.TotalQueries, 1)

	if durationMs >= m.cfg.ThresholdMs {
		atomic.AddUint64(&m.metrics.SlowQueries, 1)
		m.sendAlert(durationMs, endpoint, method, queryParams, traceID, err)
	}
}

func (m *Monitor) sendAlert(durationMs int64, endpoint, method, queryParams, traceID string, err error) {
	now := time.Now().Unix()

	m.mu.Lock()
	defer m.mu.Unlock()

	if now-m.lastAlert < int64(m.cfg.CooldownSec) {
		atomic.AddUint64(&m.metrics.AlertsDropped, 1)
		return
	}

	windowNow := time.Now().Unix()
	if windowNow-m.windowStart > 60 {
		m.windowStart = windowNow
		m.alertCount = 0
	}

	if m.alertCount >= int64(m.cfg.MaxAlertsPerMinute) {
		atomic.AddUint64(&m.metrics.AlertsDropped, 1)
		return
	}

	alert := &SlowQueryAlert{
		Timestamp:   time.Now(),
		DurationMs:  durationMs,
		Endpoint:    endpoint,
		Method:      method,
		AlertID:     fmt.Sprintf("slow-query-%d", time.Now().UnixNano()),
	}

	if m.cfg.IncludeQueryDetails {
		alert.QueryParams = queryParams
		alert.TraceID = traceID
		if err != nil {
			alert.Error = err.Error()
		}
	}

	if err := m.postWebhook(alert); err != nil {
		fmt.Printf("Failed to send slow query alert: %v\n", err)
		return
	}

	m.lastAlert = now
	m.alertCount++
	atomic.AddUint64(&m.metrics.AlertsSent, 1)
	m.metrics.LastAlertTime = time.Now()
}

func (m *Monitor) postWebhook(alert *SlowQueryAlert) error {
	if m.cfg.WebhookURL == "" {
		return nil
	}

	payload, err := json.Marshal(alert)
	if err != nil {
		return fmt.Errorf("marshal alert: %w", err)
	}

	req, err := http.NewRequest("POST", m.cfg.WebhookURL, bytes.NewBuffer(payload))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Alert-Source", "log-tracing-system")

	resp, err := m.client.Do(req)
	if err != nil {
		return fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	return nil
}

func (m *Monitor) GetMetrics() *MonitorMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()

	return &MonitorMetrics{
		TotalQueries:  atomic.LoadUint64(&m.metrics.TotalQueries),
		SlowQueries:   atomic.LoadUint64(&m.metrics.SlowQueries),
		AlertsSent:    atomic.LoadUint64(&m.metrics.AlertsSent),
		AlertsDropped: atomic.LoadUint64(&m.metrics.AlertsDropped),
		LastAlertTime: m.metrics.LastAlertTime,
	}
}

func (m *Monitor) ResetMetrics() {
	m.mu.Lock()
	defer m.mu.Unlock()

	atomic.StoreUint64(&m.metrics.TotalQueries, 0)
	atomic.StoreUint64(&m.metrics.SlowQueries, 0)
	atomic.StoreUint64(&m.metrics.AlertsSent, 0)
	atomic.StoreUint64(&m.metrics.AlertsDropped, 0)
	m.metrics.LastAlertTime = time.Time{}
	m.lastAlert = 0
	m.alertCount = 0
}

func (m *Monitor) IsEnabled() bool {
	return m.cfg.Enabled
}

func (m *Monitor) GetThresholdMs() int64 {
	return m.cfg.ThresholdMs
}
