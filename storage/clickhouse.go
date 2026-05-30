package main

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"distributed-log-tracing/pkg/config"
	"distributed-log-tracing/pkg/model"
)

type StorageMetrics struct {
	InsertCount     uint64
	InsertFailCount uint64
	QueryCount      uint64
	QueryFailCount  uint64
	ActiveConns     int32
	IdleConns       int32
}

type ClickHouseStore struct {
	cfg          *config.ClickHouseConfig
	pool         *sql.DB
	conn         clickhouse.Conn
	metrics      StorageMetrics
	stopChan     chan struct{}
	closeOnce    sync.Once
}

func NewClickHouseStore(cfg *config.ClickHouseConfig) (*ClickHouseStore, error) {
	store := &ClickHouseStore{
		cfg:      cfg,
		stopChan: make(chan struct{}),
	}

	if err := store.initPool(); err != nil {
		return nil, fmt.Errorf("failed to init connection pool: %w", err)
	}

	if err := store.initNativeConn(); err != nil {
		store.Close()
		return nil, fmt.Errorf("failed to init native connection: %w", err)
	}

	if err := store.initSchema(); err != nil {
		store.Close()
		return nil, fmt.Errorf("failed to init schema: %w", err)
	}

	go store.monitorLoop()
	go store.healthCheckLoop()

	return store, nil
}

func (s *ClickHouseStore) initPool() error {
	dsn := fmt.Sprintf("clickhouse://%s/%s?username=%s&password=%s&dial_timeout=%ds&read_timeout=%ds&write_timeout=%ds",
		s.cfg.Addr,
		s.cfg.Database,
		s.cfg.Username,
		s.cfg.Password,
		s.cfg.DialTimeoutSec,
		s.cfg.ReadTimeoutSec,
		s.cfg.WriteTimeoutSec,
	)

	pool, err := sql.Open("clickhouse", dsn)
	if err != nil {
		return fmt.Errorf("failed to open connection pool: %w", err)
	}

	pool.SetMaxOpenConns(s.cfg.MaxOpenConns)
	pool.SetMaxIdleConns(s.cfg.MaxIdleConns)
	pool.SetConnMaxLifetime(time.Duration(s.cfg.ConnMaxLifetimeSec) * time.Second)
	pool.SetConnMaxIdleTime(time.Duration(s.cfg.ConnMaxIdleTimeSec) * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(s.cfg.DialTimeoutSec)*time.Second)
	defer cancel()

	if err := pool.PingContext(ctx); err != nil {
		pool.Close()
		return fmt.Errorf("failed to ping database: %w", err)
	}

	s.pool = pool
	fmt.Printf("ClickHouse connection pool initialized - MaxOpen: %d, MaxIdle: %d, MaxLifetime: %ds\n",
		s.cfg.MaxOpenConns, s.cfg.MaxIdleConns, s.cfg.ConnMaxLifetimeSec)

	return nil
}

func (s *ClickHouseStore) initNativeConn() error {
	opts := &clickhouse.Options{
		Addr: []string{s.cfg.Addr},
		Auth: clickhouse.Auth{
			Database: s.cfg.Database,
			Username: s.cfg.Username,
			Password: s.cfg.Password,
		},
		Settings: clickhouse.Settings{
			"max_execution_time":       60,
			"max_block_size":           65536,
			"insert_quorum":            0,
			"insert_quorum_timeout":    0,
			"select_sequential_consistency": 0,
		},
		DialTimeout: time.Duration(s.cfg.DialTimeoutSec) * time.Second,
		ReadTimeout: time.Duration(s.cfg.ReadTimeoutSec) * time.Second,
		WriteTimeout: time.Duration(s.cfg.WriteTimeoutSec) * time.Second,
		Compression: &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		},
		BlockBufferSize: 10,
	}

	conn, err := clickhouse.Open(opts)
	if err != nil {
		return fmt.Errorf("failed to open native connection: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(s.cfg.DialTimeoutSec)*time.Second)
	defer cancel()

	if err := conn.Ping(ctx); err != nil {
		conn.Close()
		return fmt.Errorf("failed to ping native connection: %w", err)
	}

	s.conn = conn
	return nil
}

func (s *ClickHouseStore) initSchema() error {
	ctx := context.Background()

	if err := s.conn.Exec(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", s.cfg.Database)); err != nil {
		return fmt.Errorf("failed to create database: %w", err)
	}

	createTableSQL := `
	CREATE TABLE IF NOT EXISTS logs (
		trace_id String,
		span_id String,
		service_name String,
		host_name String,
		level String,
		message String,
		timestamp DateTime64(3),
		file String,
		line Int32,
		metadata Map(String, String)
	) ENGINE = MergeTree()
	PARTITION BY toDate(timestamp)
	ORDER BY (trace_id, timestamp)
	SETTINGS index_granularity = 8192
	`
	if err := s.conn.Exec(ctx, createTableSQL); err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}

	return nil
}

func (s *ClickHouseStore) InsertBatch(logs []map[string]interface{}) error {
	if len(logs) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(s.cfg.WriteTimeoutSec)*time.Second)
	defer cancel()

	batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO logs")
	if err != nil {
		atomic.AddUint64(&s.metrics.InsertFailCount, uint64(len(logs)))
		return fmt.Errorf("failed to prepare batch: %w", err)
	}

	success := false
	defer func() {
		if !success {
			batch.Abort()
		}
	}()

	for _, log := range logs {
		metadata := make(map[string]string)
		if m, ok := log["metadata"].(map[string]string); ok {
			metadata = m
		}

		timestampMs := int64(0)
		if t, ok := log["timestamp"].(float64); ok {
			timestampMs = int64(t)
		} else if t, ok := log["timestamp"].(int64); ok {
			timestampMs = t
		}

		line := int32(0)
		if l, ok := log["line"].(float64); ok {
			line = int32(l)
		} else if l, ok := log["line"].(int32); ok {
			line = l
		}

		err := batch.Append(
			getString(log["trace_id"]),
			getString(log["span_id"]),
			getString(log["service_name"]),
			getString(log["host_name"]),
			getString(log["level"]),
			getString(log["message"]),
			time.UnixMilli(timestampMs),
			getString(log["file"]),
			line,
			metadata,
		)
		if err != nil {
			atomic.AddUint64(&s.metrics.InsertFailCount, uint64(len(logs)))
			return fmt.Errorf("failed to append to batch: %w", err)
		}
	}

	if err := batch.Send(); err != nil {
		atomic.AddUint64(&s.metrics.InsertFailCount, uint64(len(logs)))
		return fmt.Errorf("failed to send batch: %w", err)
	}

	success = true
	atomic.AddUint64(&s.metrics.InsertCount, uint64(len(logs)))
	return nil
}

func (s *ClickHouseStore) QueryByTraceID(traceID string, limit int) ([]model.LogMessage, error) {
	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(s.cfg.ReadTimeoutSec)*time.Second)
	defer cancel()

	query := `
	SELECT trace_id, span_id, service_name, host_name, level, message, timestamp, file, line, metadata
	FROM logs
	WHERE trace_id = ?
	ORDER BY timestamp ASC
	LIMIT ?
	`

	rows, err := s.conn.Query(ctx, query, traceID, limit)
	if err != nil {
		atomic.AddUint64(&s.metrics.QueryFailCount, 1)
		return nil, fmt.Errorf("failed to query: %w", err)
	}
	defer func() {
		rows.Close()
		if err := rows.Err(); err != nil {
			fmt.Printf("Rows error after query: %v\n", err)
		}
	}()

	var logs []model.LogMessage
	for rows.Next() {
		var log model.LogMessage
		var metadata map[string]string
		err := rows.Scan(
			&log.TraceID,
			&log.SpanID,
			&log.ServiceName,
			&log.HostName,
			&log.Level,
			&log.Message,
			&log.Timestamp,
			&log.File,
			&log.Line,
			&metadata,
		)
		if err != nil {
			atomic.AddUint64(&s.metrics.QueryFailCount, 1)
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		log.Metadata = metadata
		logs = append(logs, log)
	}

	if err := rows.Err(); err != nil {
		atomic.AddUint64(&s.metrics.QueryFailCount, 1)
		return nil, fmt.Errorf("rows iteration error: %w", err)
	}

	atomic.AddUint64(&s.metrics.QueryCount, 1)
	return logs, nil
}

func (s *ClickHouseStore) Query(serviceName, level string, startTime, endTime time.Time, limit int) ([]model.LogMessage, error) {
	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(s.cfg.ReadTimeoutSec)*time.Second)
	defer cancel()

	query := `
	SELECT trace_id, span_id, service_name, host_name, level, message, timestamp, file, line, metadata
	FROM logs
	WHERE 1=1
	`
	args := []interface{}{}

	if serviceName != "" {
		query += " AND service_name = ?"
		args = append(args, serviceName)
	}

	if level != "" {
		query += " AND level = ?"
		args = append(args, level)
	}

	if !startTime.IsZero() {
		query += " AND timestamp >= ?"
		args = append(args, startTime)
	}

	if !endTime.IsZero() {
		query += " AND timestamp <= ?"
		args = append(args, endTime)
	}

	query += " ORDER BY timestamp DESC LIMIT ?"
	args = append(args, limit)

	rows, err := s.conn.Query(ctx, query, args...)
	if err != nil {
		atomic.AddUint64(&s.metrics.QueryFailCount, 1)
		return nil, fmt.Errorf("failed to query: %w", err)
	}
	defer func() {
		rows.Close()
		if err := rows.Err(); err != nil {
			fmt.Printf("Rows error after query: %v\n", err)
		}
	}()

	var logs []model.LogMessage
	for rows.Next() {
		var log model.LogMessage
		var metadata map[string]string
		err := rows.Scan(
			&log.TraceID,
			&log.SpanID,
			&log.ServiceName,
			&log.HostName,
			&log.Level,
			&log.Message,
			&log.Timestamp,
			&log.File,
			&log.Line,
			&metadata,
		)
		if err != nil {
			atomic.AddUint64(&s.metrics.QueryFailCount, 1)
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		log.Metadata = metadata
		logs = append(logs, log)
	}

	if err := rows.Err(); err != nil {
		atomic.AddUint64(&s.metrics.QueryFailCount, 1)
		return nil, fmt.Errorf("rows iteration error: %w", err)
	}

	atomic.AddUint64(&s.metrics.QueryCount, 1)
	return logs, nil
}

func (s *ClickHouseStore) HealthCheck() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.pool.PingContext(ctx); err != nil {
		return fmt.Errorf("connection pool health check failed: %w", err)
	}

	if err := s.conn.Ping(ctx); err != nil {
		return fmt.Errorf("native connection health check failed: %w", err)
	}

	return nil
}

func (s *ClickHouseStore) healthCheckLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			return
		case <-ticker.C:
			if err := s.HealthCheck(); err != nil {
				fmt.Printf("ClickHouse health check failed: %v, attempting to reconnect...\n", err)
				s.reconnect()
			}
		}
	}
}

func (s *ClickHouseStore) reconnect() {
	fmt.Println("Attempting to reconnect ClickHouse connections...")

	if err := s.initNativeConn(); err != nil {
		fmt.Printf("Failed to reconnect native connection: %v\n", err)
	} else {
		fmt.Println("Native connection reconnected successfully")
	}
}

func (s *ClickHouseStore) monitorLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			return
		case <-ticker.C:
			if s.pool != nil {
				stats := s.pool.Stats()
				atomic.StoreInt32(&s.metrics.ActiveConns, int32(stats.InUse))
				atomic.StoreInt32(&s.metrics.IdleConns, int32(stats.Idle))

				fmt.Printf("ClickHouse metrics - Inserts: %d (failed: %d), Queries: %d (failed: %d), Pool: active=%d, idle=%d, wait=%dms\n",
					atomic.LoadUint64(&s.metrics.InsertCount),
					atomic.LoadUint64(&s.metrics.InsertFailCount),
					atomic.LoadUint64(&s.metrics.QueryCount),
					atomic.LoadUint64(&s.metrics.QueryFailCount),
					stats.InUse,
					stats.Idle,
					stats.WaitDuration.Milliseconds(),
				)
			}
		}
	}
}

func (s *ClickHouseStore) Close() error {
	var errs []error

	s.closeOnce.Do(func() {
		close(s.stopChan)

		if s.conn != nil {
			if err := s.conn.Close(); err != nil {
				errs = append(errs, fmt.Errorf("native conn close: %w", err))
			}
		}

		if s.pool != nil {
			if err := s.pool.Close(); err != nil {
				errs = append(errs, fmt.Errorf("pool close: %w", err))
			}
		}
	})

	if len(errs) > 0 {
		return fmt.Errorf("errors closing store: %v", errs)
	}

	fmt.Println("ClickHouse store closed successfully")
	return nil
}

func (s *ClickHouseStore) GetMetrics() StorageMetrics {
	return StorageMetrics{
		InsertCount:     atomic.LoadUint64(&s.metrics.InsertCount),
		InsertFailCount: atomic.LoadUint64(&s.metrics.InsertFailCount),
		QueryCount:      atomic.LoadUint64(&s.metrics.QueryCount),
		QueryFailCount:  atomic.LoadUint64(&s.metrics.QueryFailCount),
		ActiveConns:     atomic.LoadInt32(&s.metrics.ActiveConns),
		IdleConns:       atomic.LoadInt32(&s.metrics.IdleConns),
	}
}

func getString(v interface{}) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", v)
}
