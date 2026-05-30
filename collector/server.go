package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"distributed-log-tracing/pkg/config"
	"distributed-log-tracing/proto"
)

type CollectorMetrics struct {
	ReceivedCount   uint64
	ProcessedCount  uint64
	FailedCount     uint64
	DroppedCount    uint64
	ActiveStreams   int32
	TotalStreams    uint64
}

type RateLimiter struct {
	mu         sync.Mutex
	tokens     int
	maxTokens  int
	refillRate time.Duration
	lastRefill time.Time
}

func NewRateLimiter(maxTokens int, refillRate time.Duration) *RateLimiter {
	return &RateLimiter{
		tokens:     maxTokens,
		maxTokens:  maxTokens,
		refillRate: refillRate,
		lastRefill: time.Now(),
	}
}

func (rl *RateLimiter) Allow() bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(rl.lastRefill)
	tokensToAdd := int(elapsed / rl.refillRate)
	if tokensToAdd > 0 {
		rl.tokens = min(rl.tokens+tokensToAdd, rl.maxTokens)
		rl.lastRefill = now.Add(-elapsed % rl.refillRate)
	}

	if rl.tokens > 0 {
		rl.tokens--
		return true
	}
	return false
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

type LogCollectorServer struct {
	proto.UnimplementedLogCollectorServer
	cfg           *config.CollectorConfig
	batch         []*proto.LogEntry
	batchMutex    sync.Mutex
	batchSize     int
	flushInterval int
	storageAddr   string
	metrics       CollectorMetrics
	rateLimiter   *RateLimiter
	httpClient    *http.Client
	transport     *http.Transport
	stopChan      chan struct{}
	wg            sync.WaitGroup
}

func NewLogCollectorServer(cfg *config.Config) *LogCollectorServer {
	transport := &http.Transport{
		MaxIdleConns:        cfg.Collector.HTTPClientPoolSize,
		MaxIdleConnsPerHost: cfg.Collector.HTTPClientPoolSize,
		MaxConnsPerHost:     cfg.Collector.HTTPClientPoolSize * 2,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  false,
		ForceAttemptHTTP2:   true,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout: 5 * time.Second,
		ResponseHeaderTimeout: time.Duration(cfg.Collector.HTTPClientTimeoutSec) * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	httpClient := &http.Client{
		Transport: transport,
		Timeout:   time.Duration(cfg.Collector.HTTPClientTimeoutSec) * time.Second,
	}

	s := &LogCollectorServer{
		cfg:           &cfg.Collector,
		batch:         make([]*proto.LogEntry, 0, cfg.Collector.BatchSize),
		batchSize:     cfg.Collector.BatchSize,
		flushInterval: cfg.Collector.FlushInterval,
		storageAddr:   cfg.Collector.StorageAddr,
		rateLimiter:   NewRateLimiter(cfg.Collector.MaxConcurrentStreams*100, 10*time.Millisecond),
		httpClient:    httpClient,
		transport:     transport,
		stopChan:      make(chan struct{}),
	}

	s.wg.Add(1)
	go s.flushLoop()
	go s.monitorLoop()

	return s
}

func (s *LogCollectorServer) StreamLogs(stream proto.LogCollector_StreamLogsServer) error {
	activeStreams := atomic.AddInt32(&s.metrics.ActiveStreams, 1)
	defer atomic.AddInt32(&s.metrics.ActiveStreams, -1)
	atomic.AddUint64(&s.metrics.TotalStreams, 1)

	if activeStreams > int32(s.cfg.MaxConcurrentStreams) {
		return status.Errorf(codes.ResourceExhausted,
			"too many concurrent streams: %d, max: %d", activeStreams, s.cfg.MaxConcurrentStreams)
	}

	count := 0
	for {
		select {
		case <-s.stopChan:
			return status.Errorf(codes.Unavailable, "server shutting down")
		default:
		}

		if !s.rateLimiter.Allow() {
			time.Sleep(1 * time.Millisecond)
			continue
		}

		req, err := stream.Recv()
		if err != nil {
			if err.Error() == "EOF" {
				break
			}
			atomic.AddUint64(&s.metrics.FailedCount, 1)
			return err
		}

		s.addToBatch(req.Entry)
		atomic.AddUint64(&s.metrics.ReceivedCount, 1)
		count++
	}

	atomic.AddUint64(&s.metrics.ProcessedCount, uint64(count))
	return stream.SendAndClose(&proto.StreamLogResponse{
		Success: true,
		Message: fmt.Sprintf("Received %d logs", count),
	})
}

func (s *LogCollectorServer) SendLog(ctx context.Context, entry *proto.LogEntry) (*proto.StreamLogResponse, error) {
	if !s.rateLimiter.Allow() {
		return nil, status.Errorf(codes.ResourceExhausted, "rate limit exceeded")
	}

	s.addToBatch(entry)
	atomic.AddUint64(&s.metrics.ReceivedCount, 1)
	atomic.AddUint64(&s.metrics.ProcessedCount, 1)

	return &proto.StreamLogResponse{
		Success: true,
		Message: "Log received",
	}, nil
}

func (s *LogCollectorServer) addToBatch(entry *proto.LogEntry) {
	s.batchMutex.Lock()
	defer s.batchMutex.Unlock()

	s.batch = append(s.batch, entry)

	if len(s.batch) >= s.batchSize {
		batch := s.batch
		s.batch = make([]*proto.LogEntry, 0, s.batchSize)
		go s.flush(batch)
	}
}

func (s *LogCollectorServer) flushLoop() {
	defer s.wg.Done()

	ticker := time.NewTicker(time.Duration(s.flushInterval) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			s.batchMutex.Lock()
			if len(s.batch) > 0 {
				batch := s.batch
				s.batch = make([]*proto.LogEntry, 0, s.batchSize)
				s.flush(batch)
			}
			s.batchMutex.Unlock()
			return
		case <-ticker.C:
			s.batchMutex.Lock()
			if len(s.batch) > 0 {
				batch := s.batch
				s.batch = make([]*proto.LogEntry, 0, s.batchSize)
				go s.flush(batch)
			}
			s.batchMutex.Unlock()
		}
	}
}

func (s *LogCollectorServer) flush(entries []*proto.LogEntry) {
	if len(entries) == 0 {
		return
	}

	logs := make([]map[string]interface{}, 0, len(entries))
	for _, entry := range entries {
		logs = append(logs, convertLogEntry(entry))
	}

	data, err := json.Marshal(logs)
	if err != nil {
		fmt.Printf("Failed to marshal logs: %v\n", err)
		atomic.AddUint64(&s.metrics.FailedCount, uint64(len(entries)))
		return
	}

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		select {
		case <-s.stopChan:
			return
		default:
		}

		err := s.sendToStorage(data)
		if err == nil {
			return
		}

		lastErr = err
		backoff := time.Duration(100*(1<<attempt)) * time.Millisecond
		if backoff > 2*time.Second {
			backoff = 2 * time.Second
		}
		time.Sleep(backoff)
	}

	fmt.Printf("Failed to send %d logs to storage after retries: %v\n", len(entries), lastErr)
	atomic.AddUint64(&s.metrics.FailedCount, uint64(len(entries)))
	atomic.AddUint64(&s.metrics.DroppedCount, uint64(len(entries)))
}

func (s *LogCollectorServer) sendToStorage(data []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(s.cfg.HTTPClientTimeoutSec)*time.Second)
	defer cancel()

	url := fmt.Sprintf("http://%s/api/v1/logs/batch", s.storageAddr)
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connection", "keep-alive")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("storage returned status: %d", resp.StatusCode)
	}

	return nil
}

func (s *LogCollectorServer) monitorLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			return
		case <-ticker.C:
			fmt.Printf("Collector metrics - Received: %d, Processed: %d, Failed: %d, Dropped: %d, ActiveStreams: %d, TotalStreams: %d\n",
				atomic.LoadUint64(&s.metrics.ReceivedCount),
				atomic.LoadUint64(&s.metrics.ProcessedCount),
				atomic.LoadUint64(&s.metrics.FailedCount),
				atomic.LoadUint64(&s.metrics.DroppedCount),
				atomic.LoadInt32(&s.metrics.ActiveStreams),
				atomic.LoadUint64(&s.metrics.TotalStreams),
			)
		}
	}
}

func (s *LogCollectorServer) Stop() {
	close(s.stopChan)
	s.wg.Wait()
	if s.transport != nil {
		s.transport.CloseIdleConnections()
	}
}

func (s *LogCollectorServer) GetMetrics() CollectorMetrics {
	return CollectorMetrics{
		ReceivedCount:  atomic.LoadUint64(&s.metrics.ReceivedCount),
		ProcessedCount: atomic.LoadUint64(&s.metrics.ProcessedCount),
		FailedCount:    atomic.LoadUint64(&s.metrics.FailedCount),
		DroppedCount:   atomic.LoadUint64(&s.metrics.DroppedCount),
		ActiveStreams:  atomic.LoadInt32(&s.metrics.ActiveStreams),
		TotalStreams:   atomic.LoadUint64(&s.metrics.TotalStreams),
	}
}

func (s *LogCollectorServer) GRPCServerOptions() []grpc.ServerOption {
	kep := keepalive.EnforcementPolicy{
		MinTime:             30 * time.Second,
		PermitWithoutStream: true,
	}

	kasp := keepalive.ServerParameters{
		MaxConnectionIdle:     time.Duration(s.cfg.MaxConnectionIdleSec) * time.Second,
		MaxConnectionAge:      time.Duration(s.cfg.MaxConnectionAgeSec) * time.Second,
		MaxConnectionAgeGrace: 60 * time.Second,
		Time:                  2 * time.Hour,
		Timeout:               20 * time.Second,
	}

	return []grpc.ServerOption{
		grpc.KeepaliveEnforcementPolicy(kep),
		grpc.KeepaliveParams(kasp),
		grpc.MaxRecvMsgSize(s.cfg.MaxMessageSize),
		grpc.MaxSendMsgSize(s.cfg.MaxMessageSize),
		grpc.InitialWindowSize(s.cfg.InitialWindowSize),
		grpc.InitialConnWindowSize(s.cfg.InitialConnWindowSize),
		grpc.MaxConcurrentStreams(uint32(s.cfg.MaxConcurrentStreams)),
		grpc.NumStreamWorkers(uint32(s.cfg.MaxConcurrentStreams / 10)),
	}
}

func convertLogEntry(entry *proto.LogEntry) map[string]interface{} {
	return map[string]interface{}{
		"trace_id":     entry.TraceId,
		"span_id":      entry.SpanId,
		"service_name": entry.ServiceName,
		"host_name":    entry.HostName,
		"level":        entry.Level.String(),
		"message":      entry.Message,
		"timestamp":    entry.Timestamp,
		"file":         entry.File,
		"line":         entry.Line,
		"metadata":     entry.Metadata,
	}
}
