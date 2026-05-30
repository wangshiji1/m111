package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"distributed-log-tracing/pkg/config"
	"distributed-log-tracing/proto"
)

type SenderMetrics struct {
	SentCount      uint64
	FailedCount    uint64
	RetryCount     uint64
	DroppedCount   uint64
	OverflowCount  uint64
}

type CircuitBreaker struct {
	mu               sync.RWMutex
	failures         uint32
	maxFailures      uint32
	state            int32
	openUntil        time.Time
	retryTimeout     time.Duration
	halfOpenMaxCalls uint32
	halfOpenCalls    uint32
}

const (
	circuitClosed   = 0
	circuitOpen     = 1
	circuitHalfOpen = 2
)

func NewCircuitBreaker(maxFailures uint32, retryTimeout time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		maxFailures:      maxFailures,
		retryTimeout:     retryTimeout,
		halfOpenMaxCalls: 5,
	}
}

func (cb *CircuitBreaker) Allow() bool {
	cb.mu.RLock()
	state := atomic.LoadInt32(&cb.state)
	cb.mu.RUnlock()

	switch state {
	case circuitClosed:
		return true
	case circuitOpen:
		if time.Now().After(cb.openUntil) {
			cb.mu.Lock()
			if atomic.LoadInt32(&cb.state) == circuitOpen && time.Now().After(cb.openUntil) {
				atomic.StoreInt32(&cb.state, circuitHalfOpen)
				cb.halfOpenCalls = 0
				cb.mu.Unlock()
				return true
			}
			cb.mu.Unlock()
			return false
		}
		return false
	case circuitHalfOpen:
		cb.mu.Lock()
		defer cb.mu.Unlock()
		if cb.halfOpenCalls < cb.halfOpenMaxCalls {
			cb.halfOpenCalls++
			return true
		}
		return false
	}
	return false
}

func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.failures = 0
	if atomic.LoadInt32(&cb.state) != circuitClosed {
		atomic.StoreInt32(&cb.state, circuitClosed)
		cb.halfOpenCalls = 0
	}
}

func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.failures++
	if cb.failures >= cb.maxFailures {
		atomic.StoreInt32(&cb.state, circuitOpen)
		cb.openUntil = time.Now().Add(cb.retryTimeout)
		cb.halfOpenCalls = 0
	}
}

func (cb *CircuitBreaker) State() string {
	state := atomic.LoadInt32(&cb.state)
	switch state {
	case circuitClosed:
		return "CLOSED"
	case circuitOpen:
		return "OPEN"
	case circuitHalfOpen:
		return "HALF_OPEN"
	default:
		return "UNKNOWN"
	}
}

type Sender struct {
	cfg           *config.SidecarConfig
	logChan       <-chan *proto.LogEntry
	client        proto.LogCollectorClient
	conn          *grpc.ClientConn
	connMutex     sync.RWMutex
	metrics       SenderMetrics
	circuitBreaker *CircuitBreaker
	dlqChan       chan *proto.LogEntry
	wg            sync.WaitGroup
	stopChan      chan struct{}
	lastReconnect time.Time
}

func NewSender(cfg *config.SidecarConfig, logChan <-chan *proto.LogEntry) *Sender {
	s := &Sender{
		cfg:            cfg,
		logChan:        logChan,
		circuitBreaker: NewCircuitBreaker(10, 30*time.Second),
		dlqChan:        make(chan *proto.LogEntry, 10000),
		stopChan:       make(chan struct{}),
	}
	return s
}

func (s *Sender) Start() error {
	if err := s.connect(); err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}

	s.wg.Add(2)
	go s.sendLoop()
	go s.dlqLoop()
	go s.monitorLoop()

	return nil
}

func (s *Sender) connect() error {
	s.connMutex.Lock()
	defer s.connMutex.Unlock()

	if s.conn != nil {
		s.conn.Close()
	}

	kacp := keepalive.ClientParameters{
		Time:                time.Duration(s.cfg.KeepaliveTimeSec) * time.Second,
		Timeout:             time.Duration(s.cfg.KeepaliveTimeoutSec) * time.Second,
		PermitWithoutStream: true,
	}

	conn, err := grpc.Dial(
		s.cfg.CollectorAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(kacp),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(s.cfg.MaxMessageSize),
			grpc.MaxCallSendMsgSize(s.cfg.MaxMessageSize),
		),
		grpc.WithInitialWindowSize(1024*1024),
		grpc.WithInitialConnWindowSize(2*1024*1024),
		grpc.WithBlock(),
		grpc.WithTimeout(10*time.Second),
	)
	if err != nil {
		return fmt.Errorf("failed to dial collector: %w", err)
	}

	s.conn = conn
	s.client = proto.NewLogCollectorClient(conn)
	s.lastReconnect = time.Now()
	fmt.Println("Connected to collector successfully")
	return nil
}

func (s *Sender) ensureConnected() error {
	s.connMutex.RLock()
	conn := s.conn
	s.connMutex.RUnlock()

	if conn == nil {
		return s.connect()
	}

	if conn.GetState() != 2 && conn.GetState() != 1 {
		if time.Since(s.lastReconnect) > 5*time.Second {
			return s.connect()
		}
	}
	return nil
}

func (s *Sender) sendLoop() {
	defer s.wg.Done()

	batch := make([]*proto.LogEntry, 0, s.cfg.BatchSize)
	ticker := time.NewTicker(time.Duration(s.cfg.FlushInterval) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			if len(batch) > 0 {
				s.sendWithRetry(batch)
			}
			return
		case entry, ok := <-s.logChan:
			if !ok {
				if len(batch) > 0 {
					s.sendWithRetry(batch)
				}
				return
			}

			if !s.circuitBreaker.Allow() {
				select {
				case s.dlqChan <- entry:
					atomic.AddUint64(&s.metrics.DroppedCount, 1)
				default:
					atomic.AddUint64(&s.metrics.OverflowCount, 1)
				}
				continue
			}

			batch = append(batch, entry)
			if len(batch) >= s.cfg.BatchSize {
				s.sendWithRetry(batch)
				batch = batch[:0]
			}
		case <-ticker.C:
			if len(batch) > 0 {
				s.sendWithRetry(batch)
				batch = batch[:0]
			}
		}
	}
}

func (s *Sender) sendWithRetry(entries []*proto.LogEntry) {
	if len(entries) == 0 {
		return
	}

	chunks := s.splitBatch(entries)
	for _, chunk := range chunks {
		s.sendChunkWithRetry(chunk)
	}
}

func (s *Sender) splitBatch(entries []*proto.LogEntry) [][]*proto.LogEntry {
	if len(entries) == 0 {
		return nil
	}

	var chunks [][]*proto.LogEntry
	currentChunk := make([]*proto.LogEntry, 0)
	currentSize := 0

	for _, entry := range entries {
		entrySize := estimateSize(entry)

		if currentSize+entrySize > s.cfg.MaxMessageSize/2 || len(currentChunk) >= s.cfg.BatchSize {
			if len(currentChunk) > 0 {
				chunks = append(chunks, currentChunk)
			}
			currentChunk = make([]*proto.LogEntry, 0)
			currentSize = 0
		}

		currentChunk = append(currentChunk, entry)
		currentSize += entrySize
	}

	if len(currentChunk) > 0 {
		chunks = append(chunks, currentChunk)
	}

	return chunks
}

func estimateSize(entry *proto.LogEntry) int {
	size := len(entry.TraceId) + len(entry.SpanId) + len(entry.ServiceName) +
		len(entry.HostName) + len(entry.Message) + len(entry.File) + 24
	for k, v := range entry.Metadata {
		size += len(k) + len(v)
	}
	return size
}

func (s *Sender) sendChunkWithRetry(entries []*proto.LogEntry) {
	var lastErr error

	for attempt := 0; attempt < s.cfg.MaxRetries; attempt++ {
		if err := s.ensureConnected(); err != nil {
			lastErr = err
			s.sleep(attempt)
			continue
		}

		if !s.circuitBreaker.Allow() {
			lastErr = fmt.Errorf("circuit breaker open")
			break
		}

		err := s.sendChunk(entries)
		if err == nil {
			s.circuitBreaker.RecordSuccess()
			atomic.AddUint64(&s.metrics.SentCount, uint64(len(entries)))
			return
		}

		lastErr = err
		s.circuitBreaker.RecordFailure()
		atomic.AddUint64(&s.metrics.RetryCount, 1)

		st, ok := status.FromError(err)
		if ok {
			switch st.Code() {
			case codes.ResourceExhausted:
				fmt.Printf("Resource exhausted, backing off longer: %v\n", err)
				time.Sleep(2 * time.Second)
			case codes.Unavailable, codes.DeadlineExceeded:
				fmt.Printf("Server unavailable, retrying: %v\n", err)
			case codes.InvalidArgument:
				fmt.Printf("Invalid argument, dropping batch: %v\n", err)
				break
			}
		}

		s.sleep(attempt)
	}

	fmt.Printf("Failed to send %d entries after %d attempts: %v\n", len(entries), s.cfg.MaxRetries, lastErr)
	atomic.AddUint64(&s.metrics.FailedCount, uint64(len(entries)))

	for _, entry := range entries {
		select {
		case s.dlqChan <- entry:
		default:
			atomic.AddUint64(&s.metrics.OverflowCount, 1)
		}
	}
}

func (s *Sender) sendChunk(entries []*proto.LogEntry) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	s.connMutex.RLock()
	client := s.client
	s.connMutex.RUnlock()

	if client == nil {
		return fmt.Errorf("client not connected")
	}

	stream, err := client.StreamLogs(ctx)
	if err != nil {
		return fmt.Errorf("failed to create stream: %w", err)
	}

	for _, entry := range entries {
		if err := stream.Send(&proto.StreamLogRequest{Entry: entry}); err != nil {
			stream.CloseSend()
			return fmt.Errorf("failed to send entry: %w", err)
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		return fmt.Errorf("failed to close stream: %w", err)
	}

	if !resp.Success {
		return fmt.Errorf("server error: %s", resp.Message)
	}

	return nil
}

func (s *Sender) sleep(attempt int) {
	backoff := time.Duration(s.cfg.InitialBackoffMs) * time.Millisecond
	for i := 0; i < attempt; i++ {
		backoff *= 2
		if backoff > time.Duration(s.cfg.MaxBackoffMs)*time.Millisecond {
			backoff = time.Duration(s.cfg.MaxBackoffMs) * time.Millisecond
			break
		}
	}

	jitter := time.Duration(rand.Int63n(int64(backoff / 2)))
	time.Sleep(backoff + jitter)
}

func (s *Sender) dlqLoop() {
	defer s.wg.Done()

	retryTicker := time.NewTicker(10 * time.Second)
	defer retryTicker.Stop()

	dlqBatch := make([]*proto.LogEntry, 0, s.cfg.BatchSize)

	for {
		select {
		case <-s.stopChan:
			return
		case entry := <-s.dlqChan:
			dlqBatch = append(dlqBatch, entry)
			if len(dlqBatch) >= s.cfg.BatchSize {
				s.retryDLQ(dlqBatch)
				dlqBatch = dlqBatch[:0]
			}
		case <-retryTicker.C:
			if len(dlqBatch) > 0 && s.circuitBreaker.Allow() {
				s.retryDLQ(dlqBatch)
				dlqBatch = dlqBatch[:0]
			}
		}
	}
}

func (s *Sender) retryDLQ(entries []*proto.LogEntry) {
	if len(entries) == 0 {
		return
	}

	go func() {
		if s.circuitBreaker.Allow() {
			s.sendChunkWithRetry(entries)
		} else {
			for _, entry := range entries {
				select {
				case s.dlqChan <- entry:
				default:
					atomic.AddUint64(&s.metrics.OverflowCount, 1)
				}
			}
		}
	}()
}

func (s *Sender) monitorLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			return
		case <-ticker.C:
			fmt.Printf("Sender metrics - Sent: %d, Failed: %d, Retries: %d, Dropped: %d, Overflow: %d, Circuit: %s\n",
				atomic.LoadUint64(&s.metrics.SentCount),
				atomic.LoadUint64(&s.metrics.FailedCount),
				atomic.LoadUint64(&s.metrics.RetryCount),
				atomic.LoadUint64(&s.metrics.DroppedCount),
				atomic.LoadUint64(&s.metrics.OverflowCount),
				s.circuitBreaker.State(),
			)
		}
	}
}

func (s *Sender) Stop() {
	close(s.stopChan)
	s.wg.Wait()

	s.connMutex.Lock()
	if s.conn != nil {
		s.conn.Close()
	}
	s.connMutex.Unlock()
}

func (s *Sender) GetMetrics() SenderMetrics {
	return SenderMetrics{
		SentCount:     atomic.LoadUint64(&s.metrics.SentCount),
		FailedCount:   atomic.LoadUint64(&s.metrics.FailedCount),
		RetryCount:    atomic.LoadUint64(&s.metrics.RetryCount),
		DroppedCount:  atomic.LoadUint64(&s.metrics.DroppedCount),
		OverflowCount: atomic.LoadUint64(&s.metrics.OverflowCount),
	}
}
