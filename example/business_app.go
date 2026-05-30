package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
)

type LogEntry struct {
	TraceID string                 `json:"trace_id"`
	SpanID  string                 `json:"span_id"`
	Service string                 `json:"service"`
	Level   string                 `json:"level"`
	Message string                 `json:"message"`
	File    string                 `json:"file"`
	Line    int                    `json:"line"`
	Extra   map[string]interface{} `json:"extra,omitempty"`
}

var logFile *os.File
var mu sync.Mutex

func init() {
	logDir := "./logs"
	if err := os.MkdirAll(logDir, 0755); err != nil {
		panic(err)
	}

	var err error
	logFile, err = os.OpenFile(filepath.Join(logDir, "app.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		panic(err)
	}
}

func log(level, message, traceID, spanID string, extra map[string]interface{}) {
	entry := LogEntry{
		TraceID: traceID,
		SpanID:  spanID,
		Service: "business-service",
		Level:   level,
		Message: message,
		File:    "business_app.go",
		Line:    42,
		Extra:   extra,
	}

	data, _ := json.Marshal(entry)
	mu.Lock()
	logFile.Write(append(data, '\n'))
	mu.Unlock()
}

func simulateUserRequest(traceID string) {
	spanID := uuid.New().String()[:8]

	log("INFO", fmt.Sprintf("Received user request, trace_id=%s", traceID), traceID, spanID, map[string]interface{}{
		"user_id":   fmt.Sprintf("user_%d", time.Now().Unix()%1000),
		"user_agent": "Mozilla/5.0",
		"ip":        "192.168.1.100",
	})

	time.Sleep(50 * time.Millisecond)

	dbSpanID := uuid.New().String()[:8]
	log("DEBUG", "Querying database for user info", traceID, dbSpanID, map[string]interface{}{
		"db":      "mysql",
		"query":   "SELECT * FROM users WHERE id = ?",
		"latency": "23ms",
	})

	time.Sleep(30 * time.Millisecond)

	cacheSpanID := uuid.New().String()[:8]
	log("INFO", "Cache hit for user profile", traceID, cacheSpanID, map[string]interface{}{
		"cache": "redis",
		"key":   fmt.Sprintf("user:profile:%s", traceID[:8]),
		"ttl":   "3600s",
	})

	time.Sleep(20 * time.Millisecond)

	if time.Now().Unix()%5 == 0 {
		errSpanID := uuid.New().String()[:8]
		log("ERROR", "Failed to process payment", traceID, errSpanID, map[string]interface{}{
			"error":    "insufficient balance",
			"order_id": fmt.Sprintf("ORD_%d", time.Now().UnixNano()),
			"amount":   99.99,
		})
	} else {
		successSpanID := uuid.New().String()[:8]
		log("INFO", "Request processed successfully", traceID, successSpanID, map[string]interface{}{
			"status":     "success",
			"total_time": fmt.Sprintf("%dms", 100+time.Now().Unix()%50),
		})
	}
}

func main() {
	fmt.Println("Business service started, generating logs...")
	fmt.Println("Log file: ./logs/app.log")
	fmt.Println("Press Ctrl+C to stop")

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		var wg sync.WaitGroup
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				traceID := uuid.New().String()
				simulateUserRequest(traceID)
			}()
		}
		wg.Wait()
	}
}
