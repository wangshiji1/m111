package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/hpcloud/tail"
	"distributed-log-tracing/pkg/masker"
	"distributed-log-tracing/pkg/model"
	"distributed-log-tracing/proto"
)

type Tailer struct {
	logChan     chan<- *proto.LogEntry
	serviceName string
	hostName    string
	masker      *masker.Masker
}

func NewTailer(logChan chan<- *proto.LogEntry, serviceName string, m *masker.Masker) *Tailer {
	hostName, _ := os.Hostname()
	return &Tailer{
		logChan:     logChan,
		serviceName: serviceName,
		hostName:    hostName,
		masker:      m,
	}
}

func (t *Tailer) TailFile(path string) error {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("failed to get absolute path: %w", err)
	}

	dir := filepath.Dir(absPath)
	pattern := filepath.Base(absPath)

	matches, err := filepath.Glob(absPath)
	if err != nil {
		return fmt.Errorf("failed to glob files: %w", err)
	}

	for _, file := range matches {
		go t.tailSingleFile(file)
	}

	go t.watchNewFiles(dir, pattern)
	return nil
}

func (t *Tailer) tailSingleFile(path string) {
	fmt.Printf("Starting to tail file: %s\n", path)

	config := tail.Config{
		Follow:    true,
		ReOpen:    true,
		MustExist: false,
		Poll:      true,
	}

	tailer, err := tail.TailFile(path, config)
	if err != nil {
		fmt.Printf("Failed to tail file %s: %v\n", path, err)
		return
	}

	for line := range tailer.Lines {
		if line.Err != nil {
			fmt.Printf("Error reading line: %v\n", line.Err)
			continue
		}
		entry := t.parseLine(line.Text)
		if entry != nil {
			t.logChan <- entry
		}
	}
}

func (t *Tailer) watchNewFiles(dir string, pattern string) {
	seen := make(map[string]bool)

	for {
		matches, _ := filepath.Glob(filepath.Join(dir, pattern))
		for _, file := range matches {
			if !seen[file] {
				seen[file] = true
				go t.tailSingleFile(file)
			}
		}
		time.Sleep(5 * time.Second)
	}
}

func (t *Tailer) parseLine(line string) *proto.LogEntry {
	var entry *proto.LogEntry

	entry = t.parseJSONLog(line)
	if entry != nil {
		return entry
	}

	entry = t.parseTextLog(line)
	if entry != nil {
		return entry
	}

	return nil
}

func (t *Tailer) parseJSONLog(line string) *proto.LogEntry {
	var msg map[string]interface{}
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		return nil
	}

	entry := &proto.LogEntry{
		ServiceName: t.serviceName,
		HostName:    t.hostName,
		Timestamp:   time.Now().UnixNano() / int64(time.Millisecond),
	}

	if v, ok := msg["trace_id"].(string); ok {
		entry.TraceId = v
	}
	if v, ok := msg["span_id"].(string); ok {
		entry.SpanId = v
	}
	if v, ok := msg["service"].(string); ok {
		entry.ServiceName = v
	}
	if v, ok := msg["message"].(string); ok {
		entry.Message = t.maskText(v)
	}
	if v, ok := msg["level"].(string); ok {
		entry.Level = t.levelToProto(model.ParseLogLevel(v))
	}
	if v, ok := msg["file"].(string); ok {
		entry.File = v
	}
	if v, ok := msg["line"].(float64); ok {
		entry.Line = int32(v)
	}

	entry.Metadata = make(map[string]string)
	for k, v := range msg {
		if k != "trace_id" && k != "span_id" && k != "service" && k != "message" && k != "level" && k != "file" && k != "line" {
			entry.Metadata[k] = t.maskText(fmt.Sprintf("%v", v))
		}
	}

	return entry
}

func (t *Tailer) parseTextLog(line string) *proto.LogEntry {
	if len(strings.TrimSpace(line)) == 0 {
		return nil
	}

	traceIDRegex := regexp.MustCompile(`trace_id=["']?([\w-]+)["']?`)
	spanIDRegex := regexp.MustCompile(`span_id=["']?([\w-]+)["']?`)
	levelRegex := regexp.MustCompile(`\b(DEBUG|INFO|WARN|WARNING|ERROR|FATAL)\b`)

	entry := &proto.LogEntry{
		ServiceName: t.serviceName,
		HostName:    t.hostName,
		Message:     t.maskText(line),
		Timestamp:   time.Now().UnixNano() / int64(time.Millisecond),
		Level:       proto.LogLevel_INFO,
	}

	if match := traceIDRegex.FindStringSubmatch(line); len(match) > 1 {
		entry.TraceId = match[1]
	}
	if match := spanIDRegex.FindStringSubmatch(line); len(match) > 1 {
		entry.SpanId = match[1]
	}
	if match := levelRegex.FindStringSubmatch(line); len(match) > 1 {
		entry.Level = t.levelToProto(model.ParseLogLevel(match[1]))
	}

	return entry
}

func (t *Tailer) maskText(text string) string {
	if t.masker == nil {
		return text
	}
	return t.masker.Mask(text)
}

func (t *Tailer) GetMaskerMetrics() *masker.MaskerMetrics {
	if t.masker == nil {
		return nil
	}
	return t.masker.GetMetrics()
}

func (t *Tailer) levelToProto(level model.LogLevel) proto.LogLevel {
	switch level {
	case model.LevelDebug:
		return proto.LogLevel_DEBUG
	case model.LevelInfo:
		return proto.LogLevel_INFO
	case model.LevelWarn:
		return proto.LogLevel_WARN
	case model.LevelError:
		return proto.LogLevel_ERROR
	case model.LevelFatal:
		return proto.LogLevel_FATAL
	default:
		return proto.LogLevel_INFO
	}
}
