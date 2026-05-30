package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"distributed-log-tracing/pkg/config"
	"distributed-log-tracing/pkg/masker"
	"distributed-log-tracing/proto"
)

func main() {
	configPath := flag.String("config", "./configs/config.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		fmt.Printf("Failed to load config: %v\n", err)
		os.Exit(1)
	}

	var logMasker *masker.Masker
	if cfg.Sidecar.DataMasking.Enabled {
		logMasker, err = masker.NewMasker(&cfg.Sidecar.DataMasking)
		if err != nil {
			fmt.Printf("Failed to create masker: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("Data masking enabled with %d rules\n", len(logMasker.GetRuleNames()))
		for _, name := range logMasker.GetRuleNames() {
			fmt.Printf("  - %s\n", name)
		}
	}

	logChan := make(chan *proto.LogEntry, cfg.Sidecar.ChannelBufferSize)

	tailer := NewTailer(logChan, cfg.Sidecar.ServiceName, logMasker)
	for _, path := range cfg.Sidecar.LogPaths {
		if err := tailer.TailFile(path); err != nil {
			fmt.Printf("Failed to tail file %s: %v\n", path, err)
		}
	}

	sender := NewSender(&cfg.Sidecar, logChan)
	if err := sender.Start(); err != nil {
		fmt.Printf("Failed to start sender: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Log sidecar started successfully")
	fmt.Printf("Service: %s\n", cfg.Sidecar.ServiceName)
	fmt.Printf("Collector: %s\n", cfg.Sidecar.CollectorAddr)
	fmt.Printf("Max message size: %d bytes\n", cfg.Sidecar.MaxMessageSize)
	fmt.Printf("Max retries: %d\n", cfg.Sidecar.MaxRetries)
	fmt.Println("Press Ctrl+C to stop")

	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			metrics := sender.GetMetrics()
			fmt.Printf("[Sidecar Metrics] Sent: %d, Failed: %d, Retries: %d, Dropped: %d\n",
				metrics.SentCount, metrics.FailedCount, metrics.RetryCount, metrics.DroppedCount)

			if logMasker != nil {
				maskerMetrics := logMasker.GetMetrics()
				fmt.Printf("[Masker Metrics] Processed: %d, Masked: %d\n",
					maskerMetrics.TotalProcessed, maskerMetrics.TotalMasked)
				for name, count := range maskerMetrics.RuleMaskedCount {
					if count > 0 {
						fmt.Printf("  - %s: %d\n", name, count)
					}
				}
			}
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	fmt.Println("\nShutting down...")
	sender.Stop()
	close(logChan)

	metrics := sender.GetMetrics()
	fmt.Printf("Final metrics - Sent: %d, Failed: %d, Retries: %d, Dropped: %d, Overflow: %d\n",
		metrics.SentCount, metrics.FailedCount, metrics.RetryCount, metrics.DroppedCount, metrics.OverflowCount)

	if logMasker != nil {
		maskerMetrics := logMasker.GetMetrics()
		fmt.Printf("Final masker metrics - Processed: %d, Masked: %d\n",
			maskerMetrics.TotalProcessed, maskerMetrics.TotalMasked)
		for name, count := range maskerMetrics.RuleMaskedCount {
			fmt.Printf("  - %s: %d\n", name, count)
		}
	}

	fmt.Println("Sidecar stopped")
}
