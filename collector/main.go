package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"
	"distributed-log-tracing/pkg/config"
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

	collectorServer := NewLogCollectorServer(cfg)
	grpcServer := grpc.NewServer(collectorServer.GRPCServerOptions()...)
	proto.RegisterLogCollectorServer(grpcServer, collectorServer)

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.Collector.GRPCPort))
	if err != nil {
		fmt.Printf("Failed to listen: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Log collector started successfully")
	fmt.Printf("gRPC port: %d\n", cfg.Collector.GRPCPort)
	fmt.Printf("Storage address: %s\n", cfg.Collector.StorageAddr)
	fmt.Printf("Max concurrent streams: %d\n", cfg.Collector.MaxConcurrentStreams)
	fmt.Printf("Max message size: %d bytes\n", cfg.Collector.MaxMessageSize)
	fmt.Println("Press Ctrl+C to stop")

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			fmt.Printf("Failed to serve: %v\n", err)
			os.Exit(1)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	fmt.Println("\nShutting down...")
	grpcServer.GracefulStop()
	collectorServer.Stop()

	metrics := collectorServer.GetMetrics()
	fmt.Printf("Final metrics - Received: %d, Processed: %d, Failed: %d, Dropped: %d, TotalStreams: %d\n",
		metrics.ReceivedCount, metrics.ProcessedCount, metrics.FailedCount, metrics.DroppedCount, metrics.TotalStreams)

	fmt.Println("Collector stopped")
}
