package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	kaf "example.com/go-kafka-demo/internal/kafka"
	"example.com/go-kafka-demo/internal/processing"
)

func main() {
	brokers := []string{"localhost:9092"}
	topic := "orders"
	groupID := "order-workers"
	dlqTopic := "orders-dlq"

	// Create Kafka consumer
	consumer := kaf.NewConsumer(brokers, groupID, topic, 0, 4, dlqTopic) // 4 workers
	defer consumer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signals
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\nShutting down worker...")
		cancel()
	}()

	// Run consumer
	err := consumer.Run(ctx, func(msg []byte) error {
		// Here we call your business logic
		return processing.HandleOrder(msg)
	})
	if err != nil {
		fmt.Println("Consumer stopped with error:", err)
	} else {
		fmt.Println("Consumer stopped gracefully.")
	}
}
