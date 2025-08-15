package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	kaf "example.com/go-kafka-demo/internal/kafka"
)

type Order struct {
	ID      string  `json:"id"`
	UserID  string  `json:"user_id"`
	Amount  float64 `json:"amount"`
	Created string  `json:"created"`
}

func main() {
	brokers := []string{"localhost:9092"}
	topic := "orders"
	p := kaf.NewProducer(brokers, topic)
	defer p.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// graceful shutdown
	go func() {
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
		<-c
		cancel()
	}()

	rand.Seed(time.Now().UnixNano())
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("user-%d", rand.Intn(10)) // 10 users → hotkeys; preserves per-user order
		o := Order{
			ID:      fmt.Sprintf("order-%d", i),
			UserID:  key,
			Amount:  100 + rand.Float64()*500,
			Created: time.Now().Format(time.RFC3339),
		}
		b, _ := json.Marshal(o)
		if err := p.Publish(ctx, key, b, map[string]string{"source": "demo"}); err != nil {
			fmt.Println("publish error:", err)
			break
		}
		fmt.Printf("producer published: id=%s key=%s amount=%.2f\n", o.ID, key, o.Amount)
		// This select statement is used to either:
		// 1. Exit the loop early if the context is cancelled (e.g., on shutdown signal), or
		// 2. Pause for 5 milliseconds before sending the next message.
		// If ctx.Done() is closed (context cancelled), the function returns immediately.
		// Otherwise, after 5ms, the loop continues to send the next message.
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Millisecond):
		}
	}
}
