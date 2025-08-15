package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

type HandlerFunc func([]byte) error

type Consumer struct {
	reader   *kafka.Reader
	workers  int
	retryMax int
	dlq      *Producer // reuse Producer for DLQ
}

func NewConsumer(brokers []string, groupID, topic string, partitions int, workers int, dlqTopic string) *Consumer {
	c := &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			GroupID:        groupID,
			Topic:          topic,
			MinBytes:       1,
			MaxBytes:       10e6,
			CommitInterval: 0, // manual commit
		}),
		workers:  workers,
		retryMax: 5,
	}
	if dlqTopic != "" {
		c.dlq = NewProducer(brokers, dlqTopic)
	}
	return c
}

func (c *Consumer) Close() error {
	if c.dlq != nil {
		_ = c.dlq.Close()
	}
	return c.reader.Close()
}

func (c *Consumer) Run(ctx context.Context, handler HandlerFunc) error {
	jobs := make(chan kafka.Message, 1000)
	done := make(chan struct{})

	// worker pool
	for i := 0; i < c.workers; i++ {
		go func(id int) {
			for msg := range jobs {
				if err := c.processWithRetry(ctx, handler, msg); err != nil {
					fmt.Printf("worker %d: final failure for key=%s err=%v\n", id, string(msg.Key), err)
				}
			}
		}(i)
	}

	go func() {
		defer close(done)
		for {
			m, err := c.reader.FetchMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				fmt.Println("fetch error:", err)
				continue
			}
			jobs <- m
		}
	}()

	<-ctx.Done()
	close(jobs)
	<-done
	return nil
}

func (c *Consumer) processWithRetry(ctx context.Context, handler HandlerFunc, msg kafka.Message) error {
	var attempt int
	backoff := 10 * time.Millisecond
	for {
		attempt++
		err := handler(msg.Value)
		if err == nil {
			// commit only after success (at-least-once)
			if err := c.reader.CommitMessages(ctx, msg); err != nil {
				fmt.Println("commit error:", err)
			}
			return nil
		}
		if attempt >= c.retryMax {
			// send to DLQ with headers preserving metadata
			if c.dlq != nil {
				_ = c.dlq.Publish(ctx, string(msg.Key), msg.Value, map[string]string{
					"original-topic":  c.reader.Config().Topic,
					"original-part":   fmt.Sprintf("%d", msg.Partition),
					"original-offset": fmt.Sprintf("%d", msg.Offset),
					"error":           err.Error(),
				})
			}
			// skip committing the failed message; consumer group will move on only if we commit
			// In practice, you often commit and rely on DLQ for recovery.
			_ = c.reader.CommitMessages(ctx, msg)
			return err
		}
		select {
		case <-time.After(backoff):
			backoff *= 2
			if backoff > 2*time.Second {
				backoff = 2 * time.Second
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
