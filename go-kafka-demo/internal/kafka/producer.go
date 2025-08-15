package kafka

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"
)

type Producer struct {
	w *kafka.Writer
}

func NewProducer(brokers []string, topic string) *Producer {
	return &Producer{w: &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{}, // key-based partitioning
		RequiredAcks: kafka.RequireAll,
		// Batching/tuning for learning; tweak in prod
		BatchTimeout: 10 * time.Millisecond,
		BatchSize:    100,
		Async:        false, // sync publish for simpler error handling
	}}
}

func (p *Producer) Close() error { return p.w.Close() }

func (p *Producer) Publish(ctx context.Context, key string, value []byte, headers map[string]string) error {
	var kh []kafka.Header
	for k, v := range headers {
		kh = append(kh, kafka.Header{Key: k, Value: []byte(v)})
	}
	msg := kafka.Message{
		Key:     []byte(key),
		Value:   value,
		Time:    time.Now(),
		Headers: kh,
	}
	return p.w.WriteMessages(ctx, msg)
}
