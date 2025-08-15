### Kafka/Redpanda producer-consumer demo

This repo contains a minimal producer and worker (consumer) using `segmentio/kafka-go` against a local Redpanda broker.

### Prerequisites

- Docker Desktop (or Docker Engine)
- Go installed

### Start Redpanda

From the repo root `kafkasetup/`:

```bash
docker compose -f docker-compose.redpanda.yml up -d
```

This exposes the Kafka API on `localhost:9092`.

### Run the worker (consumer)

Open a terminal and run from `kafkasetup/go-kafka-demo`:

```bash
cd go-kafka-demo
go run ./cmd/worker
```

Defaults in `cmd/worker/main.go`:

- brokers: `localhost:9092`
- topic: `orders`
- group: `order-workers`
- dlq: `orders-dlq`
- workers: 4

You should see logs similar to:

```text
consumer processed: id=order-0 user=user-3 amount=123.45
```

### Run the producer

In a second terminal, from `kafkasetup/go-kafka-demo`:

```bash
cd go-kafka-demo
go run ./cmd/producer
```

The producer sends ~1000 messages to the `orders` topic and then exits. You should see logs like:

```text
producer published: id=order-0 key=user-3 amount=123.45
```

As messages arrive, the worker will log processing lines. On occasional simulated transient failures, the worker retries internally; repeated failures are sent to the DLQ (`orders-dlq`).

### Stop services

- Stop the worker with Ctrl+C in its terminal
- Tear down Redpanda:

```bash
docker compose -f docker-compose.redpanda.yml down
```

### Troubleshooting

- Connection refused: ensure Redpanda is up: `docker ps` should show the redpanda container running.
- Nothing consumed: start the worker first, then run the producer; verify both point to `localhost:9092` and topic `orders`.
- Topics: Redpanda auto-creates topics on first use by default. If disabled in your environment, create `orders` and `orders-dlq` manually or adjust code.

### Where to change settings

- Producer: `go-kafka-demo/cmd/producer/main.go`
- Worker: `go-kafka-demo/cmd/worker/main.go`


