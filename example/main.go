package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/SoulStalker/kafkaconsumer"
)

// OrderEvent — твоё доменное событие. Consumer типизирован под него.
type OrderEvent struct {
	ID     string `json:"id"`
	UserID string `json:"user_id"`
	Amount int64  `json:"amount"`
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	c, err := kafkaconsumer.New[OrderEvent](
		kafkaconsumer.WithBrokers("localhost:9092"),
		kafkaconsumer.WithTopic("orders"),
		kafkaconsumer.WithGroupID("order-processor"),
		kafkaconsumer.WithLogger(logger),
		kafkaconsumer.WithRetryBackoff(5*time.Second),
	)
	if err != nil {
		logger.Error("init consumer", slog.Any("err", err))
		os.Exit(1)
	}
	defer c.Close()

	ctx, stop := signal.NotifyContext(context.Background(),
		syscall.SIGINT, syscall.SIGTERM,
	)
	defer stop()

	// Хендлер — чистая бизнес-логика, без Kafka-деталей
	handler := func(ctx context.Context, order OrderEvent) error {
		logger.Info("processing order",
			slog.String("id", order.ID),
			slog.Int64("amount", order.Amount),
		)
		// ... вызов сервисов
		return nil
	}

	if err := c.Consume(ctx, handler); err != nil {
		logger.Error("consumer exited with error", slog.Any("err", err))
		os.Exit(1)
	}
}
