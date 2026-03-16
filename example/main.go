package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/SoulStalker/kafkaconsumer"
	"github.com/SoulStalker/kafkaconsumer/example/internal/config"
)

// MessageEvent — твоё доменное событие. Consumer типизирован под него.
type MessageEvent struct {
	ChatID  string `json:"chat_id"`
	Command string `json:"command"`
	Content []byte `json:"content"`
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg := config.MustLoad("example/config/prod.yml")

	c, err := kafkaconsumer.New[MessageEvent](
		kafkaconsumer.WithBrokers(cfg.Kafka.Brokers...),
		kafkaconsumer.WithTopic(cfg.Kafka.Topic),
		kafkaconsumer.WithGroupID("csi_service"),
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
	handler := func(ctx context.Context, msg MessageEvent) error {
		logger.Info("processing message",
			slog.String("chat_id", msg.ChatID),
			slog.String("command", msg.Command),
			slog.String("content", string(msg.Content)),
		)
		// ... вызов сервисов
		return nil
	}

	if err := c.Consume(ctx, handler); err != nil {
		logger.Error("consumer exited with error", slog.Any("err", err))
		os.Exit(1)
	}
}
