package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/SoulStalker/kafkaconsumer"
	"github.com/SoulStalker/kafkaconsumer/example/internal/config"
)

// MessageEvent — твоё доменное событие. Consumer типизирован под него.
type MessageEvent struct {
	ChatID  int             `json:"chat_id"`
	Command string          `json:"command"`
	Content json.RawMessage `json:"content"`
}

type TotalContent struct {
	SumByChecks float64 `json:"sum_by_checks"`
	ChecksCount int     `json:"checks_count"`
	State       string  `json:"state"`
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg := config.MustLoad("example/config/prod.yml")

	c, err := kafkaconsumer.New[MessageEvent](
		kafkaconsumer.WithBrokers(cfg.Kafka.Brokers...),
		kafkaconsumer.WithTopic(cfg.Kafka.Topic),
		kafkaconsumer.WithGroupID(cfg.Kafka.GroupId),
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
			slog.String("chat_id", strconv.Itoa(msg.ChatID)),
			slog.String("command", msg.Command),
		)
		switch msg.Command {
		case "TOTAL":
			var content TotalContent
			if err := json.Unmarshal(msg.Content, &content); err != nil {
				return err
			}
			fmt.Printf("[chat_id=%d] TOTAL: сумма=%.2f, чеков=%d, состояние=%s\n",
				msg.ChatID, content.SumByChecks, content.ChecksCount, content.State)
		case "UNCLOSED":
			var content map[string][]int
			if err := json.Unmarshal(msg.Content, &content); err != nil {
				return err
			}
			fmt.Printf("[chat_id=%d] UNCLOSED: %d позиций\n", msg.ChatID, len(content))
		default:
			logger.Warn("unknown command", slog.String("command", msg.Command))
		}
		return nil
	}

	if err := c.Consume(ctx, handler); err != nil {
		logger.Error("consumer exited with error", slog.Any("err", err))
		os.Exit(1)
	}
}
