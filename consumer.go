// Package kafkaconsumer provides a reusable, generic Kafka consumer
// with graceful shutdown, middleware support, and flexible configuration.
//
// Usage:
//
//	c, err := kafkaconsumer.New[MyEvent](
//	    kafkaconsumer.WithBrokers("localhost:9092"),
//	    kafkaconsumer.WithTopic("my-topic"),
//	    kafkaconsumer.WithGroupID("my-service"),
//	)
//	c.Consume(ctx, func(ctx context.Context, msg MyEvent) error {
//	    // handle
//	    return nil
//	})
package kafkaconsumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/IBM/sarama"
)

// Handler is a typed message handler. T — тип вашего доменного события.
type Handler[T any] func(ctx context.Context, msg T) error

// Consumer — универсальный Kafka консьюмер.
type Consumer[T any] struct {
	opts   options
	client sarama.ConsumerGroup
	logger *slog.Logger
}

// New создаёт Consumer с указанными опциями.
func New[T any](opt ...Option) (*Consumer[T], error) {
	o := defaultOptions()
	for _, apply := range opt {
		apply(&o)
	}
	if err := o.validate(); err != nil {
		return nil, fmt.Errorf("kafkaconsumer: invalid config: %w", err)
	}

	cfg := sarama.NewConfig()
	cfg.Version = sarama.V3_6_0_0
	cfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	cfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategyRoundRobin(),
	}
	cfg.Consumer.Return.Errors = true

	// Применяем кастомные sarama-настройки поверх
	if o.saramaConfig != nil {
		cfg = o.saramaConfig
	}

	client, err := sarama.NewConsumerGroup(o.brokers, o.groupID, cfg)
	if err != nil {
		return nil, fmt.Errorf("kafkaconsumer: create group: %w", err)
	}

	return &Consumer[T]{
		opts:   o,
		client: client,
		logger: o.logger,
	}, nil
}

// Consume запускает polling loop. Блокирует до отмены ctx.
// Корректно обрабатывает rebalance и graceful shutdown.
func (c *Consumer[T]) Consume(ctx context.Context, h Handler[T], mw ...Middleware[T]) error {
	handler := &groupHandler[T]{
		handler:    h,
		logger:     c.logger,
		middleware: mw,
	}

	// Drain errors в отдельной горутине
	go func() {
		for err := range c.client.Errors() {
			c.logger.Error("kafka consumer group error", slog.Any("err", err))
		}
	}()

	c.logger.Info("consumer started",
		slog.String("topic", c.opts.topic),
		slog.String("group", c.opts.groupID),
	)

	for {
		// Consume перезапускается после каждого rebalance
		if err := c.client.Consume(ctx, []string{c.opts.topic}, handler); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				c.logger.Info("consumer shutting down gracefully")
				return nil
			}
			// Транзиентная ошибка — ждём и повторяем
			c.logger.Error("consume error, retrying",
				slog.Any("err", err),
				slog.Duration("backoff", c.opts.retryBackoff),
			)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(c.opts.retryBackoff):
			}
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

// Close освобождает ресурсы.
func (c *Consumer[T]) Close() error {
	return c.client.Close()
}

// ── internal sarama handler ──────────────────────────────────────────────────

type groupHandler[T any] struct {
	handler    Handler[T]
	logger     *slog.Logger
	middleware []Middleware[T]
}

func (h *groupHandler[T]) Setup(sess sarama.ConsumerGroupSession) error {
	h.logger.Info("rebalance: setup", slog.Any("claims", sess.Claims()))
	return nil
}

func (h *groupHandler[T]) Cleanup(sess sarama.ConsumerGroupSession) error {
	h.logger.Info("rebalance: cleanup")
	return nil
}

func (h *groupHandler[T]) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	// Оборачиваем хендлер в middleware цепочку (правый — внешний)
	final := buildChain(h.handler, h.middleware)

	for {
		select {
		case <-sess.Context().Done():
			return nil
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			var payload T
			if err := json.Unmarshal(msg.Value, &payload); err != nil {
				h.logger.Error("deserialize error",
					slog.String("topic", msg.Topic),
					slog.Int64("offset", msg.Offset),
					slog.Any("err", err),
				)
				// Коммитим — иначе застрянем на битом сообщении
				sess.MarkMessage(msg, "")
				continue
			}

			ctx := sess.Context()
			if err := final(ctx, payload); err != nil {
				h.logger.Error("handler error",
					slog.String("topic", msg.Topic),
					slog.Int64("offset", msg.Offset),
					slog.Any("err", err),
				)
				// Здесь можно NOT MarkMessage для at-least-once retry,
				// либо всегда коммитить для at-most-once — выбор за вами.
				continue
			}
			sess.MarkMessage(msg, "")
		}
	}
}
