# Kafka consumer

Переиспользуемая типизированная обёртка над Kafka consumer group на Go. Строится поверх [IBM/sarama](https://github.com/IBM/sarama) и предоставляет:

- типобезопасный `Consumer[T]` на дженериках — сообщения десериализуются из JSON прямо в ваш тип
- graceful shutdown через контекст
- composable middleware (retry, logging, panic recovery)
- конфигурацию через Functional Options

## Установка

```bash
go get github.com/SoulStalker/kafkaconsumer
```

Требуется Go 1.22+.

## Быстрый старт

```go
package main

import (
    "context"
    "log/slog"
    "os"
    "os/signal"
    "syscall"

    "github.com/SoulStalker/kafkaconsumer"
)

type OrderEvent struct {
    ID     string `json:"id"`
    Amount int64  `json:"amount"`
}

func main() {
    logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

    c, err := kafkaconsumer.New[OrderEvent](
        kafkaconsumer.WithBrokers("localhost:9092"),
        kafkaconsumer.WithTopic("orders"),
        kafkaconsumer.WithGroupID("order-processor"),
        kafkaconsumer.WithLogger(logger),
    )
    if err != nil {
        logger.Error("init consumer", slog.Any("err", err))
        os.Exit(1)
    }
    defer c.Close()

    ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
    defer stop()

    if err := c.Consume(ctx, func(ctx context.Context, order OrderEvent) error {
        logger.Info("order received", slog.String("id", order.ID))
        return nil
    }); err != nil {
        logger.Error("consumer error", slog.Any("err", err))
        os.Exit(1)
    }
}
```

## Middleware

Middleware передаётся вторым аргументом в `Consume`. Первый в списке — самый внешний слой.

```go
c.Consume(ctx, handler,
    kafkaconsumer.WithRecovery[OrderEvent](logger),   // внешний
    kafkaconsumer.WithLogging[OrderEvent](logger),
    kafkaconsumer.WithRetry[OrderEvent](3, time.Second),  // внутренний
)
```

### Встроенные middleware

| Middleware | Описание |
|---|---|
| `WithRetry[T](maxAttempts, baseDelay)` | Повторяет вызов хендлера с экспоненциальным backoff. Прерывается при отмене контекста. |
| `WithLogging[T](logger)` | Логирует время обработки и результат каждого сообщения. |
| `WithRecovery[T](logger)` | Перехватывает `panic` внутри хендлера и возвращает её как `error`. |

### Свой middleware

```go
func myMiddleware[T any](next kafkaconsumer.Handler[T]) kafkaconsumer.Handler[T] {
    return func(ctx context.Context, msg T) error {
        // до
        err := next(ctx, msg)
        // после
        return err
    }
}
```

## Опции

| Опция | По умолчанию | Описание |
|---|---|---|
| `WithBrokers(addrs ...string)` | — | Адреса брокеров Kafka (обязательно) |
| `WithTopic(topic string)` | — | Топик для чтения (обязательно) |
| `WithGroupID(id string)` | — | ID consumer group (обязательно) |
| `WithLogger(l *slog.Logger)` | text → stdout | Логгер |
| `WithRetryBackoff(d time.Duration)` | 3s | Пауза перед повтором при ошибке consumer group |
| `WithSaramaConfig(cfg *sarama.Config)` | — | Полная замена конфига Sarama (TLS, SASL, offsets и т.д.) |

### Дефолтная конфигурация Sarama

Если `WithSaramaConfig` не передан, используются следующие настройки:

- Версия протокола: `3.6.0.0`
- Начальный offset: `newest`
- Стратегия балансировки: `round-robin`

## Семантика доставки

При ошибке хендлера сообщение **не коммитится** (`MarkMessage` не вызывается), что обеспечивает семантику **at-least-once** — сообщение будет обработано повторно после перебалансировки. Ошибки десериализации коммитируются всегда, чтобы не блокировать очередь на битом сообщении.
