package kafkaconsumer

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// Middleware оборачивает Handler — аналог HTTP middleware.
type Middleware[T any] func(next Handler[T]) Handler[T]

// buildChain собирает цепочку: middleware[0] — самый внешний.
func buildChain[T any](h Handler[T], mw []Middleware[T]) Handler[T] {
	for i := len(mw) - 1; i >= 0; i-- {
		h = mw[i](h)
	}
	return h
}

// WithRetry добавляет retry с экспоненциальным backoff.
// Удобно для транзиентных ошибок (DB unavailable, etc).
func WithRetry[T any](maxAttempts int, baseDelay time.Duration) Middleware[T] {
	return func(next Handler[T]) Handler[T] {
		return func(ctx context.Context, msg T) error {
			delay := baseDelay
			var lastErr error
			for attempt := range maxAttempts {
				if err := next(ctx, msg); err != nil {
					lastErr = err
					slog.Warn("handler retry",
						slog.Int("attempt", attempt+1),
						slog.Any("err", err),
					)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(delay):
					}
					delay *= 2 // exponential backoff
					continue
				}
				return nil
			}
			return lastErr
		}
	}
}

// WithLogging логирует время обработки каждого сообщения.
func WithLogging[T any](logger *slog.Logger) Middleware[T] {
	return func(next Handler[T]) Handler[T] {
		return func(ctx context.Context, msg T) error {
			start := time.Now()
			err := next(ctx, msg)
			logger.Info("message processed",
				slog.Duration("elapsed", time.Since(start)),
				slog.Bool("ok", err == nil),
			)
			return err
		}
	}
}

// WithRecovery перехватывает panic внутри хендлера.
func WithRecovery[T any](logger *slog.Logger) Middleware[T] {
	return func(next Handler[T]) Handler[T] {
		return func(ctx context.Context, msg T) (err error) {
			defer func() {
				if r := recover(); r != nil {
					logger.Error("panic in handler", slog.Any("panic", r))
					err = fmt.Errorf("panic: %v", r)
				}
			}()
			return next(ctx, msg)
		}
	}
}
