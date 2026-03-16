package kafkaconsumer

import (
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/IBM/sarama"
)

type options struct {
	brokers      []string
	topic        string
	groupID      string
	retryBackoff time.Duration
	logger       *slog.Logger
	saramaConfig *sarama.Config // nil = используем дефолтный
}

func defaultOptions() options {
	return options{
		retryBackoff: 3 * time.Second,
		logger:       slog.New(slog.NewTextHandler(os.Stdout, nil)),
	}
}

func (o options) validate() error {
	if len(o.brokers) == 0 {
		return errors.New("brokers must not be empty")
	}
	if o.topic == "" {
		return errors.New("topic must not be empty")
	}
	if o.groupID == "" {
		return errors.New("groupID must not be empty")
	}
	return nil
}

// Option — функциональная опция (Functional Options Pattern).
type Option func(*options)

func WithBrokers(brokers ...string) Option {
	return func(o *options) { o.brokers = brokers }
}

func WithTopic(topic string) Option {
	return func(o *options) { o.topic = topic }
}

func WithGroupID(id string) Option {
	return func(o *options) { o.groupID = id }
}

// WithRetryBackoff задаёт паузу перед повтором при ошибке консьюмер-группы.
func WithRetryBackoff(d time.Duration) Option {
	return func(o *options) { o.retryBackoff = d }
}

// WithLogger позволяет подключить свой slog.Logger (zap, zerolog через slog adapter).
func WithLogger(l *slog.Logger) Option {
	return func(o *options) { o.logger = l }
}

// WithSaramaConfig позволяет передать полностью свой sarama.Config
// (TLS, SASL, custom offsets и т.д.).
func WithSaramaConfig(cfg *sarama.Config) Option {
	return func(o *options) { o.saramaConfig = cfg }
}
