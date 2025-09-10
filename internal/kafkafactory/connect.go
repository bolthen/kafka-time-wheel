package kafkafactory

import (
	"context"
	"errors"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/sethvargo/go-retry"
	"go.uber.org/zap"
)

var connectBackoff = retry.WithJitterPercent(15,
	retry.WithMaxDuration(time.Minute,
		retry.WithMaxRetries(10,
			retry.NewFibonacci(2*time.Second))))

func Admin(ctx context.Context, cfg *kafka.ConfigMap, log *zap.Logger) (*kafka.AdminClient, error) {
	hosts, err := cfg.Get("bootstrap.servers", nil)
	if err != nil {
		return nil, errors.New("bootstrap.servers not found")
	}

	log.Info("kafka admin client connecting...", zap.String("hosts", hosts.(string)))

	c, err := retry.DoValue[*kafka.AdminClient](ctx, connectBackoff, func(ctx context.Context) (*kafka.AdminClient, error) {
		client, err := kafka.NewAdminClient(cfg)
		if err != nil {
			log.Error("can't connect to brokers for admin, retry...", zap.Error(err))
		}

		return client, retry.RetryableError(err)
	})

	if err == nil {
		log.Info("kafka admin client connected", zap.String("hosts", hosts.(string)))
	}

	return c, err
}

func Consumer(ctx context.Context, cfg *kafka.ConfigMap, log *zap.Logger) (*kafka.Consumer, error) {
	hosts, err := cfg.Get("bootstrap.servers", nil)
	if err != nil {
		return nil, errors.New("bootstrap.servers not found")
	}

	log.Info("kafka consumer connecting...", zap.String("hosts", hosts.(string)))

	c, err := retry.DoValue[*kafka.Consumer](ctx, connectBackoff, func(ctx context.Context) (*kafka.Consumer, error) {
		cons, err := kafka.NewConsumer(cfg)
		if err != nil {
			log.Error("can't connect to brokers for consumer, retry...", zap.Error(err))
		}

		return cons, retry.RetryableError(err)
	})

	if err == nil {
		log.Info("kafka consumer client connected", zap.String("hosts", hosts.(string)))
	}

	return c, err
}

func Producer(ctx context.Context, cfg *kafka.ConfigMap, log *zap.Logger) (*kafka.Producer, error) {
	hosts, err := cfg.Get("bootstrap.servers", nil)
	if err != nil {
		return nil, errors.New("bootstrap.servers not found")
	}

	log.Info("kafka producer client connecting...", zap.String("hosts", hosts.(string)))

	p, err := retry.DoValue[*kafka.Producer](ctx, connectBackoff, func(ctx context.Context) (*kafka.Producer, error) {
		producer, err := kafka.NewProducer(cfg)
		if err != nil {
			log.Error("can't connect to brokers for producer, retry...", zap.Error(err))
		}

		return producer, retry.RetryableError(err)
	})

	if err == nil {
		log.Info("kafka producer client connected", zap.String("hosts", hosts.(string)))
	}

	return p, err
}
