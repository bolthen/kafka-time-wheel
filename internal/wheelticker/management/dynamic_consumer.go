package management

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/bolthen/kafka-time-wheel/internal/kafkafactory"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.uber.org/zap"
)

type DynamicConsumer struct {
	Consumer *kafka.Consumer
	init     chan struct{}
	done     chan struct{}
	log      *zap.Logger
}

func NewDynamicConsumer(
	ctx context.Context,
	hosts, username, password string,
	topicsPatter string,
	log *zap.Logger,
) (*DynamicConsumer, error) {
	cfg := kafkafactory.DataConsumerConfig(hosts, username, password)
	c, err := kafkafactory.Consumer(ctx, cfg, log)
	if err != nil {
		return nil, err
	}

	init := make(chan struct{})
	setInit := sync.Once{}
	if err := c.Subscribe(topicsPatter, func(c *kafka.Consumer, e kafka.Event) error {
		defer setInit.Do(func() { close(init) })
		return pauseOnRebalance(c, e, log)
	}); err != nil {
		if ce := c.Close(); ce != nil {
			return nil, fmt.Errorf("failed to subscribe and close kafka Consumer: %w, %w", err, ce)
		}
		return nil, fmt.Errorf("failed to subscribe kafka Consumer: %w", err)
	}

	dc := &DynamicConsumer{
		Consumer: c,
		init:     init,
		done:     make(chan struct{}),
		log:      log,
	}

	return dc, nil
}

func pauseOnRebalance(c *kafka.Consumer, e kafka.Event, log *zap.Logger) error {
	switch ev := e.(type) {
	case kafka.AssignedPartitions:
		if err := c.Assign(ev.Partitions); err != nil {
			log.Error(
				"Failed to assign partitions",
				zap.Error(err),
				zap.Any("partitions", ev.Partitions))
			return err
		}

		if err := c.Pause(ev.Partitions); err != nil {
			log.Error("Failed to pause partitions",
				zap.Error(err),
				zap.Any("partitions", ev.Partitions))
			return err
		}

		log.Info(e.String())
		return nil
	case kafka.RevokedPartitions:
		return c.Unassign()
	}
	return nil
}

func (c *DynamicConsumer) Activate(ctx context.Context, partitions []kafka.TopicPartition) error {
	select {
	case <-c.init:
		break
	case <-c.done:
		return errors.New("consumer closed")
	case <-ctx.Done():
		return ctx.Err()
	}

	return c.Consumer.Resume(partitions)
}

func (c *DynamicConsumer) Deactivate(ctx context.Context, partitions []kafka.TopicPartition) error {
	select {
	case <-c.init:
		break
	case <-c.done:
		return errors.New("consumer closed")
	case <-ctx.Done():
		return ctx.Err()
	}

	return c.Consumer.Pause(partitions)
}

func (c *DynamicConsumer) Close() error {
	c.log.Info("closing dynamic Consumer...")
	close(c.done)
	return c.Consumer.Close()
}
