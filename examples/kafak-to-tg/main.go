package main

import (
	"context"
	"fmt"
	"os"

	"github.com/bolthen/kafka-time-wheel/pkg/enumerator"
	"github.com/bolthen/kafka-time-wheel/pkg/etl"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.uber.org/zap"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())

	log, _ := zap.NewDevelopment()
	defer func() {
		if err := log.Sync(); err != nil {
			panic(err)
		}
	}()

	cfg := &kafka.ConfigMap{
		"bootstrap.servers":  KafkaHost,
		"group.id":           "kafka-to-tg",
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": true,
	}

	c, err := kafka.NewConsumer(cfg)
	if err != nil {
		log.Error("Failed to create consumer", zap.Error(err))
		os.Exit(1)
	}
	defer func() {
		if err := c.Close(); err != nil {
			fmt.Println(err)
		}
	}()

	if err = c.Subscribe(TelegramTopic, nil); err != nil {
		log.Error("Failed to subscribe", zap.Error(err))
		os.Exit(1)
	}

	newKafka := enumerator.NewKafka(c, enumerator.EOFContinue, enumerator.OnAssignedStub, log)
	absorb := newTgAbsorber[kafka.TopicPartition](log)
	defer absorb.Close()

	src := etl.CreateFrom(ctx, newKafka)
	done := etl.To(src, absorb)

	select {
	case <-done:
		cancel()
	case <-ctx.Done():
		break
	}

	log.Info("Finished")
}
