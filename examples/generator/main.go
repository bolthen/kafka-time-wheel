package main

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"time"

	"github.com/bolthen/kafka-time-wheel/pkg/models"
	"github.com/bolthen/kafka-time-wheel/pkg/wheelmsg"
	"github.com/bolthen/kafka-time-wheel/pkg/wheeltopology"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.uber.org/zap"
)

const (
	KafkaHost       = "localhost:9092"
	MessagesCount   = 100
	DelayTimeOffset = 12 * time.Hour
)

var tgTopic = "kafka-to-tg"

func main() {
	ctx := context.Background()

	admin, _ := kafka.NewAdminClient(&kafka.ConfigMap{"bootstrap.servers": KafkaHost})
	defer admin.Close()

	topology, err := wheeltopology.StartNewProvider(ctx, admin, zap.NewNop())
	if err != nil {
		panic(err)
	}
	defer topology.Close()

	p, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": KafkaHost})
	if err != nil {
		panic(err)
	}
	defer p.Close()
	defer p.Flush(3000)

	ordered, err := topology.OrderedDesc()
	if err != nil {
		panic(err)
	}

	deliveryCh := make(chan kafka.Event, 1000)
	defer close(deliveryCh)

	data := generateData(ordered)
	for _, msg := range data {
		err := p.Produce(msg, deliveryCh)
		if err != nil {
			panic(err)
		}
	}

	flushDelivery(deliveryCh)
}

func flushDelivery(deliveryCh chan kafka.Event) {
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()

	for {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(3 * time.Second)

		select {
		case e, ok := <-deliveryCh:
			if !ok {
				return
			}

			read, ok := e.(*kafka.Message)
			if !ok {
				continue
			}
			if read.TopicPartition.Error != nil {
				fmt.Printf("delivery failed: %v\n", read.TopicPartition.Error)
			}
		case <-timer.C:
			return
		}
	}
}

func generateData(ordered []models.WheelInfo) []*kafka.Message {
	converter := wheelmsg.NewPacker(wheelmsg.RealClock{})
	data := make([]*kafka.Message, 0)
	for i := 0; i < MessagesCount; i++ {
		msg := &kafka.Message{
			TopicPartition: kafka.TopicPartition{
				Topic:     &tgTopic,
				Partition: kafka.PartitionAny,
			},
			Key:     []byte(fmt.Sprintf("%d", i)),
			Headers: []kafka.Header{},
		}

		res, err := converter.Pack(msg, ordered, generateRandomTimeNearNow(DelayTimeOffset), tgTopic)
		if err != nil {
			panic(err)
		}
		data = append(data, res)
	}

	seq := func(yield func(message *kafka.Message) bool) {
		for _, msg := range data {
			yield(msg)
		}
	}
	sorted := slices.SortedFunc[*kafka.Message](seq, func(l *kafka.Message, r *kafka.Message) int {
		_, lTime := wheelmsg.ExtractSettings(l)
		_, rTime := wheelmsg.ExtractSettings(r)
		return int(lTime.Sub(rTime).Nanoseconds())
	})

	for i, msg := range sorted {
		msg.Value = []byte(fmt.Sprintf("%d", i))
	}

	return data
}

func generateRandomTimeNearNow(maxOffset time.Duration) time.Time {
	now := time.Now()
	offset := time.Duration(rand.Int63n(int64(maxOffset)))
	return now.Add(offset).UTC()
}
