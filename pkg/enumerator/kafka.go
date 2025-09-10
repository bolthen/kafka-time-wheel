package enumerator

import (
	"fmt"

	"github.com/bolthen/kafka-time-wheel/pkg/etl"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.uber.org/zap"
)

type (
	OnPartitionEnd func(eof kafka.PartitionEOF) bool
	OnAssigned     func(eof kafka.AssignedPartitions)
)

var (
	EOFContinue    OnPartitionEnd = func(_ kafka.PartitionEOF) bool { return true }
	EOFStop        OnPartitionEnd = func(_ kafka.PartitionEOF) bool { return false }
	OnAssignedStub OnAssigned     = func(_ kafka.AssignedPartitions) {}
)

var _ etl.Enumerator[*kafka.Message, kafka.TopicPartition] = (*Kafka)(nil)

type Kafka struct {
	c   *kafka.Consumer
	eof OnPartitionEnd
	ap  OnAssigned
	log *zap.Logger
}

func NewKafka(c *kafka.Consumer, eof OnPartitionEnd, ap OnAssigned, l *zap.Logger) *Kafka {
	return &Kafka{
		c:   c,
		eof: eof,
		ap:  ap,
		log: l,
	}
}

func (ke *Kafka) Enumerate(flow *etl.Flow) <-chan etl.Item[*kafka.Message, kafka.TopicPartition] {
	out := make(chan etl.Item[*kafka.Message, kafka.TopicPartition], 10)

	go func() {
		defer close(out)

		ke.log.Info("start enumerating items")

		for {
			select {
			case <-flow.Ctx.Done():
				return
			default:
			}

			ev := ke.c.Poll(10000)

			switch e := ev.(type) {
			case *kafka.Message:
				if e.TopicPartition.Error != nil {
					ke.log.Error("kafka consumer failed", zap.Error(e.TopicPartition.Error))
					flow.CancelCauseFunc(e.TopicPartition.Error)
					return
				}
				ke.log.Debug(
					"MSG",
					zap.String("topicPartition", e.TopicPartition.String()),
					zap.String("offset", e.TopicPartition.Offset.String()))

				select {
				case <-flow.Ctx.Done():
					return
				case out <- etl.NewItem(e, e.TopicPartition):
				}

				continue
			case kafka.Error:
				ke.log.Error("kafka consumer failed", zap.Error(e))
				flow.CancelCauseFunc(e)
				return
			case kafka.PartitionEOF:
				if !ke.eof(e) {
					return
				}
			case kafka.AssignedPartitions:
				ke.ap(e)
				continue
			default:
				if e != nil {
					ke.log.Info("unsupported message type", zap.String("kafkaMsgType", fmt.Sprintf("%T", e)))
				}
				continue
			}
		}
	}()

	return out
}
