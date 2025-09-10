package steps

import (
	"strconv"
	"time"

	"github.com/bolthen/kafka-time-wheel/pkg/etl"
	"github.com/bolthen/kafka-time-wheel/pkg/wheelmsg"
	"github.com/bolthen/kafka-time-wheel/pkg/wheeltopology"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.uber.org/zap"
)

var _ etl.MapFuncT[*kafka.Message, *kafka.Message] = (*TargetMapper)(nil).Map

type serviceInfo struct {
	targetTopic string
	targetTime  time.Time
}

type TargetMapper struct {
	topology  *wheeltopology.Provider
	converter *wheelmsg.Packer
	log       *zap.Logger
}

func NewTargetMapper(topology *wheeltopology.Provider, clock wheelmsg.Clock, log *zap.Logger) *TargetMapper {
	return &TargetMapper{
		topology:  topology,
		converter: wheelmsg.NewPacker(clock),
		log:       log,
	}
}

func (m *TargetMapper) Map(f *etl.Flow, message *kafka.Message) (*kafka.Message, error) {
	wheels, _ := m.topology.OrderedDesc()

	headers := parseHeaders(message.Headers)
	if headers.targetTime.IsZero() || headers.targetTopic == "" {
		m.log.Error(
			"failed to parse headers, message broken",
			zap.String("offset", message.TopicPartition.Offset.String()),
			zap.String("topic", *message.TopicPartition.Topic),
			zap.Int32("partition", message.TopicPartition.Partition))
		return nil, nil
	}

	res, err := m.converter.Pack(message, wheels, headers.targetTime, headers.targetTopic)
	if err != nil {
		m.log.Error("failed to find next wheel", zap.Error(err))
		return nil, nil
	}

	return res, nil
}

func parseHeaders(headers []kafka.Header) *serviceInfo {
	si := serviceInfo{}
	for _, h := range headers {
		if h.Key == wheelmsg.TargetTopicHeader {
			si.targetTopic = string(h.Value)
		} else if h.Key == wheelmsg.TargetTimeHeader {
			readUnix, _ := strconv.ParseInt(string(h.Value), 10, 64)
			si.targetTime = time.Unix(readUnix, 0)
		}
	}

	return &si
}
