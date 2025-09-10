package wheelmsg

import (
	"fmt"
	"strconv"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	TargetTimeHeader  = "wheels.delayed.time"
	TargetTopicHeader = "wheels.delayed.targetTopic"
)

func cloneWithHeaders(
	src *kafka.Message,
	wheelTopic string,
	targetTime time.Time,
	targetTopic string,
) *kafka.Message {
	return &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &wheelTopic, Partition: kafka.PartitionAny},
		Value:          src.Value,
		Key:            src.Key,
		Headers:        mergeHeaders(src.Headers, targetTime, targetTopic),
	}
}

func mergeHeaders(in []kafka.Header, targetTime time.Time, targetTopic string) []kafka.Header {
	out := make([]kafka.Header, 0, len(in)+2)
	seen := map[string]bool{}

	for _, h := range in {
		if h.Key == TargetTimeHeader || h.Key == TargetTopicHeader {
			continue
		}
		out = append(out, h)
		seen[h.Key] = true
	}

	out = append(out,
		kafka.Header{Key: TargetTimeHeader, Value: []byte(fmt.Sprint(targetTime.Unix()))},
		kafka.Header{Key: TargetTopicHeader, Value: []byte(targetTopic)},
	)

	return out
}

func ExtractSettings(msg *kafka.Message) (targetTopic string, targetTime time.Time) {
	for _, h := range msg.Headers {
		if h.Key == TargetTimeHeader {
			readUnix, _ := strconv.ParseInt(string(h.Value), 10, 64)
			targetTime = time.Unix(readUnix, 0)
		} else if h.Key == TargetTopicHeader {
			targetTopic = string(h.Value)
		}
	}

	return targetTopic, targetTime
}
