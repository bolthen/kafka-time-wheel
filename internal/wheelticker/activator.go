package wheelticker

import (
	"context"
	"sync"
	"time"

	"github.com/bolthen/kafka-time-wheel/pkg/models"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/sethvargo/go-retry"
	"go.uber.org/zap"
)

var activateBackoff = retry.WithMaxRetries(10, retry.WithMaxDuration(5*time.Second,
	retry.WithJitterPercent(15, retry.NewFibonacci(100*time.Millisecond))))

func (wt *WheelTicker) activateSegment(ctx context.Context, new *models.SegmentInfo) {
	defer func() {
		partitions := getPartitions(new.Topic, new.Partitions)

		err := retry.Do(ctx, activateBackoff, func(ctx context.Context) error {
			e := wt.dynamicConsumer.Activate(ctx, partitions)
			if e != nil {
				wt.log.Warn("failed to resume wheel segment, retry...", zap.Error(e), zap.String("topic", new.Topic))
			}
			return retry.RetryableError(e)
		})

		if err == nil {
			assignMapValue(wt.wheel2Active, new.Period, new, &wt.activatorMutex)
			wt.log.Info("segment activated", zap.String("topic", new.Topic))
		} else {
			wt.log.Error("failed to resume wheel segment", zap.Error(err), zap.String("topic", new.Topic))
		}
	}()

	if old := readMapValue(wt.wheel2Active, new.Period, &wt.activatorMutex); old != nil {
		partitions := getPartitions(old.Topic, old.Partitions)

		err := retry.Do(ctx, activateBackoff, func(ctx context.Context) error {
			e := wt.dynamicConsumer.Deactivate(ctx, partitions)
			if e != nil {
				wt.log.Warn("failed to pause wheel segment, retry...", zap.Error(e), zap.String("topic", new.Topic))
			}
			return retry.RetryableError(e)
		})

		if err == nil {
			wt.log.Info("previous segment deactivated", zap.String("topic", old.Topic))
		} else {
			wt.log.Error("failed to pause wheel segment", zap.Error(err), zap.String("topic", old.Topic))
		}
	}
}

func readMapValue(data map[time.Duration]*models.SegmentInfo, key time.Duration, mutex *sync.Mutex) *models.SegmentInfo {
	mutex.Lock()
	defer mutex.Unlock()
	return data[key]
}

func assignMapValue(data map[time.Duration]*models.SegmentInfo, key time.Duration, value *models.SegmentInfo, mutex *sync.Mutex) {
	mutex.Lock()
	defer mutex.Unlock()
	data[key] = value
}

func getPartitions(topic string, count int) []kafka.TopicPartition {
	partitions := make([]kafka.TopicPartition, 0, count)
	for i := 0; i < count; i++ {
		partitions = append(partitions, kafka.TopicPartition{Topic: &topic, Partition: int32(i)})
	}

	return partitions
}

func (wt *WheelTicker) deactivateOnEOF(eof kafka.PartitionEOF) bool {
	partition := kafka.TopicPartition(eof)

	wt.log.Info("EOF received, deactivating...", zap.String("topicPartition", partition.String()))

	err := retry.Do(wt.ctx, activateBackoff, func(ctx context.Context) error {
		err := wt.dynamicConsumer.Consumer.Pause([]kafka.TopicPartition{partition})
		if err != nil {
			wt.log.Warn(
				"failed to pause wheel segment, retry...",
				zap.Error(err),
				zap.String("topic", *eof.Topic),
				zap.Int32("partition", eof.Partition))
		}

		return retry.RetryableError(err)
	})

	if err != nil {
		wt.log.Error(
			"failed to deactivate on EOF",
			zap.Error(err),
			zap.String("topic", *eof.Topic),
			zap.Int32("partition", eof.Partition))
	}

	return true
}
