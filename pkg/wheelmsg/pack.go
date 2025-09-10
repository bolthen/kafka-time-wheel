package wheelmsg

import (
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/bolthen/kafka-time-wheel/pkg/models"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type Packer struct {
	clock Clock
}

func NewPacker(clock Clock) *Packer {
	return &Packer{clock: clock}
}

func (c *Packer) Pack(
	src *kafka.Message,
	wheels []models.WheelInfo,
	targetTime time.Time,
	targetTopic string,
) (*kafka.Message, error) {
	now := c.clock.Now()

	if now.After(targetTime) || now.Equal(targetTime) {
		return &kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &targetTopic, Partition: kafka.PartitionAny},
			Value:          src.Value,
			Key:            src.Key,
			Headers:        src.Headers,
		}, nil
	}

	if len(wheels) == 0 {
		return nil, fmt.Errorf("no wheels provided")
	}

	slices.SortFunc(wheels, func(a, b models.WheelInfo) int {
		return int(b.Period - a.Period)
	})

	wheel := chooseSegment(wheels, targetTime, now)
	if wheel == nil {
		return nil, fmt.Errorf("no suitable wheel for target time %v", targetTime)
	}

	return cloneWithHeaders(src, wheel.Topic, targetTime, targetTopic), nil
}

func chooseSegment(wheels []models.WheelInfo, targetTime, now time.Time) *models.SegmentInfo {
	for i := range wheels {
		w := &wheels[i]

		nowStart := now.Truncate(w.Period)
		diffTime := targetTime.Sub(nowStart)

		if diffTime >= 2*w.Period || i == len(wheels)-1 {
			var diffIter int64

			if i == len(wheels)-1 {
				diffIter = int64(math.Ceil(float64(diffTime) / float64(w.Period)))
			} else {
				diffIter = int64(diffTime/w.Period) - 1
			}

			nSegments := int64(len(w.Segments))
			nowIter := nowStart.UnixNano() / w.Period.Nanoseconds()
			var segNum int64
			if diffIter >= nSegments {
				segNum = positiveMod(nowIter+nSegments-1, nSegments)
			} else {
				segNum = positiveMod(nowIter+diffIter, nSegments)
			}

			for _, seg := range w.Segments {
				if seg.Number == int(segNum) {
					return &seg
				}
			}

			return nil
		}
	}

	return nil
}

func positiveMod(a, n int64) int64 {
	m := a % n
	if m < 0 {
		m += n
	}
	return m
}
