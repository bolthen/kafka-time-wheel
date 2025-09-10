package wheeltopology

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/bolthen/kafka-time-wheel/pkg/models"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func parseMetadata(metadata *kafka.Metadata) ([]models.WheelInfo, error) {
	duration2Segments := make(map[time.Duration][]models.SegmentInfo)

	for topic, meta := range metadata.Topics {
		segment, err := ParseTopicName(topic, len(meta.Partitions))
		if err != nil {
			continue
		}

		duration2Segments[segment.Period] = append(duration2Segments[segment.Period], segment)
	}

	wheels := make([]models.WheelInfo, 0, len(duration2Segments))
	for duration, segments := range duration2Segments {
		wheels = append(wheels, models.WheelInfo{
			Segments: segments,
			Period:   duration,
		})
	}

	if len(wheels) == 0 {
		return nil, errors.New("wheel topics not found")
	}
	return wheels, nil
}

func ParseTopicName(key string, partitions int) (models.SegmentInfo, error) {
	matches := models.WheelsTopicsRegexp.FindStringSubmatch(key)
	if len(matches) != 4 {
		return models.SegmentInfo{}, fmt.Errorf("invalid format: %s", key)
	}

	intDuration, err := strconv.Atoi(matches[1])
	if err != nil {
		return models.SegmentInfo{}, fmt.Errorf("invalid duration in key: %s", key)
	}

	unit := matches[2]
	var duration time.Duration

	switch unit {
	case "s":
		duration = time.Duration(intDuration) * time.Second
	case "m":
		duration = time.Duration(intDuration) * time.Minute
	case "h":
		duration = time.Duration(intDuration) * time.Hour
	case "d":
		duration = time.Duration(intDuration) * 24 * time.Hour
	default:
		return models.SegmentInfo{}, fmt.Errorf("unknown time unit: %s", unit)
	}

	number, err := strconv.Atoi(matches[3])
	if err != nil {
		return models.SegmentInfo{}, fmt.Errorf("invalid number number in key: %s", key)
	}

	return models.SegmentInfo{Topic: key, Number: number, Partitions: partitions, Period: duration}, nil
}
