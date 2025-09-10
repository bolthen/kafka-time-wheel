package models

import (
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type WheelInfo struct {
	Segments []SegmentInfo
	Period   time.Duration
}

type SegmentInfo struct {
	Topic      string
	Number     int
	Partitions int
	Period     time.Duration
}

type TickTask struct {
	Wheel   WheelInfo
	Segment SegmentInfo
}

type ScheduledMsg struct {
	TargetTopic string
	TargetTime  time.Time
	Key         []byte
	Value       []byte
	Headers     []kafka.Header
}

type WheelMsg struct {
	WheelTopic string
	Msg        *ScheduledMsg
}
