package wheelmsg

import (
	"testing"
	"time"

	"github.com/bolthen/kafka-time-wheel/pkg/models"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/require"
)

type fakeClock struct{ fixed time.Time }

func (f *fakeClock) Now() time.Time { return f.fixed }

var (
	targetTopic = "dst"
	msg         = &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &targetTopic},
		Value:          []byte("data"),
	}
)

func TestConvert_CurrentSegment(t *testing.T) {
	initTime := Must(time.Parse(time.RFC3339, "1970-01-01T00:03:00+00:00"))
	targetTime := initTime
	wheels := []models.WheelInfo{{
		Segments: []models.SegmentInfo{
			{Topic: "0", Number: 0, Period: time.Minute},
			{Topic: "1", Number: 1, Period: time.Minute},
		},
		Period: time.Minute,
	}}

	got, err := getPipeline(initTime, targetTime, msg, wheels)

	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, targetTopic, got[0])
}

func TestConvert_FirstAvailableSegment(t *testing.T) {
	initTime := Must(time.Parse(time.RFC3339, "1970-01-01T00:00:00+00:00"))
	targetTime := initTime.Add(2 * time.Minute)
	wheels := []models.WheelInfo{{
		Segments: []models.SegmentInfo{
			{Topic: "0", Number: 0, Period: time.Minute},
			{Topic: "1", Number: 1, Period: time.Minute},
			{Topic: "2", Number: 2, Period: time.Minute},
			{Topic: "3", Number: 3, Period: time.Minute},
		},
		Period: time.Minute,
	}}
	expected := []string{"2", targetTopic}

	got, err := getPipeline(initTime, targetTime, msg, wheels)

	require.NoError(t, err)
	require.Equal(t, expected, got)
}

func TestConvert_AvailableSegmentCeil(t *testing.T) {
	initTime := Must(time.Parse(time.RFC3339, "1970-01-01T00:00:00+00:00"))
	targetTime := initTime.Add(2*time.Minute + time.Second)
	wheels := []models.WheelInfo{{
		Segments: []models.SegmentInfo{
			{Topic: "0", Number: 0, Period: time.Minute},
			{Topic: "1", Number: 1, Period: time.Minute},
			{Topic: "2", Number: 2, Period: time.Minute},
			{Topic: "3", Number: 3, Period: time.Minute},
		},
		Period: time.Minute,
	}}
	expected := []string{"3", targetTopic}

	got, err := getPipeline(initTime, targetTime, msg, wheels)

	require.NoError(t, err)
	require.Equal(t, expected, got)
}

func TestConvert_ClosestSegment(t *testing.T) {
	initTime := Must(time.Parse(time.RFC3339, "1970-01-01T00:00:00+00:00"))
	targetTime := initTime.Add(time.Second)
	wheels := []models.WheelInfo{{
		Segments: []models.SegmentInfo{
			{Topic: "0", Number: 0, Period: time.Minute},
			{Topic: "1", Number: 1, Period: time.Minute},
			{Topic: "2", Number: 2, Period: time.Minute},
			{Topic: "3", Number: 3, Period: time.Minute},
		},
		Period: time.Minute,
	}}
	expected := []string{"1", targetTopic}

	got, err := getPipeline(initTime, targetTime, msg, wheels)

	require.NoError(t, err)
	require.Equal(t, expected, got)
}

func TestConvert_FirstLatestSegment(t *testing.T) {
	initTime := Must(time.Parse(time.RFC3339, "1970-01-01T00:01:00+00:00"))
	targetTime := initTime.Add(5 * time.Minute)
	wheels := []models.WheelInfo{{
		Segments: []models.SegmentInfo{
			{Topic: "0", Number: 0, Period: time.Minute},
			{Topic: "1", Number: 1, Period: time.Minute},
			{Topic: "2", Number: 2, Period: time.Minute},
			{Topic: "3", Number: 3, Period: time.Minute},
		},
		Period: time.Minute,
	}}

	got, err := getPipeline(initTime, targetTime, msg, wheels)

	require.NoError(t, err)
	require.Equal(t, "0", got[0])
}

func TestConvert_BiggestWheel(t *testing.T) {
	initTime := Must(time.Parse(time.RFC3339, "1970-01-01T00:00:00+00:00"))
	targetTime := initTime.Add(2*time.Hour + time.Minute)
	wheels := []models.WheelInfo{
		{
			Segments: []models.SegmentInfo{
				{Topic: "min0", Number: 0, Period: time.Minute},
				{Topic: "min1", Number: 1, Period: time.Minute},
			},
			Period: time.Minute,
		},
		{
			Segments: []models.SegmentInfo{
				{Topic: "hour0", Number: 0, Period: time.Hour},
				{Topic: "hour1", Number: 1, Period: time.Hour},
			},
			Period: time.Hour,
		},
	}

	got, err := getPipeline(initTime, targetTime, msg, wheels)

	require.NoError(t, err)
	require.Equal(t, "hour1", got[0])
}

func TestConvert_MiddleWheel(t *testing.T) {
	initTime := Must(time.Parse(time.RFC3339, "1970-01-01T00:00:00+00:00"))
	targetTime := initTime.Add(8 * time.Minute)
	wheels := []models.WheelInfo{
		{
			Segments: []models.SegmentInfo{
				{Topic: "low0", Number: 0, Period: time.Minute},
				{Topic: "low1", Number: 1, Period: time.Minute},
			},
			Period: time.Minute,
		},
		{
			Segments: []models.SegmentInfo{
				{Topic: "mid0", Number: 0, Period: 4 * time.Minute},
				{Topic: "mid1", Number: 1, Period: 4 * time.Minute},
				{Topic: "mid2", Number: 2, Period: 4 * time.Minute},
			},
			Period: 4 * time.Minute,
		},
		{
			Segments: []models.SegmentInfo{{Topic: "high0", Number: 0, Period: 20 * time.Minute}},
			Period:   20 * time.Minute,
		},
	}

	got, err := getPipeline(initTime, targetTime, msg, wheels)

	require.NoError(t, err)
	require.Equal(t, "mid1", got[0])
}

func TestConvert_Pipeline(t *testing.T) {
	initTime := Must(time.Parse(time.RFC3339, "1970-01-01T00:00:00+00:00"))
	targetTime := Must(time.Parse(time.RFC3339, "1970-01-03T00:12:35+00:00"))
	wheels := testTopology()
	expectedTopics := []string{
		"day1",
		"hday1",
		"qday3",
		"1hour1",
		"1hour3",
		"qmin0",
		"qmin3",
		"qmin2",
		"qmin1",
		"qmin0",
		"qmin2",
		"min3",
		"min1",
		targetTopic,
	}

	got, err := getPipeline(initTime, targetTime, msg, wheels)

	require.NoError(t, err)
	require.Equal(t, expectedTopics, got)
}

func getPipeline(initTime, targetTime time.Time, initMsg *kafka.Message, wheels []models.WheelInfo) ([]string, error) {
	result := make([]string, 0)

	clock := &fakeClock{fixed: initTime}
	conv := NewPacker(clock)

	msgIn := initMsg
	for {
		got, err := conv.Pack(msgIn, wheels, targetTime, targetTopic)
		if err != nil {
			return nil, err
		}
		result = append(result, *got.TopicPartition.Topic)

		if *got.TopicPartition.Topic == targetTopic {
			break
		}

		wheel, seg := findSegmentByTopic(*got.TopicPartition.Topic, wheels)
		nowIter := clock.fixed.UnixNano() / wheel.Period.Nanoseconds()
		nowNum := nowIter % int64(len(wheel.Segments))

		diff := int64(seg.Number) - nowNum
		if diff < 0 {
			diff += int64(len(wheel.Segments))
		}

		clock.fixed = clock.fixed.Add(time.Duration(diff) * wheel.Period)
		msgIn = got
	}

	return result, nil
}

func testTopology() []models.WheelInfo {
	return []models.WheelInfo{
		{
			Segments: []models.SegmentInfo{
				{Topic: "min0", Number: 0, Period: time.Minute},
				{Topic: "min1", Number: 1, Period: time.Minute},
				{Topic: "min2", Number: 2, Period: time.Minute},
				{Topic: "min3", Number: 3, Period: time.Minute},
			},
			Period: time.Minute,
		},
		{
			Segments: []models.SegmentInfo{
				{Topic: "qmin0", Number: 0, Period: 4 * time.Minute},
				{Topic: "qmin1", Number: 1, Period: 4 * time.Minute},
				{Topic: "qmin2", Number: 2, Period: 4 * time.Minute},
				{Topic: "qmin3", Number: 3, Period: 4 * time.Minute},
			},
			Period: 4 * time.Minute,
		},
		{
			Segments: []models.SegmentInfo{
				{Topic: "1hour0", Number: 0, Period: 1 * time.Hour},
				{Topic: "1hour1", Number: 1, Period: 1 * time.Hour},
				{Topic: "1hour2", Number: 2, Period: 1 * time.Hour},
				{Topic: "1hour3", Number: 3, Period: 1 * time.Hour},
			},
			Period: 1 * time.Hour,
		},
		{
			Segments: []models.SegmentInfo{
				{Topic: "qday0", Number: 0, Period: 6 * time.Hour},
				{Topic: "qday1", Number: 1, Period: 6 * time.Hour},
				{Topic: "qday2", Number: 2, Period: 6 * time.Hour},
				{Topic: "qday3", Number: 3, Period: 6 * time.Hour},
			},
			Period: 6 * time.Hour,
		},
		{
			Segments: []models.SegmentInfo{
				{Topic: "hday0", Number: 0, Period: 12 * time.Hour},
				{Topic: "hday1", Number: 1, Period: 12 * time.Hour},
			},
			Period: 12 * time.Hour,
		},
		{
			Segments: []models.SegmentInfo{
				{Topic: "day0", Number: 0, Period: 24 * time.Hour},
				{Topic: "day1", Number: 1, Period: 24 * time.Hour},
			},
			Period: 24 * time.Hour,
		},
	}
}

func findSegmentByTopic(topic string, topology []models.WheelInfo) (models.WheelInfo, models.SegmentInfo) {
	for _, w := range topology {
		for _, t := range w.Segments {
			if t.Topic == topic {
				return w, t
			}
		}
	}

	panic("topic not found")
}

func TestMergeHeaders(t *testing.T) {
	headers := []kafka.Header{
		{Key: "foo", Value: []byte("bar")},
		{Key: TargetTimeHeader, Value: []byte("old")},
	}

	now := time.Unix(1000, 0)
	got := mergeHeaders(headers, now, "targetTopic-1")

	foundTime, foundTopic := false, false
	for _, h := range got {
		if h.Key == TargetTimeHeader && string(h.Value) == "1000" {
			foundTime = true
		}
		if h.Key == TargetTopicHeader && string(h.Value) == "targetTopic-1" {
			foundTopic = true
		}
	}

	if !foundTime || !foundTopic {
		t.Errorf("expected headers with TargetTime and TargetTopic, got %+v", got)
	}
}

func Must[T any](t T, _ error) T { return t }

func getTargetTopic(headers []kafka.Header) string {
	for _, h := range headers {
		if h.Key == TargetTopicHeader {
			return string(h.Value)
		}
	}

	return ""
}
