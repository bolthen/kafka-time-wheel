package management

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/sethvargo/go-retry"
	"go.uber.org/zap"
)

var commitBackoff = retry.WithMaxRetries(5,
	retry.WithMaxDuration(1*time.Second,
		retry.WithJitterPercent(15,
			retry.NewFibonacci(50*time.Millisecond))))

type StateProvider struct {
	c      *kafka.Consumer
	wgDone sync.WaitGroup
	data   map[string]map[int32]int64
	mutex  sync.Mutex
	done   chan struct{}
	log    *zap.Logger
}

func StartNewStateProvider(c *kafka.Consumer, log *zap.Logger) *StateProvider {
	sp := &StateProvider{
		c:      c,
		wgDone: sync.WaitGroup{},
		data:   make(map[string]map[int32]int64),
		mutex:  sync.Mutex{},
		done:   make(chan struct{}),
		log:    log,
	}

	sp.wgDone.Add(1)
	go func() {
		defer sp.wgDone.Done()
		sp.startFlusher()
	}()

	return sp
}

func (s *StateProvider) startFlusher() {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()

	for {
		var toCommit map[string]map[int32]int64

		select {
		case <-s.done:
			return
		case <-t.C:
			s.mutex.Lock()
			toCommit = s.data
			s.data = make(map[string]map[int32]int64)
			s.mutex.Unlock()
		}

		if err := flashStates(s.c, toCommit, s.log); err != nil {
			s.log.Error("failed to flashStates backoff", zap.Error(err))
		}
	}
}

func (s *StateProvider) SetCommited(partition kafka.TopicPartition) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	partition2Offset, ok := s.data[*partition.Topic]
	if !ok {
		partition2Offset = make(map[int32]int64)
		s.data[*partition.Topic] = partition2Offset
	}

	partition2Offset[partition.Partition] = max(int64(partition.Offset)+1, partition2Offset[partition.Partition])
}

func flashStates(
	c *kafka.Consumer,
	toCommit map[string]map[int32]int64,
	log *zap.Logger,
) error {
	offsets := make([]kafka.TopicPartition, 0, len(toCommit))
	for topic, part2Offset := range toCommit {
		for partition, offset := range part2Offset {
			offsets = append(offsets, kafka.TopicPartition{
				Topic:     &topic,
				Partition: partition,
				Offset:    kafka.Offset(offset),
			})
		}
	}

	if len(offsets) == 0 {
		return nil
	}

	err := retry.Do(context.Background(), commitBackoff, func(ctx context.Context) error {
		if _, err := c.CommitOffsets(offsets); err != nil {
			log.Warn("failed to flashStates offsets, retry...", zap.Error(err))
			return retry.RetryableError(err)
		}

		strOffsets := make([]string, 0, len(offsets))
		for _, offset := range offsets {
			strOffsets = append(strOffsets, offset.String())
		}
		log.Info(
			"successfully committed offsets",
			zap.String("offsets", strings.Join(strOffsets, ", ")))
		return nil
	})

	return err
}

func (s *StateProvider) Close() error {
	s.log.Info("closing state provider...")
	close(s.done)
	s.wgDone.Wait()

	s.log.Info("flushing offsets...")

	s.mutex.Lock()
	toCommit := s.data
	s.data = make(map[string]map[int32]int64)
	s.mutex.Unlock()

	return flashStates(s.c, toCommit, s.log)
}
