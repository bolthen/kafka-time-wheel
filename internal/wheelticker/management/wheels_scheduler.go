package management

import (
	"context"
	"slices"
	"sync"

	"github.com/bolthen/kafka-time-wheel/pkg/models"
	"github.com/bolthen/kafka-time-wheel/pkg/scheduler"
	"github.com/bolthen/kafka-time-wheel/pkg/wheeltopology"

	"go.uber.org/zap"
)

type WheelsScheduler struct {
	topology   *wheeltopology.Provider
	periodical *scheduler.Periodical[models.WheelInfo]
	chTasks    chan *models.TickTask
	ctx        context.Context
	cancel     context.CancelFunc
	wgDone     sync.WaitGroup
	log        *zap.Logger
}

func StartNewWheelsScheduler(wp *wheeltopology.Provider, log *zap.Logger) (*WheelsScheduler, error) {
	wheels, err := wp.OrderedDesc()
	if err != nil {
		return nil, err
	}

	items := make([]scheduler.Item[models.WheelInfo], 0, len(wheels))
	for _, w := range wheels {
		items = append(items, scheduler.Item[models.WheelInfo]{
			Value:  w,
			Period: w.Period,
		})
	}

	p := scheduler.StartNewPeriodical(items)
	c, cc := context.WithCancel(context.Background())

	sch := &WheelsScheduler{
		topology:   wp,
		periodical: p,
		chTasks:    make(chan *models.TickTask, 1),
		ctx:        c,
		cancel:     cc,
		wgDone:     sync.WaitGroup{},
		log:        log,
	}

	sch.wgDone.Add(1)
	go func() {
		defer sch.wgDone.Done()
		sch.startSchedule()
	}()

	return sch, nil
}

func (s *WheelsScheduler) TasksQueue() <-chan *models.TickTask {
	return s.chTasks
}

// TODO add periodical updates of topology
func (s *WheelsScheduler) startSchedule() {
	defer close(s.chTasks)

	for {
		var task *models.TickTask = nil

		select {
		case <-s.ctx.Done():
			return
		case tick, ok := <-s.periodical.Ticked():
			if !ok {
				s.log.Warn("periodical tick channel closed")
				continue
			}

			wheel := tick.Value
			tickTime := tick.TickTime.UTC()

			activeIdx := int(tickTime.UnixNano()/wheel.Period.Nanoseconds()) % len(wheel.Segments)
			segIdx := slices.IndexFunc(wheel.Segments, func(segmentInfo models.SegmentInfo) bool {
				return segmentInfo.Number == activeIdx
			})
			if segIdx == -1 {
				s.log.Error(
					"active segment not found",
					zap.Duration("wheelPeriod", wheel.Period),
					zap.Int("searchSegment", activeIdx))
				return
			}

			task = &models.TickTask{
				Wheel:   wheel,
				Segment: wheel.Segments[segIdx],
			}
		}

		select {
		case <-s.ctx.Done():
			return
		case s.chTasks <- task:
		}
	}
}

func (s *WheelsScheduler) Close() {
	s.log.Info("closing wheels scheduler...")
	s.cancel()
	s.wgDone.Wait()
}
