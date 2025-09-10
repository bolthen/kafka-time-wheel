package wheelticker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/bolthen/kafka-time-wheel/internal/kafkafactory"
	"github.com/bolthen/kafka-time-wheel/internal/wheelticker/management"
	"github.com/bolthen/kafka-time-wheel/internal/wheelticker/steps"
	"github.com/bolthen/kafka-time-wheel/pkg/enumerator"
	"github.com/bolthen/kafka-time-wheel/pkg/etl"
	"github.com/bolthen/kafka-time-wheel/pkg/models"
	"github.com/bolthen/kafka-time-wheel/pkg/wheelmsg"
	"github.com/bolthen/kafka-time-wheel/pkg/wheeltopology"
	"golang.org/x/sync/errgroup"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.uber.org/zap"
)

var (
	ErrTaskListenFinished = errors.New("WheelTicker task listening finished")
)

type WheelTicker struct {
	dynamicConsumer *management.DynamicConsumer
	absorber        *steps.WheelAbsorber
	etlState        *management.StateProvider
	admin           *kafka.AdminClient
	topology        *wheeltopology.Provider
	scheduler       *management.WheelsScheduler
	wheel2Active    map[time.Duration]*models.SegmentInfo
	activatorMutex  sync.Mutex
	wgDone          sync.WaitGroup
	eltInit         chan struct{}
	errCh           chan error
	ctx             context.Context
	cancel          context.CancelFunc
	log             *zap.Logger
}

func StartNewTicker(
	ctx context.Context,
	hosts, username, password string,
	log *zap.Logger,
) (*WheelTicker, error) {
	consumer, err := management.NewDynamicConsumer(ctx, hosts, username, password, models.WheelsTopicPattern, log)
	if err != nil {
		return nil, err
	}

	admin, err := kafkafactory.Admin(ctx, kafkafactory.AdminConfig(hosts, username, password), log)
	if err != nil {
		return nil, errors.Join(err, consumer.Close())
	}

	topology, err := wheeltopology.StartNewProvider(ctx, admin, log)
	if err != nil {
		admin.Close()
		return nil, errors.Join(err, consumer.Close())
	}

	state := management.StartNewStateProvider(consumer.Consumer, log)
	absorber, err := steps.StartNewWheelAbsorber(ctx, hosts, username, password, state, log)
	if err != nil {
		topology.Close()
		admin.Close()
		return nil, errors.Join(err, state.Close(), consumer.Close())
	}

	scheduler, err := management.StartNewWheelsScheduler(topology, log)
	if err != nil {
		absorber.Close()
		topology.Close()
		admin.Close()
		return nil, errors.Join(err, consumer.Close(), state.Close())
	}

	c, cc := context.WithCancel(context.Background())

	wt := &WheelTicker{
		dynamicConsumer: consumer,
		absorber:        absorber,
		etlState:        state,
		admin:           admin,
		topology:        topology,
		scheduler:       scheduler,
		wheel2Active:    make(map[time.Duration]*models.SegmentInfo),
		activatorMutex:  sync.Mutex{},
		eltInit:         make(chan struct{}),
		errCh:           make(chan error, 10),
		ctx:             c,
		cancel:          cc,
		log:             log,
	}

	eg, egCtx := errgroup.WithContext(wt.ctx)

	eg.Go(func() error {
		return wt.startEtl(egCtx)
	})

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-wt.eltInit:
		break
	}

	eg.Go(func() error {
		return wt.tasksListen(egCtx)
	})

	go func() {
		if err := eg.Wait(); err != nil && !errors.Is(err, context.Canceled) {
			wt.log.Error("wheelticker execution interrupted", zap.Error(err))
			wt.errCh <- err
		}
	}()

	log.Info("ticker started")
	return wt, nil
}

func (wt *WheelTicker) tasksListen(ctx context.Context) error {
	defer func() {
		if r := recover(); r != nil {
			wt.errCh <- fmt.Errorf("task scheduler finished with panic: %v", r)
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case task, ok := <-wt.scheduler.TasksQueue():
			if !ok {
				wt.log.Info("ticker task channel closed")
				return ctx.Err()
			}

			wt.log.Info("received new task, activating segment...", zap.String("topic", task.Segment.Topic),
				zap.String("period", task.Wheel.Period.String()), zap.Int("segment", task.Segment.Number))

			wt.activateSegment(ctx, &task.Segment)
		}
	}
}

func (wt *WheelTicker) startEtl(ctx context.Context) error {
	defer func() {
		if r := recover(); r != nil {
			wt.errCh <- fmt.Errorf("etl finished with panic: %v", r)
		}
	}()

	done := func() <-chan error {
		defer close(wt.eltInit)
		newKafka := enumerator.NewKafka(wt.dynamicConsumer.Consumer, wt.deactivateOnEOF, enumerator.OnAssignedStub, wt.log)
		targetMapper := steps.NewTargetMapper(wt.topology, wheelmsg.RealClock{}, wt.log)

		fromKafka := etl.CreateFrom(ctx, newKafka)
		targetMsg := etl.Map(fromKafka, targetMapper.Map)
		success := etl.Filter(targetMsg, filterSuccess)

		return etl.To(success, wt.absorber)
	}()

	wt.log.Info("elt started")
	e := <-done
	if e != nil && !errors.Is(e, context.Canceled) {
		wt.log.Error("elt finished with error", zap.Error(e))
	} else {
		wt.log.Info("elt finished", zap.Error(e))
	}
	return e
}

func filterSuccess(_ *etl.Flow, msg *kafka.Message) (bool, error) {
	return msg != nil, nil
}

func (wt *WheelTicker) Errors() <-chan error {
	return wt.errCh
}

func (wt *WheelTicker) Close() error {
	wt.log.Info("closing ticker...")
	wt.cancel()
	wt.wgDone.Wait()

	wt.scheduler.Close()

	consErr := wt.dynamicConsumer.Close()
	wt.absorber.Close()
	stateErr := wt.etlState.Close()

	wt.topology.Close()
	wt.admin.Close()

	return errors.Join(stateErr, consErr)
}
