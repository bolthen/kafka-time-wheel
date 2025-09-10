package steps

import (
	"context"
	"sync"
	"time"

	"github.com/bolthen/kafka-time-wheel/internal/kafkafactory"
	"github.com/bolthen/kafka-time-wheel/internal/wheelticker/management"
	"github.com/bolthen/kafka-time-wheel/pkg/etl"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.uber.org/zap"
)

var _ etl.Absorber[*kafka.Message, kafka.TopicPartition] = (*WheelAbsorber)(nil)

type WheelAbsorber struct {
	producer      *kafka.Producer
	deliveryCh    chan kafka.Event
	stateProvider *management.StateProvider
	ctx           context.Context
	cancel        context.CancelFunc
	wgDone        sync.WaitGroup
	log           *zap.Logger
}

func StartNewWheelAbsorber(
	ctx context.Context,
	hosts, username, password string,
	state *management.StateProvider,
	log *zap.Logger,
) (*WheelAbsorber, error) {
	cfg := kafkafactory.DataProducerConfig(hosts, username, password)
	producer, err := kafkafactory.Producer(ctx, cfg, log)
	if err != nil {
		return nil, err
	}

	deliveryChan := make(chan kafka.Event, 1e3)

	c, cc := context.WithCancel(context.Background())

	wa := &WheelAbsorber{
		producer:      producer,
		deliveryCh:    deliveryChan,
		stateProvider: state,
		ctx:           c,
		cancel:        cc,
		wgDone:        sync.WaitGroup{},
		log:           log,
	}

	wa.wgDone.Add(1)
	go func() {
		defer wa.wgDone.Done()
		wa.readDelivery()
	}()

	return wa, nil
}

func (wa *WheelAbsorber) Absorb(flow *etl.Flow, items <-chan etl.Item[*kafka.Message, kafka.TopicPartition]) <-chan error {
	done := make(chan error, 1)

	wa.wgDone.Add(1)
	go func() {
		defer wa.wgDone.Done()
		defer close(done)
		defer func() { done <- etl.NewErrETLFinished(flow.Ctx.Err()) }()

		for {
			select {
			case <-flow.Ctx.Done():
				return
			case item, ok := <-items:
				if !ok {
					return
				}

				msg := item.Value
				msg.Opaque = item.State

				err := wa.producer.Produce(msg, wa.deliveryCh)
				if err != nil {
					wa.log.Error(
						"failed to produce item, invalid data",
						zap.Error(err),
						zap.String("msgKey", string(msg.Key)),
						zap.String("topic", *msg.TopicPartition.Topic),
						zap.Any("header", msg.Headers),
					)
				}
			}
		}
	}()

	return done
}

func (wa *WheelAbsorber) readDelivery() {
	for {
		select {
		case <-wa.ctx.Done():
			return
		case e, ok := <-wa.deliveryCh:
			if !ok {
				return
			}

			read, ok := e.(*kafka.Message)
			if !ok {
				continue
			}
			wa.commit(read)
		}
	}
}

func (wa *WheelAbsorber) flushDelivery() {
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()

	for {
		select {
		case e, ok := <-wa.deliveryCh:
			if !ok {
				return
			}

			read, ok := e.(*kafka.Message)
			if !ok {
				continue
			}
			wa.commit(read)
		case <-timer.C:
			return
		}

		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(3 * time.Second)
	}
}

func (wa *WheelAbsorber) commit(msg *kafka.Message) {
	if msg.TopicPartition.Error != nil {
		wa.log.Error("failed to delivery message", zap.Error(msg.TopicPartition.Error),
			zap.String("topic", *msg.TopicPartition.Topic),
			zap.Int32("partition", msg.TopicPartition.Partition))
		return
	}

	if state, ok := msg.Opaque.(kafka.TopicPartition); ok {
		wa.stateProvider.SetCommited(state)
	} else {
		wa.log.Error("failed to read commited state Opaque")
	}
}

func (wa *WheelAbsorber) Close() {
	wa.log.Info("closing wheel absorber, flush data...")

	wa.producer.Flush(3000)
	wa.producer.Close()

	wa.cancel()
	wa.wgDone.Wait()
	wa.flushDelivery()
	close(wa.deliveryCh)
}
