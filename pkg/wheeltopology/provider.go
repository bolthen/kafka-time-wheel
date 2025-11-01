package wheeltopology

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bolthen/kafka-time-wheel/pkg/models"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/sethvargo/go-retry"
	"go.uber.org/zap"
)

var fetchBackoff = retry.WithMaxRetries(10,
	retry.WithMaxDuration(10*time.Second,
		retry.WithJitterPercent(15,
			retry.NewFibonacci(500*time.Millisecond))))

type Provider struct {
	admin      *kafka.AdminClient
	wgDone     sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc
	topology   atomic.Value
	lastUpdate time.Time
	log        *zap.Logger
}

func StartNewProvider(ctx context.Context, client *kafka.AdminClient, log *zap.Logger) (*Provider, error) {
	c, cc := context.WithCancel(context.Background())

	p := &Provider{
		admin:    client,
		wgDone:   sync.WaitGroup{},
		ctx:      c,
		cancel:   cc,
		topology: atomic.Value{},
		log:      log,
	}

	wheels, err := fetchWheels(ctx, client, log)
	if err != nil {
		client.Close()
		return nil, err
	}
	p.storeWheels(wheels)

	p.wgDone.Add(1)
	go func() {
		defer p.wgDone.Done()
		p.updater()
	}()

	return p, nil
}

func (p *Provider) OrderedDesc() ([]models.WheelInfo, error) {
	res := p.topology.Load()
	if wheels, ok := res.([]models.WheelInfo); ok {
		return slices.Clone(wheels), nil
	}
	return nil, errors.New("invalid topology format")
}

func (p *Provider) storeWheels(wheels []models.WheelInfo) {
	sort.Slice(wheels, func(i, j int) bool { return wheels[i].Period > wheels[j].Period })
	p.topology.Store(wheels)
	logTopology(wheels, p.log)
}

func (p *Provider) updater() {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			wheels, err := fetchWheels(p.ctx, p.admin, p.log)
			if err != nil {
				p.log.Error("can't update wheels topology, wait next iteration", zap.Error(err))
				continue
			}

			p.storeWheels(wheels)
		}
	}
}

func fetchWheels(ctx context.Context, admin *kafka.AdminClient, log *zap.Logger) ([]models.WheelInfo, error) {
	meta, err := retry.DoValue[*kafka.Metadata](ctx, fetchBackoff, func(ctx context.Context) (*kafka.Metadata, error) {
		metadata, err := admin.GetMetadata(nil, true, 5000)
		if err != nil {
			log.Warn("can't fetch metadata", zap.Error(err))
		}
		return metadata, retry.RetryableError(err)
	})

	if err != nil {
		return nil, err
	}

	wheels, err := parseMetadata(meta)
	if err != nil {
		return nil, err
	}

	return wheels, nil
}

func logTopology(wheels []models.WheelInfo, log *zap.Logger) {
	parts := make([]string, 0, len(wheels))
	for _, w := range wheels {
		parts = append(parts, fmt.Sprintf("[wheel %s: %d segments]", w.Period.String(), len(w.Segments)))
	}

	log.Info("wheels topology updated success", zap.String("topology", strings.Join(parts, "; ")))
}

func (p *Provider) Close() {
	p.log.Info("closing topology provider...")
	p.cancel()
	p.wgDone.Wait()
	p.admin.Close()
}
