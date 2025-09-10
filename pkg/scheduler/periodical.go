package scheduler

import (
	"context"
	"sync"
	"time"

	"github.com/google/btree"
)

type scheduling[T any] struct {
	nextIteration time.Time
	Items         []Item[T]
}

type Periodical[T any] struct {
	data        *btree.BTreeG[*scheduling[T]]
	scheduledCh chan Tick[T]
	ctx         context.Context
	cancel      context.CancelFunc
	wgDone      sync.WaitGroup
}

func StartNewPeriodical[T any](items []Item[T]) *Periodical[T] {
	data := btree.NewG[*scheduling[T]](8, func(a, b *scheduling[T]) bool {
		return a.nextIteration.Before(b.nextIteration)
	})

	c, cc := context.WithCancel(context.Background())

	p := &Periodical[T]{
		data:        data,
		scheduledCh: make(chan Tick[T], 1),
		ctx:         c,
		cancel:      cc,
		wgDone:      sync.WaitGroup{},
	}

	now := time.Now()
	for _, item := range items {
		next := now.Truncate(item.Period)
		p.addData(next, item)
	}

	p.wgDone.Add(1)
	go func() {
		defer p.wgDone.Done()
		p.scheduling()
	}()

	return p
}

func (p *Periodical[T]) Ticked() <-chan Tick[T] {
	return p.scheduledCh
}

func (p *Periodical[T]) scheduling() {
	defer close(p.scheduledCh)
	for {
		now := time.Now()

		ticked := make([]*scheduling[T], 0)

		p.data.Ascend(func(item *scheduling[T]) bool {
			if item.nextIteration.After(now) {
				return false
			}

			ticked = append(ticked, item)
			return true
		})

		for _, t := range ticked {
			p.data.Delete(t)
			for _, item := range t.Items {
				next := now.Truncate(item.Period).Add(item.Period)
				p.addData(next, item)
			}
		}

		for _, t := range ticked {
			for _, item := range t.Items {
				select {
				case <-p.ctx.Done():
					return
				case p.scheduledCh <- Tick[T]{Item: item, TickTime: now}:
				}
			}
		}

		next, _ := p.data.Min()
		delay := time.Until(next.nextIteration)
		timer := time.NewTimer(delay)
		if err := sleepUntilCtx(p.ctx, timer); err != nil {
			return
		}
	}
}

func sleepUntilCtx(ctx context.Context, t *time.Timer) error {
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (p *Periodical[T]) addData(next time.Time, item Item[T]) {
	found, ok := p.data.Get(&scheduling[T]{nextIteration: next})
	if !ok {
		found = &scheduling[T]{nextIteration: next, Items: make([]Item[T], 0, 1)}
		p.data.ReplaceOrInsert(found)
	}

	found.Items = append(found.Items, item)
}

func (p *Periodical[T]) Close() {
	p.cancel()
	p.wgDone.Wait()
}
