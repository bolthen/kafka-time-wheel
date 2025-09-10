package etl

import "context"

func CreateFrom[T, S any](ctx context.Context, src Enumerator[T, S]) *Pipeline[T, S] {
	flow := NewFlow(ctx)
	pipeline := Pipeline[T, S]{
		in:   src.Enumerate(flow),
		flow: flow,
	}

	return &pipeline
}

func Map[TIn, TOut, S any](p *Pipeline[TIn, S], mapFunc MapFuncT[TIn, TOut]) *Pipeline[TOut, S] {
	out := make(chan Item[TOut, S], cap(p.in))

	go func() {
		defer close(out)

		for {
			read, ok := p.readItem()
			if !ok {
				return
			}

			write, err := mapFunc(p.flow, read.Value)
			if err != nil {
				p.flow.CancelCauseFunc(err)
				return
			}

			if !writeItem(p.flow.Ctx, NewItem(write, read.State), out) {
				return
			}
		}
	}()

	return &Pipeline[TOut, S]{
		in:   out,
		flow: p.flow,
	}
}

func Filter[T, S any](p *Pipeline[T, S], predicate PredicateFuncT[T]) *Pipeline[T, S] {
	out := make(chan Item[T, S], cap(p.in))

	go func() {
		defer close(out)

		for {
			item, ok := p.readItem()
			if !ok {
				return
			}

			valid, err := predicate(p.flow, item.Value)
			if err != nil {
				p.flow.CancelCauseFunc(err)
				return
			}
			if !valid {
				continue
			}

			if !writeItem(p.flow.Ctx, item, out) {
				return
			}
		}
	}()

	return &Pipeline[T, S]{
		in:   out,
		flow: p.flow,
	}
}

func To[T, S any](p *Pipeline[T, S], target Absorber[T, S]) (done <-chan error) {
	return target.Absorb(p.flow, p.in)
}

func writeItem[T, S any](ctx context.Context, item Item[T, S], out chan<- Item[T, S]) bool {
	select {
	case <-ctx.Done():
		return false
	case out <- item:
		return true
	}
}
