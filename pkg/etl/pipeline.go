package etl

type Pipeline[T, S any] struct {
	in   <-chan Item[T, S]
	flow *Flow
}

func (p *Pipeline[T, S]) readItem() (item Item[T, S], ok bool) {
	select {
	case <-p.flow.Ctx.Done():
		ok = false
		return
	case item, ok = <-p.in:
	}
	return
}
