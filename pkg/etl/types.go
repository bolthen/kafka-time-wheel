package etl

type MapFuncT[TIn any, TOut any] func(*Flow, TIn) (TOut, error)
type PredicateFuncT[T any] func(*Flow, T) (bool, error)

type Item[T any, S any] struct {
	Value T
	State S
}

func NewItem[T any, S any](value T, state S) Item[T, S] {
	return Item[T, S]{
		Value: value,
		State: state,
	}
}

type Enumerator[T, S any] interface {
	Enumerate(flow *Flow) <-chan Item[T, S]
}

type Absorber[T, S any] interface {
	Absorb(flow *Flow, items <-chan Item[T, S]) (done <-chan error)
}
