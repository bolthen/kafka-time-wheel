package scheduler

import "time"

type Item[T any] struct {
	Value  T
	Period time.Duration
}

type Tick[T any] struct {
	Item[T]
	TickTime time.Time
}
