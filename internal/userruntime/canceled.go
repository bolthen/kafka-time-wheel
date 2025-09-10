package userruntime

import (
	"context"
	"os"
	"os/signal"
)

var (
	RootContext       context.Context
	CancelRootContext context.CancelFunc
)

func init() {
	RootContext, CancelRootContext = signal.NotifyContext(context.Background(), os.Interrupt)
}

func Cancelled(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}
