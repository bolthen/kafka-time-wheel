package etl

import "context"

type Flow struct {
	Ctx             context.Context
	CancelCauseFunc context.CancelCauseFunc
}

func NewFlow(ctx context.Context) *Flow {
	inner, cc := context.WithCancelCause(ctx)

	return &Flow{
		Ctx:             inner,
		CancelCauseFunc: cc,
	}
}

type ErrETLFinished struct {
	inner error
}

func NewErrETLFinished(inner error) *ErrETLFinished {
	return &ErrETLFinished{inner: inner}
}

func (e *ErrETLFinished) Error() string {
	return "ETL finished"
}

func (e *ErrETLFinished) Unwrap() error {
	return e.inner
}
