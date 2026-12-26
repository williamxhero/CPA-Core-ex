package executor

import (
	"context"
	"errors"
	"sync/atomic"
)

type codexRepairKey struct{}
type codexRepairState struct{ active atomic.Bool }

func codexRepair(ctx context.Context) *codexRepairState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(codexRepairKey{}).(*codexRepairState)
	return state
}

// WithCodexRepair shares a single repair decision across attempts and routes.
func WithCodexRepair(ctx context.Context) context.Context {
	if codexRepair(ctx) != nil {
		return ctx
	}
	return WithFreshCodexRepair(ctx)
}

// WithFreshCodexRepair isolates one create turn on a multiplexed connection.
func WithFreshCodexRepair(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, codexRepairKey{}, &codexRepairState{})
}

// CodexRepairEnabled reports whether the caller can handle a pre-output rejection.
func CodexRepairEnabled(ctx context.Context) bool { return codexRepair(ctx) != nil }

func CodexRepairActive(ctx context.Context) bool {
	state := codexRepair(ctx)
	return state != nil && state.active.Load()
}

type codexRepairRejection struct {
	error
	count int
}

func (e *codexRepairRejection) Unwrap() error { return e.error }

// NewCodexRepairRejection carries only the number of removable fields, never the payload.
func NewCodexRepairRejection(err error, count int) error {
	if err == nil {
		return nil
	}
	return &codexRepairRejection{err, count}
}

func IsCodexRepairRejection(err error) bool {
	var rejection *codexRepairRejection
	return errors.As(err, &rejection)
}

func CodexRepairCount(err error) int {
	var rejection *codexRepairRejection
	if errors.As(err, &rejection) {
		return rejection.count
	}
	return 0
}

// BeginCodexRepair switches all later attempts to sanitized input. If there
// was nothing to remove, skip the identical resend on the current route.
func BeginCodexRepair(ctx context.Context, err error) bool {
	state := codexRepair(ctx)
	return state != nil && ctx.Err() == nil && IsCodexRepairRejection(err) &&
		state.active.CompareAndSwap(false, true) && CodexRepairCount(err) > 0
}
