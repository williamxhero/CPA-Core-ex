package auth

import (
	"context"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/internalstream"
)

func (m *Manager) transportContext(ctx context.Context, original bool) context.Context {
	cfg := m.runtimeConfigSnapshot()
	if cfg != nil {
		ctx = internalstream.WithPolicy(ctx, cfg.InternalStreaming, cfg.AuthDir)
	}
	return internalstream.WithAttempt(ctx, original)
}

// One compatibility fallback is part of the current credential sweep. Reuse
// the admission, cancellation and business-send ledger of the original call.
func (m *Manager) executeTransportAttempt(ctx context.Context, g *providerRetryGate, e ProviderExecutor, a *Auth, req executor.Request, opts executor.Options) (executor.Response, error) {
	ctx = m.transportContext(ctx, false)
	before, _ := RequestBudgetSnapshotFromContext(ctx)
	out, err := m.executeGateAttempt(ctx, e, a, req, opts)
	after, _ := RequestBudgetSnapshotFromContext(ctx)
	sends := after.Attempts - before.Attempts
	status := internalstream.Finish(ctx, err != nil, sends)
	if err == nil || status == 0 || executor.IsCodexRepairRejection(err) || statusCodeFromError(err) != status || sends != 1 || a == nil || opts.Stream || ctx.Err() != nil ||
		after.OutputCommitted || after.ReplayUnsafe || replayUnsafeRequest(req, opts) || !budgetCanRepeat(ctx) || !g.canRetryAfterTransient(a.ID) {
		return out, err
	}
	budget := requestBudgetFromContext(ctx)
	if budget == nil || !budget.streamFallbackUsed.CompareAndSwap(false, true) {
		return out, err
	}
	if errCtx := ctx.Err(); errCtx != nil {
		return executor.Response{}, errCtx
	}
	if !internalstream.CommitRejection(ctx) {
		return out, err
	}
	g.noteTraceCall(a.Provider)
	g.calls[a.ID]++
	// The second send must re-enter admission even though the route is pinned.
	fallback := internalstream.WithAttempt(ctx, true)
	result, retryErr := m.executeGateAttempt(fallback, e, a, req, opts)
	end, _ := RequestBudgetSnapshotFromContext(ctx)
	internalstream.Finish(fallback, retryErr != nil, end.Attempts-after.Attempts)
	return result, retryErr
}
