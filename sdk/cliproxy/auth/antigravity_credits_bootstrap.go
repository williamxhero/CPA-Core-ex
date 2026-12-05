package auth

import (
	"context"
	"errors"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// antigravityCreditsBootstrapContinue carries the failed route's identity from
// the matched rule, not from the provider body or caller-supplied metadata.
type antigravityCreditsBootstrapContinue struct {
	error
	authID string
}

func (e antigravityCreditsBootstrapContinue) Unwrap() error { return e.error }

func (e antigravityCreditsBootstrapContinue) IsRequestScopedContinue() bool { return true }

type antigravityCreditsBootstrapRetryKey struct{}

func isAntigravityCreditsBootstrapRetry(ctx context.Context) bool {
	retry, _ := ctx.Value(antigravityCreditsBootstrapRetryKey{}).(bool)
	return retry
}

// AntigravityCreditsBootstrapRetryContext reports whether err carries a
// credits-stream continuation. For such an error a nil context means stop;
// otherwise the context limits the retry to other eligible routes. The caller
// owns the framing check and bootstrap retry budget.
func (m *Manager) AntigravityCreditsBootstrapRetryContext(ctx context.Context, err error, opts cliproxyexecutor.Options, incompleteSSE bool) (context.Context, bool) {
	continued, ok := errors.AsType[antigravityCreditsBootstrapContinue](err)
	if !ok {
		return ctx, false
	}
	if !incompleteSSE || continued.authID == "" || isRequestStopError(err) ||
		ctx == nil || ctx.Err() != nil || !m.localExecutionAllowed() || RequestBudgetEnforced(ctx) ||
		pinnedAuthIDFromMetadata(opts.Metadata) != "" || cliproxyexecutor.RequiredUpstreamWebsocket(ctx) {
		return nil, true
	}
	// Exclude the failed credential for this request only. Do not cool it.
	excluded := append(streamReplayExcludedAuthIDsFromContext(ctx), continued.authID)
	ctx = withStreamReplayDisabled(withStreamReplayExcludedAuthIDs(ctx, excluded))
	return context.WithValue(ctx, antigravityCreditsBootstrapRetryKey{}, true), true
}
