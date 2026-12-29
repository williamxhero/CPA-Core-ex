package auth

import (
	"context"
	"errors"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// An adapter can vouch for a pre-output validation failure. Only the request
// scheduler can decide whether this turn is still safe to replay or rotate.
type codexRepairRouteError struct{ error }

func (e codexRepairRouteError) Unwrap() error            { return e.error }
func (e codexRepairRouteError) IsCredentialScoped() bool { return true }

func codexRepairRouteRejected(err error) bool {
	var rejected codexRepairRouteError
	return errors.As(err, &rejected)
}

func (m *Manager) resolveCodexRepair(ctx context.Context, gate *providerRetryGate, a *Auth, opts executor.Options, err error) (bool, error) {
	b := requestBudgetFromContext(ctx)
	if b == nil || ctx.Err() != nil || a == nil || streamReplayForbidden(opts) || isRequestStopError(err) || isRequestTerminatedError(err) {
		return false, err
	}
	if action, ok := matchRequestScopedErrorAction(a, err, m.requestScopedErrorConfig(ctx)); isRequestScopedStop(action, ok) {
		return false, err
	}
	b.mu.Lock()
	if b.OutputCommitted || (b.ReplayUnsafe && !b.hostedToolRiskOnly) {
		b.mu.Unlock()
		return false, err
	}
	if b.hostedToolRiskOnly {
		b.ReplayUnsafe, b.hostedToolRiskOnly = false, false
		updateRoutingAccounting(b.trace.Load(), b.RequestBudgetSnapshot)
	}
	b.mu.Unlock()
	retry := executor.BeginCodexRepair(ctx, err)
	if !executor.CodexRepairActive(ctx) {
		return false, err
	}
	if trace := b.trace.Load(); trace != nil && trace.collect {
		trace.mu.Lock()
		if trace.data.RepairReason == "" {
			trace.data.RepairReason = "thinking_signature_invalid"
			if clienterror.IsContextValidationFailed(err) {
				trace.data.RepairReason = "context_validation_failed"
			}
		}
		if retry {
			trace.data.RepairRemoved = executor.CodexRepairCount(err)
		} else {
			trace.data.RepairRejectedRoutes++
		}
		trace.mu.Unlock()
	}
	if retry {
		// Count the rejected call once without spending a transient retry.
		gate.noteTraceCall(a.Provider)
		recordProviderRetryGate(ctx, gate)
		return true, nil
	}
	noteRequestTerminalAuth(ctx, a.ID)
	recordRequestRefusedAuth(ctx, a.ID)
	return false, codexRepairRouteError{err}
}
