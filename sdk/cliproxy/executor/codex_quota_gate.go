package executor

import (
	"context"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
)

type codexQuotaObserverKey struct{}

// CodexQuotaOutcome distinguishes a legacy unhandled rejection from an
// authoritative observer's decision not to write a reset cooldown.
type CodexQuotaOutcome uint8

const (
	CodexQuotaNotObserved CodexQuotaOutcome = iota
	CodexQuotaUnhandled
	CodexQuotaHandled
	// CodexQuotaUnconfirmed includes pending confirmation and completed
	// observations that did not establish a current durable pause.
	CodexQuotaUnconfirmed
)

// WithCodexQuotaObserver associates a native adapter's typed evidence with its
// already selected auth. Management and client HTTP cannot install a callback.
func WithCodexQuotaObserver(ctx context.Context, observe func(resource.CodexQuotaRejection) bool) context.Context {
	var outcome func(resource.CodexQuotaRejection) CodexQuotaOutcome
	if observe != nil {
		outcome = func(rejection resource.CodexQuotaRejection) CodexQuotaOutcome {
			if observe(rejection) {
				return CodexQuotaHandled
			}
			return CodexQuotaUnhandled
		}
	}
	return WithCodexQuotaOutcomeObserver(ctx, outcome)
}

// WithCodexQuotaOutcomeObserver installs the typed observation decision for the
// already selected auth, without deriving the outcome from routing context.
func WithCodexQuotaOutcomeObserver(ctx context.Context, observe func(resource.CodexQuotaRejection) CodexQuotaOutcome) context.Context {
	return context.WithValue(ctx, codexQuotaObserverKey{}, observe)
}

func ObserveCodexQuotaOutcome(ctx context.Context, rejection resource.CodexQuotaRejection) CodexQuotaOutcome {
	observe, _ := ctx.Value(codexQuotaObserverKey{}).(func(resource.CodexQuotaRejection) CodexQuotaOutcome)
	if observe == nil {
		return CodexQuotaNotObserved
	}
	return observe(rejection)
}

func ObserveCodexQuotaRejection(ctx context.Context, rejection resource.CodexQuotaRejection) (installed, handled bool) {
	outcome := ObserveCodexQuotaOutcome(ctx, rejection)
	return outcome != CodexQuotaNotObserved, outcome == CodexQuotaHandled
}
