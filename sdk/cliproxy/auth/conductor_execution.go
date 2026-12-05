package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	cliproxysession "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	log "github.com/sirupsen/logrus"
)

func (m *Manager) streamReplayStageExhausted(providers []string, model string, excluded []string) bool {
	if m == nil || len(excluded) == 0 {
		return false
	}
	excludedSet := make(map[string]struct{}, len(excluded))
	for _, authID := range excluded {
		authID = strings.TrimSpace(authID)
		if authID != "" {
			excludedSet[authID] = struct{}{}
		}
	}
	providerSet := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		providerKey := canonicalSchedulingProvider(provider)
		if providerKey != "" {
			providerSet[providerKey] = struct{}{}
		}
	}
	if len(providerSet) == 0 {
		return false
	}
	model = strings.TrimSpace(model)
	registryRef := registry.GetGlobalRegistry()
	m.mu.RLock()
	defer m.mu.RUnlock()
	matched := 0
	for _, auth := range m.auths {
		if auth == nil {
			continue
		}
		if _, ok := providerSet[canonicalSchedulingProvider(auth.Provider)]; !ok {
			continue
		}
		if model != "" && !registryRef.ClientSupportsModel(auth.ID, model) {
			continue
		}
		matched++
		if _, seen := excludedSet[auth.ID]; !seen {
			return false
		}
	}
	return matched > 0
}

func (m *Manager) newUpstreamAttemptContext(ctx context.Context) context.Context {
	ctx = logging.WithFreshResponseHeadersHolder(ctx)
	if RequestScopedErrorConfigFromContext(ctx) == nil {
		ctx = WithRequestScopedErrorConfig(ctx, m.runtimeConfigSnapshot())
	}
	return cliproxyexecutor.WithUpstreamAttemptTracker(ctx)
}

func newUpstreamAttemptContext(ctx context.Context) context.Context {
	ctx = logging.WithFreshResponseHeadersHolder(ctx)
	return cliproxyexecutor.WithUpstreamAttemptTracker(ctx)
}

func claudeOAuthRequestCancellation(ctx context.Context, auth *Auth, err error) error {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), "claude") || !strings.EqualFold(strings.TrimSpace(auth.Attributes["auth_kind"]), "oauth") {
		return nil
	}
	if ctx != nil && errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err()
	}
	if errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

type upstreamAttemptProviderContextKey struct{}

func withUpstreamAttemptProvider(ctx context.Context, provider string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	provider = strings.TrimSpace(provider)
	if provider == "" {
		return ctx
	}
	return context.WithValue(ctx, upstreamAttemptProviderContextKey{}, provider)
}

func upstreamAttemptProviderFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	provider, _ := ctx.Value(upstreamAttemptProviderContextKey{}).(string)
	return strings.TrimSpace(provider)
}

type upstreamExecutionAttemptError struct {
	cause    error
	provider string
}

func (e *upstreamExecutionAttemptError) Error() string {
	if e == nil || e.cause == nil {
		return ""
	}
	return e.cause.Error()
}

func (e *upstreamExecutionAttemptError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (e *upstreamExecutionAttemptError) Headers() http.Header {
	if e == nil || e.cause == nil {
		return nil
	}
	var he interface{ Headers() http.Header }
	if errors.As(e.cause, &he) && he != nil {
		return he.Headers()
	}
	return nil
}

func markUpstreamExecutionAttempt(err error) error {
	return markUpstreamExecutionAttemptWithProvider(err, "")
}

func markUpstreamExecutionAttemptWithProvider(err error, provider string) error {
	if err == nil {
		return nil
	}
	provider = strings.TrimSpace(provider)
	if existingProvider := upstreamAttemptProviderFromError(err); existingProvider != "" || hasUpstreamExecutionAttempt(err) {
		if provider != "" && existingProvider == "" {
			var marked *upstreamExecutionAttemptError
			if errors.As(err, &marked) && marked != nil {
				marked.provider = provider
			}
		}
		return err
	}
	return &upstreamExecutionAttemptError{cause: err, provider: provider}
}

func markUpstreamExecutionAttemptFromContext(ctx context.Context, err error) error {
	if err != nil && cliproxyexecutor.InferenceAdmissionDenied(ctx) {
		return &cliproxyexecutor.InferenceAdmissionError{}
	}
	if err == nil || !cliproxyexecutor.UpstreamAttempted(ctx) || (RequestBudgetEnforced(ctx) && !cliproxyexecutor.BusinessUpstreamAttempted(ctx)) {
		return err
	}
	return markUpstreamExecutionAttemptWithProvider(err, upstreamAttemptProviderFromContext(ctx))
}

func upstreamAttemptProviderFromError(err error) string {
	var marked *upstreamExecutionAttemptError
	if errors.As(err, &marked) && marked != nil {
		return strings.TrimSpace(marked.provider)
	}
	return ""
}

func hasUpstreamExecutionAttempt(err error) bool {
	var marked *upstreamExecutionAttemptError
	return errors.As(err, &marked) && marked != nil
}

func unwrapUpstreamExecutionAttempt(err error) error {
	marked, ok := err.(*upstreamExecutionAttemptError)
	if !ok || marked == nil || marked.cause == nil {
		return err
	}
	return marked.cause
}

func unwrapExecutionBoundaryError(err error) error {
	for err != nil {
		switch wrapped := err.(type) {
		case requestStopError:
			err = wrapped.error
		case schedulerRejectError:
			err = wrapped.error
		case *roundEndedBySchedulerRejectError:
			if wrapped == nil || wrapped.cause == nil {
				return err
			}
			err = wrapped.cause
		case *upstreamExecutionAttemptError:
			if wrapped == nil || wrapped.cause == nil {
				return err
			}
			err = wrapped.cause
		default:
			return err
		}
	}
	return nil
}

func roundPickFailureError(lastErr, upstreamErr, errPick error) error {
	preferred := preferredExecutionAttemptError(lastErr, upstreamErr)
	if isSchedulerRejectError(errPick) {
		return markRoundEndedBySchedulerReject(preferred)
	}
	return preferred
}

func preferredExecutionAttemptError(fallback, upstream error) error {
	if errors.Is(fallback, context.Canceled) || errors.Is(fallback, context.DeadlineExceeded) || isSessionAffinityRetryError(fallback) {
		return fallback
	}
	if upstream == nil {
		return fallback
	}
	var exhausted *homeRetryRoundExhaustedError
	if errors.As(fallback, &exhausted) && exhausted != nil {
		upstream = unwrapUpstreamExecutionAttempt(upstream)
		var previousRound *homeRetryRoundExhaustedError
		if errors.As(upstream, &previousRound) && previousRound != nil && previousRound.cause != nil {
			upstream = previousRound.cause
		}
		// Keep the current Home round marker because it owns authoritative retry timing.
		preferred := *exhausted
		preferred.cause = upstream
		return markUpstreamExecutionAttempt(&preferred)
	}
	return markUpstreamExecutionAttempt(upstream)
}

func (m *Manager) normalizeSessionAffinityNeverTerminalError(err error, providers []string, model string, opts cliproxyexecutor.Options) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if isRequestTerminatedError(err) || isRequestStopError(err) || isSchedulerRejectError(err) || isRequestInvalidError(err) || isSessionAffinityRetryError(err) {
		return err
	}
	var authErr *Error
	if errors.As(err, &authErr) && authErr != nil {
		switch authErr.Code {
		case "session_auth_unavailable", "auth_not_found", "auth_unavailable", "model_cooldown", "provider_not_found", "executor_not_found":
			return err
		}
	}
	var cooldownErr *modelCooldownError
	if errors.As(err, &cooldownErr) && cooldownErr != nil {
		return err
	}
	affinity, ok := m.Selector().(*SessionAffinitySelector)
	if !ok || affinity == nil || !affinity.rebindOnNever {
		return err
	}
	if _, okBound := affinity.boundAuthForRequest(providers, model, opts); !okBound {
		return err
	}
	rerr := resultErrorFromError(err)
	if shouldRebindSessionAffinityOnError(rerr) {
		return err
	}
	if shouldSkipCredentialCooldown(rerr) && !isTransientTransportResultError(rerr) && !isConnectionLifecycleResultError(rerr) {
		return err
	}
	return &Error{
		Code:       "session_auth_retry",
		Message:    "bound session credential is transiently unavailable",
		Retryable:  true,
		HTTPStatus: http.StatusServiceUnavailable,
	}
}

// Execute performs a non-streaming execution using the configured selector and executor.
// It supports multiple providers for the same model and round-robins the starting provider per model.
func isOpenAIImageExecutionOptions(opts cliproxyexecutor.Options) bool {
	return strings.EqualFold(strings.TrimSpace(opts.SourceFormat.String()), "openai-image")
}

func (m *Manager) Execute(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	scope := m.beginInFlight("")
	defer func() { scope.end() }()
	ctx = cliproxyexecutor.WithRequestProxyURL(ctx, opts.ProxyURL)
	req, opts = cliproxysession.Enrich(req, opts)
	ctx = WithCodexClientRequest(ctx, isOpenAIImageExecutionOptions(opts) || IsCodexClientRequest(ctx, opts.Headers))
	ctx = coreusage.CaptureIdentity(ctx)
	ctx = contextWithInFlightScope(ctx, scope)
	ctx, opts = m.setupRequestBudget(ctx, req, opts)
	ctx = withRequestTerminalAuths(m.withFrozenProviderRetries(ctx))
	normalized := m.normalizeProviders(providers)
	if len(normalized) == 0 {
		return cliproxyexecutor.Response{}, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	opts, pinnedThread, errThread := withClaudeThreadAuth(ctx, normalized, req, opts)
	if errThread != nil {
		return cliproxyexecutor.Response{}, errThread
	}
	if RequestBudgetEnforced(ctx) {
		if m.HomeEnabled() {
			if unlock := m.lockHomeWebsocketSession(ctx, opts); unlock != nil {
				defer unlock()
			}
		}
		if PersistentRetryPilot(ctx) {
			defer m.releasePilotAdmission(requestBudgetFromContext(ctx))
		}
		response, err := runScheduledExecution(m, ctx, normalized, req, opts, nil, func(ctx context.Context, opts cliproxyexecutor.Options, round, retryLimit int, homeLimit *int) (cliproxyexecutor.Response, error) {
			_, maxCredentials, _ := m.retrySettings()
			if m.HomeEnabled() {
				return m.executeHomeOnce(ctx, normalized, req, opts, false, maxCredentials, homeLimit, round)
			}
			return m.executeMixedOnce(ctx, normalized, req, opts, maxCredentials, round, retryLimit)
		})
		return response, scheduledExecutionBoundaryError(ctx, err, pinnedThread)
	}
	if m.HomeEnabled() {
		resp, errHome := m.executeHome(ctx, normalized, req, opts, false)
		if pinnedThread && errHome != nil && !isRequestStopError(errHome) {
			return resp, claudeThreadReplayError(unwrapExecutionBoundaryError(errHome))
		}
		return resp, unwrapExecutionBoundaryError(errHome)
	}

	defaultRequestRetry, maxRetryCredentials, maxWait := m.retrySettings()
	if limit := m.configuredUpstreamErrorRetryLimit(); limit != -2 {
		if limit < 0 {
			defaultRequestRetry = int(^uint(0) >> 1)
		} else if limit > defaultRequestRetry {
			defaultRequestRetry = limit
		}
	}
	if streamReplayDisabled(ctx) {
		defaultRequestRetry = 0
	}

	var lastErr error
	var preferredUpstreamErr error
	var selectionCooldownDeadline time.Time
	var terminalRoundRejectedByScheduler bool
	retryModel := authSelectionModelFromOptions(opts, req.Model)
	continuitySession := ensureContinuitySession(ctx, &opts)
	if continuitySession.terminated {
		termErr := continuitySession.terminalErr
		if termErr == nil {
			termErr = &Error{Code: "continuity_terminated", Message: "continuity terminated"}
		}
		return cliproxyexecutor.Response{}, markContinuityTerminatedError(termErr)
	}
	for attempt := 0; ; attempt++ {
		if m.continuityDeadlineExceeded(continuitySession) {
			continuitySession.budgetExhausted = true
			continuitySession.terminated = true
			break
		}
		roundAttempted := make(map[string]struct{})
		roundOpts := withAttemptedAuthTracker(opts, roundAttempted)
		previousErr := lastErr
		resp, errExec := m.executeMixedOnce(ctx, normalized, req, roundOpts, maxRetryCredentials, attempt, defaultRequestRetry)
		if len(roundAttempted) > 0 {
			continuitySession.priorAttemptSeen = true
		}
		if errExec == nil {
			continuitySession.priorAttemptSeen = true
			return resp, nil
		}
		if isRequestTerminatedError(errExec) || isRequestStopError(errExec) {
			return cliproxyexecutor.Response{}, unwrapExecutionBoundaryError(errExec)
		}
		if previousErr != nil && isCredentialSelectionFailure(errExec) && !isSchedulerRejectError(errExec) {
			// Preserve the upstream error for the response, not as proof that
			// the current selection failure still has a recoverable route.
			wait, shouldRetry := m.retryAfterSelectionFailure(ctx, opts, errExec, previousErr, attempt, normalized, retryModel, maxWait, -1, defaultRequestRetry, roundAttempted)
			if !shouldRetry {
				lastErr = previousErr
				break
			}
			lastErr = previousErr
			if preferredUpstreamErr == nil {
				preferredUpstreamErr = previousErr
			}
			if errWait := waitForCooldown(ctx, wait, maxWait); errWait != nil {
				return cliproxyexecutor.Response{}, errWait
			}
			continue
		}
		upstreamAttempted := hasUpstreamExecutionAttempt(errExec)
		if !continuitySession.priorAttemptSeen && lastErr == nil && preferredUpstreamErr == nil && !upstreamAttempted && isPreAdmissionContinuityError(errExec) {
			outcome, errContinuity := m.runCodexContinuityGate(ctx, continuitySession, "pre_admission", normalized, retryModel, opts, attempt, false, defaultRequestRetry)
			if errContinuity != nil {
				return cliproxyexecutor.Response{}, errContinuity
			}
			if outcome == continuityOutcomeReady {
				if continuitySession.waitedLastGate {
					continuitySession.immediateReadyRetries = 0
					attempt--
					continue
				}
				continuitySession.immediateReadyRetries++
				if continuitySession.immediateReadyRetries <= 1 {
					attempt--
					continue
				}
			}
		}
		if isSchedulerRejectError(errExec) {
			if lastErr == nil && preferredUpstreamErr == nil {
				return cliproxyexecutor.Response{}, unwrapExecutionBoundaryError(errExec)
			}
			terminalRoundRejectedByScheduler = true
			break
		}
		terminalRoundRejectedByScheduler = hasRoundEndedBySchedulerReject(errExec)
		observeSelectionCooldownDeadline(&selectionCooldownDeadline, errExec, time.Now())
		continuitySession.priorAttemptSeen = true
		if upstreamAttempted {
			preferredUpstreamErr = errExec
		}
		lastErr = errExec
		if upstreamAttempted && m.isCodexAttemptFailure(errExec, roundAttempted) {
			eligibility := authSelectionEligibilityForRequest(ctx, opts)
			pinnedAuthID := pinnedAuthIDFromMetadata(opts.Metadata)
			if _, okContinuity := m.canRunCodexContinuity(ctx, normalized); okContinuity &&
				isPositiveQuotaRejectionError(errExec) && !terminalFailureBlocksRedispatch(errExec) {
				if !m.retryAllowedForRequest(ctx, attempt, normalized, retryModel, eligibility, pinnedAuthID, defaultRequestRetry, opts.Headers) {
					continuitySession.terminated = true
					break
				}
				outcome, errContinuity := m.runCodexContinuityGate(ctx, continuitySession, "pre_output_429", normalized, retryModel, opts, attempt+1, true, defaultRequestRetry)
				if errContinuity != nil {
					return cliproxyexecutor.Response{}, errContinuity
				}
				if outcome == continuityOutcomeReady {
					continuitySession.immediateReadyRetries = 0
					continue
				}
				break
			}
		}
		if continuitySession.terminated || continuitySession.budgetExhausted || (!m.HomeEnabled() && maxRetryCredentials > 0 && defaultRequestRetry == 0) {
			break
		}
		wait, shouldRetry := m.shouldRetryAfterErrorWithAttempted(ctx, opts, errExec, attempt, normalized, retryModel, maxWait, -1, defaultRequestRetry, roundAttempted)
		if !shouldRetry {
			break
		}
		exceeded, errWait := m.waitForContinuityBoundedCooldown(ctx, continuitySession, wait, maxWait)
		if errWait != nil {
			return cliproxyexecutor.Response{}, errWait
		}
		if exceeded {
			break
		}
	}
	if lastErr == nil && continuitySession.terminated {
		termErr := continuitySession.terminalErr
		if termErr == nil {
			termErr = &Error{Code: "continuity_terminated", Message: "continuity terminated"}
		}
		return cliproxyexecutor.Response{}, markContinuityTerminatedError(termErr)
	}
	if lastErr != nil {
		if ctx != nil {
			if errCtx := ctx.Err(); errCtx != nil {
				return cliproxyexecutor.Response{}, errCtx
			}
		}
		lastErr = preferredExecutionAttemptError(lastErr, preferredUpstreamErr)
		lastErr = unwrapExecutionBoundaryError(lastErr)
		lastErr = m.normalizeSessionAffinityNeverTerminalError(lastErr, normalized, retryModel, opts)
		if !terminalRoundRejectedByScheduler && !continuitySession.terminated && hasAntigravityProvider(normalized) && shouldAttemptAntigravityCreditsFallback(m, lastErr, normalized) {
			if resp, ok, errCredits := m.tryAntigravityCreditsExecute(ctx, req, opts); errCredits != nil {
				return cliproxyexecutor.Response{}, errCredits
			} else if ok {
				return resp, nil
			}
		}
		lastErr = m.annotatePoolCooldownTerminalError(ctx, normalized, retryModel, opts, lastErr, selectionCooldownDeadline)
		if pinnedThread {
			lastErr = claudeThreadReplayError(lastErr)
		}
		if continuitySession.terminated {
			continuitySession.terminalErr = lastErr
			lastErr = markContinuityTerminatedError(lastErr)
		}
		return cliproxyexecutor.Response{}, lastErr
	}
	errFinal := error(&Error{Code: "auth_not_found", Message: "no auth available"})
	if pinnedThread {
		errFinal = claudeThreadReplayError(errFinal)
	}
	return cliproxyexecutor.Response{}, errFinal
}

// It supports multiple providers for the same model and round-robins the starting provider per model.
func (m *Manager) ExecuteCount(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	scope := m.beginInFlight("")
	defer func() { scope.end() }()
	ctx = cliproxyexecutor.WithRequestProxyURL(ctx, opts.ProxyURL)
	req, opts = cliproxysession.Enrich(req, opts)
	ctx = WithCodexClientRequest(ctx, IsCodexClientRequest(ctx, opts.Headers))
	ctx = coreusage.CaptureIdentity(ctx)
	ctx = contextWithInFlightScope(ctx, scope)
	normalized := m.normalizeProviders(providers)
	if len(normalized) == 0 {
		return cliproxyexecutor.Response{}, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	ctx = withRequestTerminalAuths(m.withFrozenProviderRetries(ctx))
	if m.HomeEnabled() {
		resp, errHome := m.executeHome(ctx, normalized, req, opts, true)
		return resp, unwrapExecutionBoundaryError(errHome)
	}

	defaultRequestRetry, maxRetryCredentials, maxWait := m.retrySettings()
	if limit := m.configuredUpstreamErrorRetryLimit(); limit != -2 {
		if limit < 0 {
			defaultRequestRetry = int(^uint(0) >> 1)
		} else if limit > defaultRequestRetry {
			defaultRequestRetry = limit
		}
	}
	var lastErr error
	var preferredUpstreamErr error
	var selectionCooldownDeadline time.Time
	retryModel := authSelectionModelFromOptions(opts, req.Model)
	for attempt := 0; ; attempt++ {
		roundAttempted := make(map[string]struct{})
		roundOpts := withAttemptedAuthTracker(opts, roundAttempted)
		previousErr := lastErr
		resp, errExec := m.executeCountMixedOnce(ctx, normalized, req, roundOpts, maxRetryCredentials, attempt, defaultRequestRetry)
		if errExec == nil {
			return resp, nil
		}
		if isRequestTerminatedError(errExec) || isRequestStopError(errExec) {
			return cliproxyexecutor.Response{}, unwrapExecutionBoundaryError(errExec)
		}
		if previousErr != nil && isCredentialSelectionFailure(errExec) && !isSchedulerRejectError(errExec) {
			wait, shouldRetry := m.retryAfterSelectionFailure(ctx, opts, errExec, previousErr, attempt, normalized, retryModel, maxWait, -1, defaultRequestRetry, roundAttempted)
			if !shouldRetry {
				lastErr = previousErr
				break
			}
			lastErr = previousErr
			if preferredUpstreamErr == nil {
				preferredUpstreamErr = previousErr
			}
			if errWait := waitForCooldown(ctx, wait, maxWait); errWait != nil {
				return cliproxyexecutor.Response{}, errWait
			}
			continue
		}
		if isSchedulerRejectError(errExec) {
			if lastErr == nil && preferredUpstreamErr == nil {
				return cliproxyexecutor.Response{}, unwrapExecutionBoundaryError(errExec)
			}
			break
		}
		observeSelectionCooldownDeadline(&selectionCooldownDeadline, errExec, time.Now())
		if hasUpstreamExecutionAttempt(errExec) {
			preferredUpstreamErr = errExec
		}
		lastErr = errExec
		if !m.HomeEnabled() && maxRetryCredentials > 0 && defaultRequestRetry == 0 {
			break
		}
		wait, shouldRetry := m.shouldRetryAfterErrorWithAttempted(ctx, opts, errExec, attempt, normalized, retryModel, maxWait, -1, defaultRequestRetry, roundAttempted)
		if !shouldRetry {
			break
		}
		if errWait := waitForCooldown(ctx, wait, maxWait); errWait != nil {
			return cliproxyexecutor.Response{}, errWait
		}
	}
	if lastErr != nil {
		if ctx != nil {
			if errCtx := ctx.Err(); errCtx != nil {
				return cliproxyexecutor.Response{}, errCtx
			}
		}
		lastErr = preferredExecutionAttemptError(lastErr, preferredUpstreamErr)
		lastErr = unwrapExecutionBoundaryError(lastErr)
		lastErr = m.normalizeSessionAffinityNeverTerminalError(lastErr, normalized, retryModel, opts)
		lastErr = m.annotatePoolCooldownTerminalError(ctx, normalized, retryModel, opts, lastErr, selectionCooldownDeadline)
		return cliproxyexecutor.Response{}, lastErr
	}
	return cliproxyexecutor.Response{}, &Error{Code: "auth_not_found", Message: "no auth available"}
}

// ExecuteStream performs a streaming execution using the configured selector and executor.
// It supports multiple providers for the same model and round-robins the starting provider per model.
func (m *Manager) ExecuteStream(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (result *cliproxyexecutor.StreamResult, err error) {
	scope := m.beginInFlight("")
	defer func() {
		var releaseAdmission func()
		if PersistentRetryPilot(ctx) {
			// Recovery rounds and the resulting stream share one admission.
			b := requestBudgetFromContext(ctx)
			releaseAdmission = func() { m.releasePilotAdmission(b) }
		}
		result = wrapInFlightStreamResult(result, scope, ctx, releaseAdmission)
	}()
	ctx = cliproxyexecutor.WithRequestProxyURL(ctx, opts.ProxyURL)
	req, opts = cliproxysession.Enrich(req, opts)
	ctx = WithCodexClientRequest(ctx, isOpenAIImageExecutionOptions(opts) || IsCodexClientRequest(ctx, opts.Headers))
	ctx = coreusage.CaptureIdentity(ctx)
	ctx = contextWithInFlightScope(ctx, scope)
	ctx, opts = m.setupRequestBudget(ctx, req, opts)
	ctx = withRequestTerminalAuths(m.withFrozenProviderRetries(ctx))
	if m.HomeEnabled() {
		if unlockSession := m.lockHomeWebsocketSession(ctx, opts); unlockSession != nil {
			defer unlockSession()
		}
	}
	normalized := m.normalizeProviders(providers)
	if streamReplayDisabled(ctx) {
		if replayState := streamReplayStateFromContext(ctx); replayState != nil {
			ctx = withStreamReplayState(ctx, replayState)
			if m.configuredUpstreamErrorRetryLimit() == -1 {
				normalized = replayState.filterProviders(normalized)
			}
		}
	}
	if len(normalized) == 0 {
		return nil, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	opts, pinnedThread, errThread := withClaudeThreadAuth(ctx, normalized, req, opts)
	if errThread != nil {
		return nil, errThread
	}

	if RequestBudgetEnforced(ctx) {
		return m.executeScheduledStream(ctx, normalized, req, opts, pinnedThread)
	}

	defaultRequestRetry, maxRetryCredentials, maxWait := m.retrySettings()
	// A replay is one unit in the request-wide upstream retry budget. Do not
	// add a second legacy request-retry round around the replayed execution,
	// otherwise a finite upstream limit can be exceeded by nested loops.
	if streamReplayDisabled(ctx) {
		defaultRequestRetry = 0
	}
	if !streamReplayDisabled(ctx) && streamReplayCoordinatorFromContext(ctx) == nil && !m.HomeEnabled() && !streamReplayForbidden(opts) {
		replayProviders := append([]string(nil), normalized...)
		replayReq := req
		replayReq.Payload = bytes.Clone(req.Payload)
		replayOpts := opts
		replayOpts.Headers = cloneRequestHeaders(opts.Headers)
		replayOpts.Query = cloneStreamReplayQuery(opts.Query)
		replayOpts.OriginalRequest = bytes.Clone(opts.OriginalRequest)
		replayOpts.Metadata = cloneRequestMetadata(opts.Metadata)
		var replayState *streamReplayState
		ctx, replayState = bindStreamReplayState(ctx, &opts)
		// Keep the cloned replay opts on the same state pointer so nested
		// ExecuteStream calls and HTTP bootstrap retries share sticky recovery.
		replayOpts.Metadata = storeStreamReplayStateMetadata(replayOpts.Metadata, replayState)
		replayState.setReplayScope(replayProviders, authSelectionModelFromOptions(replayOpts, replayReq.Model))
		ctx = withStreamReplayCoordinator(ctx, func(replayCtx context.Context, cause error) (*cliproxyexecutor.StreamResult, error) {
			limit := m.configuredUpstreamErrorRetryLimit()
			if limit == -2 {
				limit, _, _ = m.retrySettings()
				if limit < 0 {
					limit = 0
				}
			}
			for {
				replayState.syncExcludedFromContext(replayCtx)
				if limit >= 0 && int(replayState.attempts.Load()) >= limit {
					return nil, cause
				}
				replayAttempt := int(replayState.attempts.Add(1))
				childCtx := withStreamReplayAttempt(withStreamReplayDisabled(replayCtx), replayAttempt)
				childCtx = withStreamReplayState(childCtx, replayState)
				childCtx = withStreamReplayExcludedAuthIDs(childCtx, replayState.excludedAuthIDs())
				stageProviders := replayState.filterProviders(replayProviders)
				result, errReplay := m.ExecuteStream(childCtx, stageProviders, replayReq, replayOpts)
				if errReplay == nil {
					return result, nil
				}
				// ExecuteStream failures (including inference admission) also
				// note exclusions inside executeStreamMixedOnce; sync here so
				// stage accounting sees them before the next ladder decision.
				replayState.syncExcludedFromContext(childCtx)
				if authID := selectedAuthIDFromMetadata(replayOpts.Metadata); authID != "" {
					replayState.noteExcluded(authID)
				}
				stageModel := authSelectionModelFromOptions(replayOpts, replayReq.Model)
				exhaustionProviders := replayState.exhaustionProviders(replayProviders)
				stageExhausted := m.streamReplayStageExhausted(exhaustionProviders, stageModel, replayState.excludedAuthIDs())
				if limit == -1 && stageExhausted &&
					(isCredentialSelectionFailure(errReplay) || isInferenceAdmissionFailure(errReplay)) &&
					replayState.advanceOnAuthExhaustion() {
					replayState.attempts.Add(-1)
					continue
				}
				if isInferenceAdmissionFailure(errReplay) {
					return nil, errReplay
				}
				if !isCredentialSelectionFailure(errReplay) {
					return nil, errReplay
				}
				return nil, cause
			}
		})
	}

	if limit := m.configuredUpstreamErrorRetryLimit(); limit != -2 {
		if limit < 0 {
			defaultRequestRetry = int(^uint(0) >> 1)
		} else if limit > defaultRequestRetry {
			defaultRequestRetry = limit
		}
	}
	// Replay executions consume the request-wide upstream retry budget. Keep
	// the legacy retry loop disabled after applying the configured limit above;
	// otherwise one replay can start an additional retry round and exceed the
	// finite budget.
	if streamReplayDisabled(ctx) {
		defaultRequestRetry = 0
	}

	var lastErr error
	var preferredUpstreamErr error
	var selectionCooldownDeadline time.Time
	var terminalRoundRejectedByScheduler bool
	homeRetryLimit := -1
	retryModel := authSelectionModelFromOptions(opts, req.Model)
	continuitySession := ensureContinuitySession(ctx, &opts)
	if continuitySession.terminated {
		termErr := continuitySession.terminalErr
		if termErr == nil {
			termErr = &Error{Code: "continuity_terminated", Message: "continuity terminated"}
		}
		termErr = markContinuityTerminatedError(termErr)
		var bootstrapErr *streamBootstrapError
		if errors.As(termErr, &bootstrapErr) && bootstrapErr != nil {
			return streamErrorResult(bootstrapErr.Headers(), termErr), nil
		}
		return nil, termErr
	}
	_, shareStreamAttempts := m.canRunCodexContinuity(ctx, normalized)
	attempt := 0
	if shareStreamAttempts {
		attempt = continuitySession.codexAttemptsUsed
	}
	retryRoundPending := false
	retryRoundWaited := false
	for {
		if m.continuityDeadlineExceeded(continuitySession) {
			continuitySession.budgetExhausted = true
			continuitySession.terminated = true
			break
		}
		roundAttempted := make(map[string]struct{})
		roundOpts := withAttemptedAuthTracker(opts, roundAttempted)
		previousErr := lastErr
		continuitySession.setLastStreamContext(normalized, req.Model, opts)
		continuitySession.setLastStreamProvider("")
		result, errStream := m.executeStreamMixedOnce(ctx, normalized, req, roundOpts, maxRetryCredentials, &homeRetryLimit, attempt, defaultRequestRetry)
		if len(roundAttempted) > 0 {
			continuitySession.priorAttemptSeen = true
		}
		if errStream == nil {
			continuitySession.priorAttemptSeen = true
			return result, nil
		}
		// A retry round may have no immediately eligible credential after the
		// previous upstream attempt put every credential into cooldown. Preserve
		// that real upstream error instead of replacing it with the selector's
		// synthetic auth_not_found/auth_unavailable result — but under an
		// explicit upstream retry policy keep waiting for cooldown recovery
		// instead of surfacing a premature 429 to the Codex client.
		if !m.HomeEnabled() && previousErr != nil && isCredentialSelectionFailure(errStream) &&
			!isSchedulerRejectError(errStream) && !isRequestTerminatedError(errStream) && !isRequestStopError(errStream) {
			wait, shouldRetry := m.retryAfterSelectionFailure(ctx, opts, errStream, previousErr, attempt, normalized, retryModel, maxWait, homeRetryLimit, defaultRequestRetry, roundAttempted)
			if !shouldRetry {
				// Preserve the final boundary cleanup and scheduler fallback guard.
				lastErr = previousErr
				break
			}
			if errWait := waitForCooldown(ctx, wait, maxWait); errWait != nil {
				return nil, errWait
			}
			lastErr = previousErr
			if preferredUpstreamErr == nil {
				preferredUpstreamErr = previousErr
			}
			attempt++
			continue
		}
		if !m.HomeEnabled() {
			observeSelectionCooldownDeadline(&selectionCooldownDeadline, errStream, time.Now())
		}
		upstreamAttempted := hasUpstreamExecutionAttempt(errStream)
		if upstreamAttempted {
			preferredUpstreamErr = errStream
		}
		if m.HomeEnabled() && retryRoundPending {
			if wait, okWait := pendingHomeRetryRoundDelay(errStream, maxWait, &homeRetryLimit, pinnedAuthIDFromMetadata(opts.Metadata) == ""); okWait && m.homeRetryAllowed(attempt-1, homeRetryLimit) {
				if retryRoundWaited {
					errOut := unwrapExecutionBoundaryError(errStream)
					if pinnedThread && !isRequestStopError(errStream) {
						errOut = claudeThreadReplayError(errOut)
					}
					return nil, errOut
				}
				if errWait := waitForCooldown(ctx, wait, maxWait); errWait != nil {
					return nil, errWait
				}
				retryRoundWaited = true
				continue
			}
		}
		retryRoundPending = false
		retryRoundWaited = false
		if isRequestTerminatedError(errStream) || isRequestStopError(errStream) {
			return nil, unwrapExecutionBoundaryError(errStream)
		}
		if !continuitySession.priorAttemptSeen && lastErr == nil && preferredUpstreamErr == nil && !upstreamAttempted && isPreAdmissionContinuityError(errStream) {
			outcome, errContinuity := m.runCodexContinuityGate(ctx, continuitySession, "pre_admission", normalized, retryModel, opts, attempt, false, defaultRequestRetry)
			if errContinuity != nil {
				return nil, errContinuity
			}
			if outcome == continuityOutcomeReady {
				if continuitySession.waitedLastGate {
					continuitySession.immediateReadyRetries = 0
					continue
				}
				continuitySession.immediateReadyRetries++
				if continuitySession.immediateReadyRetries <= 1 {
					continue
				}
			}
		}
		if isSchedulerRejectError(errStream) {
			if lastErr == nil && preferredUpstreamErr == nil {
				return nil, unwrapExecutionBoundaryError(errStream)
			}
			terminalRoundRejectedByScheduler = true
			break
		}
		continuitySession.priorAttemptSeen = true
		terminalRoundRejectedByScheduler = hasRoundEndedBySchedulerReject(errStream)
		lastErr = errStream
		if upstreamAttempted && m.isCodexAttemptFailure(errStream, roundAttempted) {
			eligibility := authSelectionEligibilityForRequest(ctx, opts)
			pinnedAuthID := pinnedAuthIDFromMetadata(opts.Metadata)
			if _, okContinuity := m.canRunCodexContinuity(ctx, normalized); okContinuity &&
				isPositiveQuotaRejectionError(errStream) && !terminalFailureBlocksRedispatch(errStream) {
				if !m.retryAllowedForRequest(ctx, attempt, normalized, retryModel, eligibility, pinnedAuthID, defaultRequestRetry, opts.Headers) {
					continuitySession.terminated = true
					break
				}
				outcome, errContinuity := m.runCodexContinuityGate(ctx, continuitySession, "pre_output_429", normalized, retryModel, opts, attempt+1, true, defaultRequestRetry)
				if errContinuity != nil {
					return nil, errContinuity
				}
				if outcome == continuityOutcomeReady {
					continuitySession.immediateReadyRetries = 0
					attempt++
					continuitySession.codexAttemptsUsed++
					continue
				}
				break
			}
		}
		if continuitySession.terminated || continuitySession.budgetExhausted || (!m.HomeEnabled() && maxRetryCredentials > 0 && defaultRequestRetry == 0) {
			break
		}
		wait, shouldRetry := m.shouldRetryAfterErrorWithAttempted(ctx, opts, errStream, attempt, normalized, retryModel, maxWait, homeRetryLimit, defaultRequestRetry, roundAttempted)
		if !shouldRetry {
			break
		}
		exceeded, errWait := m.waitForContinuityBoundedCooldown(ctx, continuitySession, wait, maxWait)
		if errWait != nil {
			return nil, errWait
		}
		if exceeded {
			break
		}
		attempt++
		if shareStreamAttempts && m.isCodexAttemptFailure(errStream, roundAttempted) {
			continuitySession.codexAttemptsUsed++
		}
		retryRoundPending = m.HomeEnabled()
		retryRoundWaited = false
	}
	if lastErr == nil && continuitySession.terminated {
		termErr := continuitySession.terminalErr
		if termErr == nil {
			termErr = &Error{Code: "continuity_terminated", Message: "continuity terminated"}
		}
		termErr = markContinuityTerminatedError(termErr)
		var bootstrapErr *streamBootstrapError
		if errors.As(termErr, &bootstrapErr) && bootstrapErr != nil {
			return streamErrorResult(bootstrapErr.Headers(), termErr), nil
		}
		return nil, termErr
	}
	if lastErr != nil {
		if ctx != nil {
			if errCtx := ctx.Err(); errCtx != nil {
				return nil, errCtx
			}
		}
		if preferredUpstreamErr != nil && (!m.HomeEnabled() || isHomeRetryRoundExhausted(lastErr)) {
			lastErr = preferredExecutionAttemptError(lastErr, preferredUpstreamErr)
		}
		lastErr = unwrapExecutionBoundaryError(lastErr)
		lastErr = m.normalizeSessionAffinityNeverTerminalError(lastErr, normalized, retryModel, opts)
		if !terminalRoundRejectedByScheduler && !continuitySession.terminated && hasAntigravityProvider(normalized) && shouldAttemptAntigravityCreditsFallback(m, lastErr, normalized) {
			if result, ok, errCredits := m.tryAntigravityCreditsExecuteStream(ctx, req, opts); errCredits != nil {
				return nil, errCredits
			} else if ok {
				return result, nil
			}
		}
		if !m.HomeEnabled() {
			lastErr = m.annotatePoolCooldownTerminalError(ctx, normalized, retryModel, opts, lastErr, selectionCooldownDeadline)
		}
		if pinnedThread {
			lastErr = claudeThreadReplayError(lastErr)
		}
		var bootstrapErr *streamBootstrapError
		if errors.As(lastErr, &bootstrapErr) && bootstrapErr != nil {
			streamErr := lastErr
			if continuitySession.terminated {
				continuitySession.terminalErr = lastErr
				streamErr = markContinuityTerminatedError(streamErr)
			}
			return streamErrorResult(bootstrapErr.Headers(), streamErr), nil
		}
		if continuitySession.terminated {
			continuitySession.terminalErr = lastErr
			lastErr = markContinuityTerminatedError(lastErr)
		}
		return nil, lastErr
	}
	errFinal := error(&Error{Code: "auth_not_found", Message: "no auth available"})
	if pinnedThread {
		errFinal = claudeThreadReplayError(errFinal)
	}
	return nil, errFinal
}

type requestToFormatResolver interface {
	RequestToFormat(req cliproxyexecutor.Request, opts cliproxyexecutor.Options) sdktranslator.Format
}

func isRequestTerminatedError(err error) bool {
	var terminated *cliproxyexecutor.RequestTerminatedError
	return (errors.As(err, &terminated) && terminated != nil) || cliproxyexecutor.IsUpstreamWebsocketTurnError(err)
}

func applyRequestAfterAuthInterceptor(ctx context.Context, executor ProviderExecutor, provider string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, requestedModel string) (cliproxyexecutor.Request, cliproxyexecutor.Options, error) {
	if opts.RequestAfterAuthInterceptor == nil {
		return req, opts, nil
	}
	toFormat := requestToFormat(provider, executor, req, opts)
	resp := opts.RequestAfterAuthInterceptor(ctx, cliproxyexecutor.RequestAfterAuthInterceptRequest{
		SourceFormat:   opts.SourceFormat,
		ToFormat:       toFormat,
		Model:          req.Model,
		RequestedModel: requestedModel,
		Stream:         opts.Stream,
		Headers:        cloneRequestHeaders(opts.Headers),
		Body:           req.Payload,
		Metadata:       opts.Metadata,
	})
	opts.Headers = mergeRequestHeaders(opts.Headers, resp.Headers, resp.ClearHeaders)
	if len(resp.Body) > 0 {
		req.Payload = resp.Body
		opts.OriginalRequest = resp.Body
	}
	if path := strings.TrimSpace(resp.Path); path != "" {
		if opts.Metadata == nil {
			opts.Metadata = make(map[string]any, 1)
		} else {
			opts.Metadata = maps.Clone(opts.Metadata)
		}
		opts.Metadata[cliproxyexecutor.RequestPathMetadataKey] = path
	}
	if resp.Terminate {
		return req, opts, &cliproxyexecutor.RequestTerminatedError{
			HTTPStatus: resp.StatusCode,
			Header:     cloneRequestHeaders(resp.ResponseHeaders),
			Body:       bytes.Clone(resp.ResponseBody),
		}
	}
	if len(resp.ClearHeaders) > 0 || len(resp.Body) > 0 {
		evalPayload := opts.OriginalRequest
		if len(evalPayload) == 0 {
			evalPayload = req.Payload
		}
		info, ok := cliproxysession.ExtractSessionInfo(opts.Headers, evalPayload, opts.Metadata)
		if ok && info.SessionID != "" {
			if opts.Metadata == nil {
				opts.Metadata = make(map[string]any, 2)
			}
			opts.Metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey] = cliproxysession.BoundSessionIdentity(info.SessionID)
			if info.ParentSessionID != "" && info.ParentSessionID != info.SessionID {
				opts.Metadata[cliproxyexecutor.ParentSessionIDMetadataKey] = cliproxysession.BoundSessionIdentity(info.ParentSessionID)
			} else {
				delete(opts.Metadata, cliproxyexecutor.ParentSessionIDMetadataKey)
			}
		} else {
			delete(opts.Metadata, cliproxyexecutor.CanonicalSessionIDMetadataKey)
			delete(opts.Metadata, cliproxyexecutor.ParentSessionIDMetadataKey)
			delete(opts.Metadata, cliproxyexecutor.LCPAffinitySessionIDMetadataKey)
		}
	} else if len(resp.Headers) > 0 {
		if info, ok := cliproxysession.ExtractSessionInfo(opts.Headers, nil, opts.Metadata); ok && info.SessionID != "" {
			if opts.Metadata == nil {
				opts.Metadata = make(map[string]any, 2)
			}
			opts.Metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey] = cliproxysession.BoundSessionIdentity(info.SessionID)
			if info.ParentSessionID != "" && info.ParentSessionID != info.SessionID {
				opts.Metadata[cliproxyexecutor.ParentSessionIDMetadataKey] = cliproxysession.BoundSessionIdentity(info.ParentSessionID)
			}
		}
	}
	return req, opts, nil
}

func requestToFormat(provider string, executor ProviderExecutor, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) sdktranslator.Format {
	resolver, ok := executor.(requestToFormatResolver)
	if ok && resolver != nil {
		formatRequestTo := resolver.RequestToFormat(req, opts)
		if formatRequestTo != "" {
			return formatRequestTo
		}
	}
	source := opts.SourceFormat.String()
	if source == "openai-image" || source == "openai-video" || source == "openai-speech" {
		return opts.SourceFormat
	}
	if opts.Alt == "responses/compact" && !opts.Stream {
		return sdktranslator.FormatOpenAIResponse
	}
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "codex":
		return sdktranslator.FormatCodex
	case "xai":
		return sdktranslator.FormatCodex
	case "claude":
		return sdktranslator.FormatClaude
	case "gemini", "vertex", "aistudio":
		return sdktranslator.FormatGemini
	case "kimi", "kimi-ai", "kimi.ai", "kimi.com":
		return sdktranslator.FormatOpenAI
	case "meta":
		return sdktranslator.FormatCodex
	case "antigravity":
		return sdktranslator.FormatAntigravity
	case "devin":
		return sdktranslator.FormatInteractions
	default:
		return sdktranslator.FormatOpenAI
	}
}

func cloneRequestHeaders(src http.Header) http.Header {
	if src == nil {
		return nil
	}
	dst := make(http.Header, len(src))
	for key, values := range src {
		dst[key] = append([]string(nil), values...)
	}
	return dst
}

func mergeRequestHeaders(current, updates http.Header, clear []string) http.Header {
	if updates == nil && len(clear) == 0 {
		return current
	}
	out := cloneRequestHeaders(current)
	if out == nil && (len(updates) > 0 || len(clear) > 0) {
		out = make(http.Header)
	}
	for _, key := range clear {
		out.Del(key)
		for existingKey := range out {
			if strings.EqualFold(existingKey, key) {
				delete(out, existingKey)
			}
		}
	}
	for key, values := range updates {
		out.Del(key)
		for _, value := range values {
			out.Add(key, value)
		}
	}
	return out
}

func executorForAuth(executor ProviderExecutor, auth *Auth) ProviderExecutor {
	if auth.AuthKind() == AuthKindAPIKey {
		if scoped, ok := executor.(APIKeyConfigExecutor); ok {
			return scoped.ForAPIKey()
		}
	}
	return executor
}

// syncPreferredUpstreamError refreshes the error that terminal selection
// will prefer over the last local failure when the attempt error gained a
// trusted retry annotation after its result was recorded.
func syncPreferredUpstreamError(upstreamErr *error, errExec error) {
	if upstreamErr == nil || errExec == nil || !hasUpstreamExecutionAttempt(errExec) {
		return
	}
	// A stream bootstrap wrapper built from an earlier attempt already
	// carries the response headers needed to hand that failure back as an
	// error stream; keep that earlier failure preferred. When the wrapper
	// was built from this same attempt, annotate that wrapper in place
	// instead of replacing it (error values are compared by identity only
	// through reflect here because dynamic types may be uncomparable).
	var bootstrap *streamBootstrapError
	if errors.As(*upstreamErr, &bootstrap) && bootstrap != nil {
		if hint := trustedRetryAfterHint(errExec); hint != nil && *hint > 0 {
			bootstrap.cause = withTrustedRetryAfter(bootstrap.cause, hint)
		}
		return
	}
	*upstreamErr = errExec
}

// afterCredentialLimit is the shared tail after a credential-limit check.
// again asks the sweep to pick once more. Callers inspect err before again:
// a wait failure, the preferred attempt error, or auth_not_found.
func (m *Manager) afterCredentialLimit(ctx context.Context, gate *providerRetryGate, tried map[string]struct{}, model string, lastErr, upstreamErr error) (again bool, err error) {
	again, err = m.rearmSameProviderCredential(ctx, gate, tried, model)
	if err != nil || again {
		return again, err
	}
	if lastErr != nil {
		return false, preferredExecutionAttemptError(lastErr, upstreamErr)
	}
	return false, &Error{Code: "auth_not_found", Message: "no auth available"}
}

func (m *Manager) executeMixedOnce(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, maxRetryCredentials int, retryRound int, defaultRequestRetry int) (cliproxyexecutor.Response, error) {
	if len(providers) == 0 {
		return cliproxyexecutor.Response{}, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	routeModel := authSelectionModelFromOptions(opts, req.Model)
	executionModel, restoreExecutionModel := executionModelForAuthSelection(opts, req.Model)
	opts = ensureRequestedModelMetadata(opts, routeModel)
	if m.providerSchedulingMode(ctx, routeModel) != internalconfig.ProviderSchedulingOff {
		opts = m.scheduleRequestOptions(req, opts)
	}
	homeMode := m.HomeEnabled()
	homeAuthCount := 1
	tried := make(map[string]struct{})
	for _, authID := range streamReplayExcludedAuthIDsFromContext(ctx) {
		if authID = strings.TrimSpace(authID); authID != "" {
			tried[authID] = struct{}{}
		}
	}
	excludeRequestTerminalAuths(ctx, tried)
	if !homeMode {
		for authID := range m.requestRetryRoundExclusions(retryRound, defaultRequestRetry) {
			tried[authID] = struct{}{}
		}
	}
	attempted := make(map[string]struct{})
	var lastErr error
	var upstreamErr error
	var routeReservation *routeReservation
	gate := m.newProviderRetrySweep(ctx)
	gate.bindSweep(retryRound + 1)
	recordProviderRetryGate(ctx, gate)
	var retryModel string
	defer func() { routeReservation.release() }()
	for {
		routeReservation.release()
		routeReservation = nil
		if !gate.consumeBypass() && roundCredentialLimitReached(ctx, attempted, maxRetryCredentials) {
			if again, errLimit := m.afterCredentialLimit(ctx, gate, tried, retryModel, lastErr, upstreamErr); errLimit != nil {
				return cliproxyexecutor.Response{}, errLimit
			} else if again {
				continue
			}
		}
		pickProviders := gate.Narrow(providers)
		if len(pickProviders) == 0 {
			if lastErr != nil {
				return cliproxyexecutor.Response{}, preferredExecutionAttemptError(lastErr, upstreamErr)
			}
			return cliproxyexecutor.Response{}, &Error{Code: "auth_not_found", Message: "no auth available"}
		}
		opts.Metadata = cloneRequestMetadata(opts.Metadata)
		pickOpts := opts
		if homeMode {
			pickOpts = withHomeRetryRound(pickOpts, retryRound)
			pickOpts = withHomeAuthCount(pickOpts, homeAuthCount)
			pickOpts = withHomeExcludedAuthIDs(pickOpts, tried)
		}
		if pin := gate.pinnedAuth(); pin != "" {
			pickOpts = pinProviderRetryAuth(pickOpts, pin)
		}
		auth, executor, provider, errPick := m.pickNextMixedForInference(ctx, pickProviders, routeModel, pickOpts, tried)
		if errPick == nil {
			routeReservation = takeRouteReservation(pickOpts)
			updateInFlightScopeProvider(ctx, provider)
			gate.clearPin()
		}
		if errPick != nil {
			if again, errRearm := m.rearmSameProviderCredential(ctx, gate, tried, retryModel); errRearm != nil {
				return cliproxyexecutor.Response{}, errRearm
			} else if again {
				continue
			}
			if shouldReturnLastErrorOnPickFailure(homeMode, lastErr, errPick) {
				return cliproxyexecutor.Response{}, roundPickFailureError(lastErr, upstreamErr, errPick)
			}
			return cliproxyexecutor.Response{}, errPick
		}

		entry := logEntryWithRequestID(ctx)
		debugLogAuthSelection(entry, auth, provider, routeModel)
		publishSelectedAuthMetadata(opts.Metadata, auth)

		tried[auth.ID] = struct{}{}
		execCtx := ctx
		if rt := m.roundTripperFor(auth); rt != nil {
			execCtx = context.WithValue(execCtx, roundTripperContextKey{}, rt)
			execCtx = context.WithValue(execCtx, "cliproxy.roundtripper", rt)
		}
		execCtx = contextWithRequestedModelAlias(execCtx, pickOpts, routeModel)
		execCtx = coreusage.WithSelectionID(execCtx, selectionIDFromOptions(pickOpts))
		execCtx = m.newUpstreamAttemptContext(execCtx)

		models, pooled, aliasResult, routing := m.preparedExecutionModelsWithAliasForRequest(execCtx, auth, routeModel, req, pickOpts)
		if len(models) == 0 {
			continue
		}
		attempted[auth.ID] = struct{}{}
		var errPrepare error
		auth, errPrepare = m.prepareRequestAuth(execCtx, executor, auth)
		if errPrepare != nil {
			if errCancel := claudeOAuthRequestCancellation(execCtx, auth, errPrepare); errCancel != nil {
				return cliproxyexecutor.Response{}, errCancel
			}
			stateModel := m.selectionModelKeyForAuth(auth, routeModel)
			if stateModel == "" {
				stateModel = canonicalModelKey(routeModel)
			}
			result := Result{AuthID: auth.ID, Provider: provider, Model: stateModel, RouteModel: routeModel, Success: false, Error: resultErrorFromError(errPrepare), Options: pickOpts, AccessToken: authAccessTokenForRequest(execCtx, auth, pickOpts.Headers), RefreshToken: authRefreshToken(auth), CredentialVersion: auth.CredentialVersion, RegistrationEpoch: auth.RegistrationEpoch}
			m.MarkResult(execCtx, result)
			lastErr = errPrepare
			continue
		}
		executor = executorForAuth(executor, auth)
		var authErr error
		didRefreshOnUnauthorized := false
		for _, upstreamModel := range models {
			execCtx = m.newUpstreamAttemptContext(execCtx)
			resultModel := m.stateModelForExecution(auth, routeModel, upstreamModel, pooled)
			execReq := req
			execReq.Model = upstreamModel
			if restoreExecutionModel {
				execReq.Model = executionModel
			}
			execOpts := opts
			if pickOpts.Metadata != nil {
				if canonicalID, ok := pickOpts.Metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey]; ok {
					meta := make(map[string]any, len(execOpts.Metadata)+2)
					for k, v := range execOpts.Metadata {
						meta[k] = v
					}
					meta[cliproxyexecutor.CanonicalSessionIDMetadataKey] = canonicalID
					if parentID, okParent := pickOpts.Metadata[cliproxyexecutor.ParentSessionIDMetadataKey]; okParent && parentID != canonicalID {
						meta[cliproxyexecutor.ParentSessionIDMetadataKey] = parentID
					} else {
						delete(meta, cliproxyexecutor.ParentSessionIDMetadataKey)
					}
					execOpts.Metadata = meta
				}
			}
			payload := execOpts.OriginalRequest
			if len(payload) == 0 {
				payload = execReq.Payload
			}
			execOpts.Metadata = ensureCanonicalSessionMetadata(execOpts.Metadata, execOpts.Headers, payload)
			var errIntercept error
			execReq, execOpts, errIntercept = applyRequestAfterAuthInterceptor(execCtx, executor, provider, execReq, execOpts, requestedModelAliasFromOptions(execOpts, routeModel))
			if errIntercept != nil {
				return cliproxyexecutor.Response{}, errIntercept
			}
			execReq = attachResolvedExecutionModelInfo(routing, execReq, auth, routeModel, upstreamModel, restoreExecutionModel)
			execCtx = withUpstreamAttemptProvider(syncMetadataSessionToContext(execCtx, execOpts.Metadata), provider)
			executionSeq := m.nextExecutionSeq()
			startExec := time.Now()
			businessCtx := m.withBusinessInferenceBudget(execCtx, auth, execReq, execOpts, routeModel)
			resp, errExec := m.executeGateAttempt(businessCtx, executor, auth, execReq, execOpts)
			errExec = markUpstreamExecutionAttemptFromContext(execCtx, errExec)
			durationExec := time.Since(startExec)
			if isBudgetReplayStop(errExec) {
				return cliproxyexecutor.Response{}, preferredExecutionAttemptError(errExec, upstreamErr)
			}
			if errExec != nil {
				if hasUpstreamExecutionAttempt(errExec) {
					upstreamErr = errExec
				}
				if errCtx := execCtx.Err(); errCtx != nil {
					return cliproxyexecutor.Response{}, errCtx
				}
				refreshCtx := newUpstreamAttemptContext(execCtx)
				if refreshed, okRefresh := m.tryRefreshAfterUnauthorized(refreshCtx, auth, errExec, didRefreshOnUnauthorized || !budgetCanRepeat(execCtx), execOpts.Headers); okRefresh {
					auth = refreshed
					didRefreshOnUnauthorized = true
					execCtx = withUpstreamAttemptProvider(m.newUpstreamAttemptContext(execCtx), provider)
					execCtx = syncMetadataSessionToContext(execCtx, execOpts.Metadata)
					executionSeq = m.nextExecutionSeq()
					startRetry := time.Now()
					businessCtx = m.withBusinessInferenceBudget(execCtx, auth, execReq, execOpts, routeModel)
					resp, errExec = m.executeGateAttempt(businessCtx, executor, auth, execReq, execOpts)
					errExec = markUpstreamExecutionAttemptFromContext(execCtx, errExec)
					durationRetry := time.Since(startRetry)
					if errExec != nil {
						if hasUpstreamExecutionAttempt(errExec) {
							upstreamErr = errExec
						}
						warnLogUpstreamFailure(execCtx, entry, provider, upstreamModel, auth, durationRetry, errExec)
						if errCtx := execCtx.Err(); errCtx != nil {
							return cliproxyexecutor.Response{}, errCtx
						}
					}
				} else {
					warnLogUpstreamFailure(execCtx, entry, provider, upstreamModel, auth, durationExec, errExec)
				}
			}
			if errCancel := claudeOAuthRequestCancellation(execCtx, auth, errExec); errCancel != nil {
				return cliproxyexecutor.Response{}, errCancel
			}
			if noteScheduledAntigravityFailure(execCtx, errExec, auth, provider, execReq.Model) {
				if !budgetCanRepeat(execCtx) {
					return cliproxyexecutor.Response{}, errExec
				}
				authErr = errExec
				break
			}
			result := Result{AuthID: auth.ID, Provider: provider, Model: resultModel, RouteModel: routeModel, Success: errExec == nil, CompletedResponse: errExec == nil && !resp.Incomplete && isCompletedExecutionPayload(resp.Payload), Options: execOpts, AccessToken: authAccessTokenForRequest(execCtx, auth, execOpts.Headers), RefreshToken: authRefreshToken(auth), CredentialVersion: auth.CredentialVersion, RegistrationEpoch: auth.RegistrationEpoch, ExecutionSeq: executionSeq}
			if errExec != nil {
				result.Error = resultErrorFromError(errExec)
				if ra := retryAfterFromError(errExec); ra != nil {
					result.RetryAfter = ra
				}
				if isCredentialScopedError(errExec) {
					result.CredentialScope = true
				}
				action, okAction := matchRequestScopedErrorAction(auth, errExec, m.requestScopedErrorConfig(execCtx))
				applyRequestScopedActionToResult(action, okAction, &result)
				neutralResult := isResponsesCompactAvailabilityNeutralError(execOpts, errExec, result.Error)
				if neutralResult {
					m.recordAvailabilityNeutralResult(execCtx, result)
				} else {
					m.MarkResult(execCtx, result)
					errExec = annotateTrustedRetryAfterByHint(errExec)
					syncPreferredUpstreamError(&upstreamErr, errExec)
				}
				if !budgetCanRepeat(execCtx) {
					return cliproxyexecutor.Response{}, preferredExecutionAttemptError(errExec, upstreamErr)
				}
				if !neutralResult {
					retryModel = resultModel
					stopModels := gate.Observe(provider, auth.ID, errExec)
					recordProviderRetryGate(ctx, gate)
					if stopModels {
						authErr = errExec
						break
					}
				}
				if okAction {
					if isRequestScopedStop(action, okAction) {
						return cliproxyexecutor.Response{}, wrapRequestStopError(errExec)
					}
					authErr = errExec
					if result.CredentialScope {
						break
					}
					continue
				}
				if isResponsesCompactRequestFaultError(execOpts, errExec) || isRequestInvalidError(errExec) {
					return cliproxyexecutor.Response{}, errExec
				}
				authErr = errExec
				if result.CredentialScope {
					break
				}
				continue
			}
			m.MarkResult(execCtx, result)
			noteUpstreamSuccess(ctx, gate, provider)
			attemptAliasResult := resolveAttemptAliasResult(routing, auth, routeModel, upstreamModel, aliasResult)
			rewriteForceMappedResponse(&resp, attemptAliasResult)
			return resp, nil
		}
		if authErr != nil {
			action, okAction := matchRequestScopedErrorAction(auth, authErr, m.requestScopedErrorConfig(execCtx))
			if okAction {
				if isRequestScopedStop(action, okAction) {
					return cliproxyexecutor.Response{}, wrapRequestStopError(authErr)
				}
				lastErr = authErr
				if homeMode {
					homeAuthCount++
				}
				continue
			}
			if isResponsesCompactRequestFaultError(opts, authErr) || isRequestInvalidError(authErr) {
				return cliproxyexecutor.Response{}, authErr
			}
			lastErr = authErr
			if homeMode {
				homeAuthCount++
			}
			continue
		}
	}
}

func (m *Manager) executeCountMixedOnce(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, maxRetryCredentials int, retryRound int, defaultRequestRetry int) (cliproxyexecutor.Response, error) {
	if len(providers) == 0 {
		return cliproxyexecutor.Response{}, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	routeModel := authSelectionModelFromOptions(opts, req.Model)
	executionModel, restoreExecutionModel := executionModelForAuthSelection(opts, req.Model)
	opts = ensureRequestedModelMetadata(opts, routeModel)
	if m.providerSchedulingMode(ctx, routeModel) != internalconfig.ProviderSchedulingOff {
		opts = m.scheduleRequestOptions(req, opts)
	}
	homeMode := m.HomeEnabled()
	homeAuthCount := 1
	tried := make(map[string]struct{})
	for _, authID := range streamReplayExcludedAuthIDsFromContext(ctx) {
		if strings.TrimSpace(authID) != "" {
			tried[authID] = struct{}{}
		}
	}
	excludeRequestTerminalAuths(ctx, tried)
	if !homeMode {
		for authID := range m.requestRetryRoundExclusions(retryRound, defaultRequestRetry) {
			tried[authID] = struct{}{}
		}
	}
	attempted := make(map[string]struct{})
	var lastErr error
	var upstreamErr error
	var routeReservation *routeReservation
	gate := m.newProviderRetrySweep(ctx)
	gate.bindSweep(retryRound + 1)
	recordProviderRetryGate(ctx, gate)
	var retryModel string
	defer func() { routeReservation.release() }()
	for {
		routeReservation.release()
		routeReservation = nil
		if !gate.consumeBypass() && maxRetryCredentials > 0 && len(attempted) >= maxRetryCredentials {
			if again, errLimit := m.afterCredentialLimit(ctx, gate, tried, retryModel, lastErr, upstreamErr); errLimit != nil {
				return cliproxyexecutor.Response{}, errLimit
			} else if again {
				continue
			}
		}
		pickProviders := gate.Narrow(providers)
		if len(pickProviders) == 0 {
			if lastErr != nil {
				return cliproxyexecutor.Response{}, preferredExecutionAttemptError(lastErr, upstreamErr)
			}
			return cliproxyexecutor.Response{}, &Error{Code: "auth_not_found", Message: "no auth available"}
		}
		opts.Metadata = cloneRequestMetadata(opts.Metadata)
		pickOpts := opts
		if homeMode {
			pickOpts = withHomeRetryRound(pickOpts, retryRound)
			pickOpts = withHomeAuthCount(pickOpts, homeAuthCount)
			pickOpts = withHomeExcludedAuthIDs(pickOpts, tried)
		}
		if pin := gate.pinnedAuth(); pin != "" {
			pickOpts = pinProviderRetryAuth(pickOpts, pin)
		}
		auth, executor, provider, errPick := m.pickNextMixedForInference(ctx, pickProviders, routeModel, pickOpts, tried)
		if errPick == nil {
			routeReservation = takeRouteReservation(pickOpts)
			updateInFlightScopeProvider(ctx, provider)
			gate.clearPin()
		}
		if errPick != nil {
			if again, errRearm := m.rearmSameProviderCredential(ctx, gate, tried, retryModel); errRearm != nil {
				return cliproxyexecutor.Response{}, errRearm
			} else if again {
				continue
			}
			if shouldReturnLastErrorOnPickFailure(homeMode, lastErr, errPick) {
				return cliproxyexecutor.Response{}, roundPickFailureError(lastErr, upstreamErr, errPick)
			}
			return cliproxyexecutor.Response{}, errPick
		}

		entry := logEntryWithRequestID(ctx)
		debugLogAuthSelection(entry, auth, provider, routeModel)
		publishSelectedAuthMetadata(opts.Metadata, auth)

		tried[auth.ID] = struct{}{}
		execCtx := ctx
		if rt := m.roundTripperFor(auth); rt != nil {
			execCtx = context.WithValue(execCtx, roundTripperContextKey{}, rt)
			execCtx = context.WithValue(execCtx, "cliproxy.roundtripper", rt)
		}
		execCtx = contextWithRequestedModelAlias(execCtx, pickOpts, routeModel)
		execCtx = coreusage.WithSelectionID(execCtx, selectionIDFromOptions(pickOpts))
		execCtx = m.newUpstreamAttemptContext(execCtx)

		models, pooled, aliasResult, routing := m.preparedExecutionModelsWithAliasForRequest(execCtx, auth, routeModel, req, pickOpts)
		if len(models) == 0 {
			continue
		}
		attempted[auth.ID] = struct{}{}
		var errPrepare error
		auth, errPrepare = m.prepareRequestAuth(execCtx, executor, auth)
		if errPrepare != nil {
			if errCancel := claudeOAuthRequestCancellation(execCtx, auth, errPrepare); errCancel != nil {
				return cliproxyexecutor.Response{}, errCancel
			}
			stateModel := m.selectionModelKeyForAuth(auth, routeModel)
			if stateModel == "" {
				stateModel = canonicalModelKey(routeModel)
			}
			result := Result{AuthID: auth.ID, Provider: provider, Model: stateModel, RouteModel: routeModel, Success: false, Error: resultErrorFromError(errPrepare), Options: pickOpts, SkipQuotaObservation: true, AccessToken: authAccessTokenForRequest(execCtx, auth, pickOpts.Headers), RefreshToken: authRefreshToken(auth), CredentialVersion: auth.CredentialVersion, RegistrationEpoch: auth.RegistrationEpoch}
			m.MarkResult(execCtx, result)
			lastErr = errPrepare
			continue
		}
		executor = executorForAuth(executor, auth)
		var authErr error
		didRefreshOnUnauthorized := false
		for _, upstreamModel := range models {
			execCtx = m.newUpstreamAttemptContext(execCtx)
			resultModel := m.stateModelForExecution(auth, routeModel, upstreamModel, pooled)
			execReq := req
			execReq.Model = upstreamModel
			if restoreExecutionModel {
				execReq.Model = executionModel
			}
			execOpts := opts
			if pickOpts.Metadata != nil {
				if canonicalID, ok := pickOpts.Metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey]; ok {
					meta := make(map[string]any, len(execOpts.Metadata)+2)
					for k, v := range execOpts.Metadata {
						meta[k] = v
					}
					meta[cliproxyexecutor.CanonicalSessionIDMetadataKey] = canonicalID
					if parentID, okParent := pickOpts.Metadata[cliproxyexecutor.ParentSessionIDMetadataKey]; okParent && parentID != canonicalID {
						meta[cliproxyexecutor.ParentSessionIDMetadataKey] = parentID
					} else {
						delete(meta, cliproxyexecutor.ParentSessionIDMetadataKey)
					}
					execOpts.Metadata = meta
				}
			}
			payload := execOpts.OriginalRequest
			if len(payload) == 0 {
				payload = execReq.Payload
			}
			execOpts.Metadata = ensureCanonicalSessionMetadata(execOpts.Metadata, execOpts.Headers, payload)
			var errIntercept error
			execReq, execOpts, errIntercept = applyRequestAfterAuthInterceptor(execCtx, executor, provider, execReq, execOpts, requestedModelAliasFromOptions(execOpts, routeModel))
			if errIntercept != nil {
				return cliproxyexecutor.Response{}, errIntercept
			}
			execReq = attachResolvedExecutionModelInfo(routing, execReq, auth, routeModel, upstreamModel, restoreExecutionModel)
			execCtx = syncMetadataSessionToContext(execCtx, execOpts.Metadata)
			executionSeq := m.nextExecutionSeq()
			startExec := time.Now()
			resp, errExec := m.countGateAttempt(execCtx, executor, auth, execReq, execOpts)
			errExec = markUpstreamExecutionAttemptFromContext(execCtx, errExec)
			durationExec := time.Since(startExec)
			if errExec != nil {
				if hasUpstreamExecutionAttempt(errExec) {
					upstreamErr = errExec
				}
				if errCtx := execCtx.Err(); errCtx != nil {
					return cliproxyexecutor.Response{}, errCtx
				}
				refreshCtx := newUpstreamAttemptContext(execCtx)
				if refreshed, okRefresh := m.tryRefreshAfterUnauthorized(refreshCtx, auth, errExec, didRefreshOnUnauthorized, execOpts.Headers); okRefresh {
					auth = refreshed
					didRefreshOnUnauthorized = true
					execCtx = m.newUpstreamAttemptContext(execCtx)
					execCtx = syncMetadataSessionToContext(execCtx, execOpts.Metadata)
					executionSeq = m.nextExecutionSeq()
					startRetry := time.Now()
					resp, errExec = m.countGateAttempt(execCtx, executor, auth, execReq, execOpts)
					errExec = markUpstreamExecutionAttemptFromContext(execCtx, errExec)
					durationRetry := time.Since(startRetry)
					if errExec != nil {
						if hasUpstreamExecutionAttempt(errExec) {
							upstreamErr = errExec
						}
						warnLogUpstreamFailure(execCtx, entry, provider, upstreamModel, auth, durationRetry, errExec)
						if errCtx := execCtx.Err(); errCtx != nil {
							return cliproxyexecutor.Response{}, errCtx
						}
					}
				} else {
					warnLogUpstreamFailure(execCtx, entry, provider, upstreamModel, auth, durationExec, errExec)
				}
			}
			if errCancel := claudeOAuthRequestCancellation(execCtx, auth, errExec); errCancel != nil {
				return cliproxyexecutor.Response{}, errCancel
			}
			result := Result{AuthID: auth.ID, Provider: provider, Model: resultModel, RouteModel: routeModel, Success: errExec == nil, Options: execOpts, SkipQuotaObservation: true, AccessToken: authAccessTokenForRequest(execCtx, auth, execOpts.Headers), RefreshToken: authRefreshToken(auth), CredentialVersion: auth.CredentialVersion, RegistrationEpoch: auth.RegistrationEpoch, ExecutionSeq: executionSeq}
			if errExec != nil {
				result.Error = resultErrorFromError(errExec)
				if ra := retryAfterFromError(errExec); ra != nil {
					result.RetryAfter = ra
				}
				action, okAction := matchRequestScopedErrorAction(auth, errExec, m.requestScopedErrorConfig(execCtx))
				applyRequestScopedActionToResult(action, okAction, &result)
				// Some Anthropic-compatible upstreams and plugin executors do not
				// implement count_tokens and return a generic endpoint 404 or an
				// explicit 501 / unsupported-capability error. Record the failure
				// for hooks and metrics without suspending a model that remains
				// usable through the messages endpoint.
				neutralResult := isCountTokensEndpointNotFoundError(errExec, execReq.Model) && (result.Error == nil || result.Error.Code != ErrorCodeForceCooldown)
				if neutralResult {
					m.recordAvailabilityNeutralResult(execCtx, result)
				} else {
					if isCredentialScopedError(errExec) {
						result.CredentialScope = true
					}
					m.MarkResult(execCtx, result)
					errExec = annotateTrustedRetryAfterByHint(errExec)
					syncPreferredUpstreamError(&upstreamErr, errExec)
				}
				if !neutralResult {
					retryModel = resultModel
					stopModels := gate.Observe(provider, auth.ID, errExec)
					recordProviderRetryGate(ctx, gate)
					if stopModels {
						authErr = errExec
						break
					}
				}
				if okAction {
					if isRequestScopedStop(action, okAction) {
						return cliproxyexecutor.Response{}, wrapRequestStopError(errExec)
					}
					authErr = errExec
					if result.CredentialScope {
						break
					}
					continue
				}
				if isRequestInvalidError(errExec) {
					return cliproxyexecutor.Response{}, errExec
				}
				authErr = errExec
				if result.CredentialScope {
					break
				}
				continue
			}
			m.MarkResult(execCtx, result)
			noteUpstreamSuccess(ctx, gate, provider)
			attemptAliasResult := resolveAttemptAliasResult(routing, auth, routeModel, upstreamModel, aliasResult)
			rewriteForceMappedResponse(&resp, attemptAliasResult)
			return resp, nil
		}
		if authErr != nil {
			action, okAction := matchRequestScopedErrorAction(auth, authErr, m.requestScopedErrorConfig(execCtx))
			if okAction {
				if isRequestScopedStop(action, okAction) {
					return cliproxyexecutor.Response{}, wrapRequestStopError(authErr)
				}
				lastErr = authErr
				if homeMode {
					homeAuthCount++
				}
				continue
			}
			if isRequestInvalidError(authErr) {
				return cliproxyexecutor.Response{}, authErr
			}
			lastErr = authErr
			if homeMode {
				homeAuthCount++
			}
			continue
		}
	}
}

func (m *Manager) executeStreamMixedOnce(ctx context.Context, providers []string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, maxRetryCredentials int, homeRetryLimit *int, retryRound int, defaultRequestRetry int) (*cliproxyexecutor.StreamResult, error) {
	if len(providers) == 0 {
		return nil, &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	routeModel := authSelectionModelFromOptions(opts, req.Model)
	responseAlias := requestedModelAliasFromOptions(opts, routeModel)
	executionModel, restoreExecutionModel := executionModelForAuthSelection(opts, req.Model)
	opts = ensureRequestedModelMetadata(opts, routeModel)
	if m.providerSchedulingMode(ctx, routeModel) != internalconfig.ProviderSchedulingOff {
		opts = m.scheduleRequestOptions(req, opts)
	}
	homeMode := m.HomeEnabled()
	homeAuthCount := 1
	tried := make(map[string]struct{})
	// Only honor exclusions already installed on the context (for example by the
	// stream-replay coordinator). Do not also seed from streamReplayState:
	// request-scoped incomplete retries call executeStreamMixedOnce again with a
	// fresh tried map while the state still remembers the previous auth, and
	// seeding tried from that state would block the same-auth recovery.
	for _, authID := range streamReplayExcludedAuthIDsFromContext(ctx) {
		if strings.TrimSpace(authID) != "" {
			tried[authID] = struct{}{}
		}
	}
	excludeRequestTerminalAuths(ctx, tried)
	homeExcludedAuthIDs := make(map[string]struct{})
	for _, authID := range homeExcludedAuthIDsFromMetadata(opts.Metadata) {
		tried[authID] = struct{}{}
		homeExcludedAuthIDs[authID] = struct{}{}
	}
	// The explicit pilot limit is enforced at the shared business-send
	// boundary. Legacy credential retry overrides must not veto that policy.
	if !homeMode {
		for authID := range m.requestRetryRoundExclusions(retryRound, defaultRequestRetry) {
			tried[authID] = struct{}{}
		}
	}
	for _, authID := range streamReplayExcludedAuthIDsFromContext(ctx) {
		if strings.TrimSpace(authID) != "" {
			homeExcludedAuthIDs[authID] = struct{}{}
		}
	}
	excludeRequestTerminalAuths(ctx, homeExcludedAuthIDs)
	homeSameAuthRetries := make(map[string]int)
	lastHomeAuthID := ""
	homeSameAuthRetryPending := false
	attempted := make(map[string]struct{})
	var lastErr error
	var upstreamErr error
	var routeReservation *routeReservation
	gate := providerRetryGateFromContext(ctx)
	if gate == nil {
		gate = m.newProviderRetrySweep(ctx)
		ctx = withProviderRetryGate(ctx, gate)
	}
	gate.bindSweep(retryRound + 1)
	recordProviderRetryGate(ctx, gate)
	// Requests that cannot be replayed keep today's immediate provider switch.
	// Model name and provider do not suppress the shared stay.
	if !streamSameProviderRetryAllowed(req, opts) {
		gate.suppressStay()
	}
	var retryModel string
	defer func() { routeReservation.release() }()
	var roundTiming homeRetryRoundTiming
	for {
		routeReservation.release()
		routeReservation = nil
		allowSameAuthRetry := homeMode && !(RequestBudgetEnforced(ctx) && requestSentToCredential(ctx, lastHomeAuthID)) && homeSameAuthRetryPending && lastHomeAuthID != "" && homeSameAuthRetries[lastHomeAuthID] == 0
		if homeMode {
			if roundCredentialLimitReached(ctx, attempted, maxRetryCredentials) && !allowSameAuthRetry {
				if lastErr != nil {
					return nil, markHomeRetryRoundExhausted(preferredExecutionAttemptError(lastErr, upstreamErr), roundTiming.RetryAfter(), !RequestBudgetEnforced(ctx))
				}
				return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
			}
		} else if !gate.consumeBypass() && roundCredentialLimitReached(ctx, attempted, maxRetryCredentials) {
			if again, errLimit := m.afterCredentialLimit(ctx, gate, tried, retryModel, lastErr, upstreamErr); errLimit != nil {
				return nil, errLimit
			} else if again {
				continue
			}
		}
		opts.Metadata = cloneRequestMetadata(opts.Metadata)
		pickOpts := opts
		if homeMode {
			pickOpts = withHomeRetryRound(pickOpts, retryRound)
			pickOpts = withHomeAuthCount(pickOpts, homeAuthCount)
			pickOpts = withHomeExcludedAuthIDs(pickOpts, homeExcludedAuthIDs)
		}

		var selection *HomeDispatchSelection
		var auth *Auth
		var executor ProviderExecutor
		var provider string
		var errPick error
		if homeMode {
			selection, errPick = m.pickHomeDispatchSelection(ctx, routeModel, pickOpts)
			if errPick != nil {
				recordHomeRoutingPickFailure(ctx, errPick)
			}
			if selection != nil {
				auth = selection.CloneAuthForRoute(routeModel)
				executor = selection.Executor
				provider = selection.Provider
			}
		} else {
			pickProviders := gate.Narrow(providers)
			if len(pickProviders) == 0 {
				if streamReplayDisabled(ctx) {
					return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
				}
				if lastErr != nil {
					return nil, preferredExecutionAttemptError(lastErr, upstreamErr)
				}
				return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
			}
			if pin := gate.pinnedAuth(); pin != "" {
				pickOpts = pinProviderRetryAuth(pickOpts, pin)
			}
			auth, executor, provider, errPick = m.pickNextMixedForInference(ctx, pickProviders, routeModel, pickOpts, tried)
			if errPick == nil {
				routeReservation = takeRouteReservation(pickOpts)
				updateInFlightScopeProvider(ctx, provider)
				gate.clearPin()
			}
		}
		if errPick != nil {
			if !homeMode {
				if again, errRearm := m.rearmSameProviderCredential(ctx, gate, tried, retryModel); errRearm != nil {
					return nil, errRearm
				} else if again {
					continue
				}
			}
			preferredErr := preferredExecutionAttemptError(lastErr, upstreamErr)
			var homeCooldown *homeDispatchRetryAfterError
			if homeMode && lastErr != nil && errors.As(errPick, &homeCooldown) && homeCooldown != nil {
				observeHomeCooldownRetryLimit(homeCooldown, homeRetryLimit, pinnedAuthIDFromMetadata(opts.Metadata) == "")
				return nil, markHomeRetryRoundExhausted(preferredErr, homeCooldown.RetryAfter(), false)
			}
			if shouldReturnLastErrorOnPickFailure(homeMode, lastErr, errPick) {
				if homeMode {
					return nil, markHomeRetryRoundExhausted(preferredErr, roundTiming.RetryAfter(), isHomeNextRoundImmediatelyAvailable(errPick))
				}
				return nil, roundPickFailureError(lastErr, upstreamErr, errPick)
			}
			return nil, errPick
		}
		if auth == nil || executor == nil {
			if selection != nil {
				selection.End("missing_execution_target")
			}
			return nil, &Error{Code: "executor_not_found", Message: "executor not registered"}
		}
		if homeMode {
			if reason := m.scheduledHomeExclusion(ctx, auth, provider); selection != nil && reason != "" {
				recordHomeRoutingStage(ctx, auth, reason)
				if errEnd := m.endHomeSelectionBeforeRedispatch(ctx, selection, reason); errEnd != nil {
					return nil, errEnd
				}
				if _, repeated := tried[auth.ID]; repeated {
					return nil, preferredExecutionAttemptError(newNoAvailableRouteError(routeModel), upstreamErr)
				}
				tried[auth.ID] = struct{}{}
				homeExcludedAuthIDs[auth.ID] = struct{}{}
				homeAuthCount++
				continue
			}
			m.observeHomeRetryLimit(auth, selection, homeRetryLimit)
		}
		if selection != nil && allowSameAuthRetry && roundCredentialLimitReached(ctx, attempted, maxRetryCredentials) && auth.ID != lastHomeAuthID {
			if errEnd := m.endHomeSelectionBeforeRedispatch(ctx, selection, "max_retry_credentials"); errEnd != nil {
				return nil, errEnd
			}
			if lastErr != nil {
				return nil, markHomeRetryRoundExhausted(preferredExecutionAttemptError(lastErr, upstreamErr), roundTiming.RetryAfter(), !RequestBudgetEnforced(ctx))
			}
			return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
		}
		if homeMode && lastHomeAuthID != "" && auth.ID != lastHomeAuthID {
			homeSameAuthRetryPending = false
		}
		if selection != nil {
			// A legacy Home may ignore excluded_auth_ids and return the same
			// credential again. Reject credentials explicitly excluded from this
			// round while retaining the explicit same-auth retry path, which
			// intentionally leaves the credential out of homeExcludedAuthIDs.
			if _, alreadyTried := tried[auth.ID]; alreadyTried {
				if _, excluded := homeExcludedAuthIDs[auth.ID]; excluded || (RequestBudgetEnforced(ctx) && requestSentToCredential(ctx, auth.ID)) {
					recordHomeRoutingStage(ctx, auth, "request_excluded")
					if errEnd := m.endHomeSelectionBeforeRedispatch(ctx, selection, "repeated_excluded_auth"); errEnd != nil {
						return nil, errEnd
					}
					if lastErr != nil {
						return nil, markHomeRetryRoundExhausted(preferredExecutionAttemptError(lastErr, upstreamErr), roundTiming.RetryAfter(), false)
					}
					return nil, repeatedHomeAuthError()
				} else {
					homeSameAuthRetries[auth.ID]++
					if homeSameAuthRetries[auth.ID] > 1 {
						// A fresh Home selection may retry the same auth once for
						// connection lifecycle or authorization recovery. Repeated
						// failures must still rotate away from this credential.
						homeExcludedAuthIDs[auth.ID] = struct{}{}
						if errEnd := m.endHomeSelectionBeforeRedispatch(ctx, selection, "repeated_same_auth"); errEnd != nil {
							return nil, errEnd
						}
						continue
					}
				}
			}
		}

		if !pilotCodex(ctx, provider) {
			debugLogAuthSelection(logEntryWithRequestID(ctx), auth, provider, routeModel)
		}
		if selection != nil {
			if errRuntimeAuth := m.bindHomeSelectionRuntimeAuth(ctx, opts, selection); errRuntimeAuth != nil {
				selection.End("runtime_auth_bind_failed")
				return nil, errRuntimeAuth
			}
		}
		publishSelectedAuthMetadata(opts.Metadata, auth)

		tried[auth.ID] = struct{}{}
		execCtx := ctx
		releaseAttempt := func() {}
		if selection != nil {
			var errBind error
			execCtx, releaseAttempt, errBind = homeExecutionAttemptContext(ctx, selection)
			if errBind != nil {
				selection.End("attempt_bind_failed")
				return nil, errBind
			}
			recordHomeRoutingStage(ctx, auth, "")
		}
		if rt := m.roundTripperFor(auth); rt != nil {
			execCtx = context.WithValue(execCtx, roundTripperContextKey{}, rt)
			execCtx = context.WithValue(execCtx, "cliproxy.roundtripper", rt)
		}
		// Enrich before auth preparation so prepare-stage usage records observe the client request.
		if homeMode {
			clearSchedulerSelectionID(pickOpts.Metadata)
			clearSchedulerSelectionID(opts.Metadata)
		}
		execCtx = contextWithRequestedModelAlias(execCtx, pickOpts, routeModel)
		execCtx = coreusage.WithSelectionID(execCtx, selectionIDFromOptions(pickOpts))
		if selection != nil {
			execCtx = coreusage.WithHomeSelection(execCtx, coreusage.HomeSelection{
				Reused: selection.Retained(), Model: routeModel, CredentialPolicy: credentialPolicyFromContext(ctx),
			})
		}
		execCtx = m.newUpstreamAttemptContext(execCtx)
		models, pooled, aliasResult, routing := m.inferenceModelCandidates(auth, routeModel, req, pickOpts)
		// Home owns dispatched credential availability; only local selections need state filtering.
		if selection == nil {
			models = m.filterExecutionModelsForRequest(execCtx, auth, routeModel, models, pooled, pickOpts.Headers)
		}
		if selection != nil && aliasResult.ForceMapping && responseAlias != "" {
			aliasResult.OriginalAlias = responseAlias
		}
		if len(models) == 0 {
			if selection != nil {
				homeExcludedAuthIDs[auth.ID] = struct{}{}
				lastHomeAuthID = auth.ID
				homeSameAuthRetryPending = false
				releaseAttempt()
				if errEnd := m.endHomeSelectionBeforeRedispatch(ctx, selection, "no_execution_models"); errEnd != nil {
					return nil, errEnd
				}
			} else if PersistentRetryPilot(ctx) {
				// Our own release wakes availability observers, but cannot make
				// this selection executable. Preserve the local dispatch failure
				// instead of misreporting the ensuing empty pick as contention.
				lastErr = newNoAvailableRouteError(routeModel)
			}
			continue
		}
		attempted[auth.ID] = struct{}{}
		var errPrepare error
		if selection != nil {
			auth, errPrepare = m.prepareHomeRequestAuth(execCtx, executor, selection)
		} else {
			auth, errPrepare = m.prepareRequestAuth(execCtx, executor, auth)
		}
		if errPrepare != nil {
			if selection != nil {
				excludeAuth := shouldExcludeHomeAuthAfterStreamError(execCtx, auth, errPrepare)
				if homeSameAuthRetries[auth.ID] > 0 {
					excludeAuth = true
				}
				if excludeAuth {
					homeExcludedAuthIDs[auth.ID] = struct{}{}
				}
				lastHomeAuthID = auth.ID
				homeSameAuthRetryPending = !excludeAuth
			}
			if selection == nil {
				if errCancel := claudeOAuthRequestCancellation(execCtx, auth, errPrepare); errCancel != nil {
					return nil, errCancel
				}
			}
			stateModel := m.selectionModelKeyForAuth(auth, routeModel)
			if stateModel == "" {
				stateModel = canonicalModelKey(routeModel)
			}
			result := Result{AuthID: auth.ID, Provider: provider, Model: stateModel, RouteModel: routeModel, Success: false, Error: resultErrorFromError(errPrepare), Options: pickOpts, AccessToken: authAccessTokenForRequest(execCtx, auth, pickOpts.Headers), RefreshToken: authRefreshToken(auth), CredentialVersion: auth.CredentialVersion, RegistrationEpoch: auth.RegistrationEpoch}
			if selection != nil {
				m.reportHomeResult(execCtx, result, auth)
				releaseAttempt()
			} else {
				if pilotCodex(execCtx, provider) && result.Error != nil {
					result.Error.Message = "Codex credential preparation failed"
				}
				m.MarkResult(execCtx, result)
			}
			noteStreamReplayExcludedAuth(ctx, auth.ID)
			lastErr = errPrepare
			if homeMode {
				roundTiming.Observe(lastErr)
			}
			if selection != nil {
				if errEnd := m.endHomeSelectionBeforeRedispatch(ctx, selection, "prepare_failed"); errEnd != nil {
					return nil, errEnd
				}
			}
			continue
		}
		execReq := sanitizeDownstreamWebsocketFallbackRequest(execCtx, auth, req)
		if selection != nil && !restoreExecutionModel {
			execReq = attachResolvedHomeModelInfo(execReq, auth, routeModel, selection.modelInfo, selection.configurationUpdateSupport)
		}
		streamExecutionModel := ""
		if restoreExecutionModel {
			streamExecutionModel = executionModel
		}
		execOpts := opts
		if selection != nil {
			execOpts.ExecutionLifecycle = selection
			if selection.CanonicalSessionID != "" {
				meta := make(map[string]any, len(execOpts.Metadata)+2)
				for k, v := range execOpts.Metadata {
					meta[k] = v
				}
				meta[cliproxyexecutor.CanonicalSessionIDMetadataKey] = selection.CanonicalSessionID
				if selection.ParentSessionID != "" && selection.ParentSessionID != selection.CanonicalSessionID {
					meta[cliproxyexecutor.ParentSessionIDMetadataKey] = selection.ParentSessionID
				} else {
					delete(meta, cliproxyexecutor.ParentSessionIDMetadataKey)
				}
				execOpts.Metadata = meta
			}
		} else if pickOpts.Metadata != nil {
			if canonicalID, ok := pickOpts.Metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey]; ok {
				meta := make(map[string]any, len(execOpts.Metadata)+2)
				for k, v := range execOpts.Metadata {
					meta[k] = v
				}
				meta[cliproxyexecutor.CanonicalSessionIDMetadataKey] = canonicalID
				if parentID, okParent := pickOpts.Metadata[cliproxyexecutor.ParentSessionIDMetadataKey]; okParent && parentID != canonicalID {
					meta[cliproxyexecutor.ParentSessionIDMetadataKey] = parentID
				} else {
					delete(meta, cliproxyexecutor.ParentSessionIDMetadataKey)
				}
				execOpts.Metadata = meta
			}
		}
		payload := execOpts.OriginalRequest
		if len(payload) == 0 {
			payload = execReq.Payload
		}
		execOpts.Metadata = ensureCanonicalSessionMetadata(execOpts.Metadata, execOpts.Headers, payload)
		execCtx = syncMetadataSessionToContext(execCtx, execOpts.Metadata)
		if homeMode && len(models) > 1 {
			models = models[:1]
			pooled = false
		}
		if routeReservation != nil && routeReservation.persistentRoute != "" {
			execCtx = context.WithValue(execCtx, persistentReservationKey{}, routeReservation)
		}
		streamResult, errStream := m.executeStreamWithModelPool(execCtx, executor, auth, provider, execReq, execOpts, routeModel, streamExecutionModel, models, pooled, aliasResult, routing, !homeMode || selection != nil, selection != nil)
		if errStream != nil {
			noteStreamReplayExcludedAuth(ctx, auth.ID)
			if hasUpstreamExecutionAttempt(errStream) {
				upstreamErr = errStream
			}
			action, okAction := matchRequestScopedErrorAction(auth, errStream, m.requestScopedErrorConfig(execCtx))
			stoppedByRule := isRequestStopError(errStream) || isRequestScopedStop(action, okAction)
			if stoppedByRule || !budgetCanRepeat(execCtx) || (!okAction && (isRequestInvalidError(errStream) || cliproxyexecutor.IsUpstreamWebsocketTurnError(errStream))) {
				// Only redispatch needs a release acknowledgement. Preserve the final
				// response even when Home cannot acknowledge the released admission.
				if selection != nil {
					releaseAttempt()
					selection.End("request_stopped")
				}
				if stoppedByRule {
					return nil, wrapRequestStopError(errStream)
				}
				return nil, errStream
			}
			if selection != nil {
				excludeAuth := shouldExcludeHomeAuthAfterStreamError(execCtx, auth, errStream)
				if homeSameAuthRetries[auth.ID] > 0 {
					excludeAuth = true
				}
				if excludeAuth {
					homeExcludedAuthIDs[auth.ID] = struct{}{}
				}
				lastHomeAuthID = auth.ID
				homeSameAuthRetryPending = !excludeAuth
			}
			if selection != nil {
				releaseAttempt()
				if errEnd := m.endHomeSelectionBeforeRedispatch(ctx, selection, "stream_start_failed"); errEnd != nil {
					return nil, errEnd
				}
			}
			if errCtx := execCtx.Err(); errCtx != nil && ctx != nil && ctx.Err() != nil {
				return nil, errCtx
			}
			if !homeMode {
				retryModel = routeModel
				if !gate.consumeStreamReturnObserved() {
					gate.Observe(provider, auth.ID, errStream)
					recordProviderRetryGate(ctx, gate)
				}
			}
			if okAction {
				lastErr = errStream
				if homeMode {
					roundTiming.Observe(lastErr)
				}
				if homeMode {
					homeAuthCount++
				}
				continue
			}
			lastErr = errStream
			if homeMode {
				roundTiming.Observe(lastErr)
			}
			if homeMode {
				homeAuthCount++
			}
			continue
		}
		noteUpstreamSuccess(ctx, gate, provider)
		if selection != nil {
			if m.retainHomeWebsocketSelection(ctx, opts, routeModel, selection) {
				return wrapHomeStream(ctx, streamResult, nil, releaseAttempt), nil
			}
			return wrapHomeStream(ctx, streamResult, selection, releaseAttempt), nil
		}
		if routeReservation != nil && routeReservation.persistentRoute != "" {
			// The conductor wrapper owns the reservation and raw consumer now.
			routeReservation = nil
			return streamResult, nil
		}
		wrapped := wrapRouteReservationStream(ctx, streamResult, routeReservation)
		routeReservation = nil
		return wrapped, nil
	}
}

func shouldExcludeHomeAuthAfterStreamError(ctx context.Context, _ *Auth, err error) bool {
	if err == nil || isConnectionLifecycleError(err) {
		return false
	}
	// A 426 during a downstream websocket attempt is a transport fallback
	// signal and may retry the same credential once.
	if cliproxyexecutor.DownstreamWebsocket(ctx) && statusCodeFromError(err) == http.StatusUpgradeRequired {
		return false
	}
	return true
}

func withAttemptedAuthTracker(opts cliproxyexecutor.Options, attempted map[string]struct{}) cliproxyexecutor.Options {
	if attempted == nil {
		return opts
	}
	meta := cloneRequestMetadata(opts.Metadata)
	prevCallback, _ := meta[cliproxyexecutor.SelectedAuthCallbackMetadataKey].(func(string))
	meta[cliproxyexecutor.SelectedAuthCallbackMetadataKey] = func(authID string) {
		if strings.TrimSpace(authID) != "" {
			attempted[authID] = struct{}{}
		}
		if prevCallback != nil {
			prevCallback(authID)
		}
	}
	opts.Metadata = meta
	return opts
}

func cloneRequestMetadata(src map[string]any) map[string]any {
	if len(src) == 0 {
		return make(map[string]any, 4)
	}
	dst := make(map[string]any, len(src)+4)
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func ensureRequestedModelMetadata(opts cliproxyexecutor.Options, requestedModel string) cliproxyexecutor.Options {
	opts.Metadata = cloneRequestMetadata(opts.Metadata)
	requestedModel = strings.TrimSpace(requestedModel)
	if requestedModel == "" {
		return opts
	}
	if hasRequestedModelMetadata(opts.Metadata) {
		return opts
	}
	opts.Metadata[cliproxyexecutor.RequestedModelMetadataKey] = requestedModel
	return opts
}

func authSelectionModelFromOptions(opts cliproxyexecutor.Options, fallback string) string {
	fallback = strings.TrimSpace(fallback)
	if len(opts.Metadata) == 0 {
		return fallback
	}
	raw, ok := opts.Metadata[cliproxyexecutor.AuthSelectionModelMetadataKey]
	if !ok || raw == nil {
		return fallback
	}
	switch value := raw.(type) {
	case string:
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	case []byte:
		if strings.TrimSpace(string(value)) != "" {
			return strings.TrimSpace(string(value))
		}
	}
	return fallback
}

func executionModelForAuthSelection(opts cliproxyexecutor.Options, model string) (string, bool) {
	model = strings.TrimSpace(model)
	if model == "" {
		return "", false
	}
	selectionModel := authSelectionModelFromOptions(opts, model)
	if selectionModel == model {
		return "", false
	}
	return model, true
}

func withHomeAuthCount(opts cliproxyexecutor.Options, count int) cliproxyexecutor.Options {
	if count <= 0 {
		count = 1
	}
	meta := make(map[string]any, len(opts.Metadata)+1)
	for k, v := range opts.Metadata {
		meta[k] = v
	}
	meta[homeAuthCountMetadataKey] = count
	opts.Metadata = meta
	return opts
}

func withHomeRetryRound(opts cliproxyexecutor.Options, retryRound int) cliproxyexecutor.Options {
	meta := make(map[string]any, len(opts.Metadata)+1)
	for key, value := range opts.Metadata {
		meta[key] = value
	}
	if retryRound > 0 {
		meta[homeRetryRoundMetadataKey] = retryRound
	} else {
		delete(meta, homeRetryRoundMetadataKey)
	}
	opts.Metadata = meta
	return opts
}

func withHomeExcludedAuthIDs(opts cliproxyexecutor.Options, tried map[string]struct{}) cliproxyexecutor.Options {
	meta := make(map[string]any, len(opts.Metadata)+1)
	for key, value := range opts.Metadata {
		meta[key] = value
	}
	excluded := make(map[string]struct{})
	for _, authID := range homeExcludedAuthIDsFromMetadata(meta) {
		excluded[authID] = struct{}{}
	}
	for authID := range tried {
		if authID = strings.TrimSpace(authID); authID != "" {
			excluded[authID] = struct{}{}
		}
	}
	if len(excluded) == 0 {
		delete(meta, ExcludedAuthIDsMetadataKey)
	} else {
		ids := make([]string, 0, len(excluded))
		for authID := range excluded {
			ids = append(ids, authID)
		}
		sort.Strings(ids)
		meta[ExcludedAuthIDsMetadataKey] = ids
	}
	opts.Metadata = meta
	return opts
}

func homeAuthCountFromMetadata(meta map[string]any) int {
	if len(meta) == 0 {
		return 1
	}
	switch value := meta[homeAuthCountMetadataKey].(type) {
	case int:
		if value > 0 {
			return value
		}
	case int64:
		if value > 0 {
			return int(value)
		}
	case float64:
		if value > 0 {
			return int(value)
		}
	}
	return 1
}

func homeExcludedAuthIDsFromMetadata(meta map[string]any) []string {
	if len(meta) == 0 {
		return nil
	}
	raw, ok := meta[ExcludedAuthIDsMetadataKey]
	if !ok {
		return nil
	}
	seen := make(map[string]struct{})
	ids := make([]string, 0)
	appendID := func(value string) {
		value = strings.TrimSpace(value)
		if value == "" {
			return
		}
		if _, exists := seen[value]; exists {
			return
		}
		seen[value] = struct{}{}
		ids = append(ids, value)
	}
	switch values := raw.(type) {
	case []string:
		for _, value := range values {
			appendID(value)
		}
	case []any:
		for _, value := range values {
			if text, okText := value.(string); okText {
				appendID(text)
			}
		}
	case map[string]struct{}:
		for value := range values {
			appendID(value)
		}
	case map[string]bool:
		for value, enabled := range values {
			if enabled {
				appendID(value)
			}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	sort.Strings(ids)
	return ids
}

func hasRequestedModelMetadata(meta map[string]any) bool {
	if len(meta) == 0 {
		return false
	}
	raw, ok := meta[cliproxyexecutor.RequestedModelMetadataKey]
	if !ok || raw == nil {
		return false
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v) != ""
	case []byte:
		return strings.TrimSpace(string(v)) != ""
	default:
		return false
	}
}

type requestAuthPrepareLock struct {
	mu sync.Mutex
}

// prepareHomeRequestAuth prepares a dispatch auth without reading or updating local auth state.
func (m *Manager) prepareHomeRequestAuth(ctx context.Context, executor ProviderExecutor, selection *HomeDispatchSelection) (*Auth, error) {
	if selection == nil {
		return nil, nil
	}
	auth := selection.CloneAuth()
	prepared, errPrepare := m.prepareHomeAuthSnapshot(ctx, executor, auth)
	if errPrepare != nil {
		warnLogHomeCredentialFailure(ctx, "request_auth_preparation", selection.Provider, auth, errPrepare)
	}
	return prepared, errPrepare
}

func (m *Manager) prepareHomeAuthSnapshot(ctx context.Context, executor ProviderExecutor, auth *Auth) (*Auth, error) {
	if m == nil || executor == nil || auth == nil {
		return auth, nil
	}
	preparer, ok := executor.(RequestAuthPreparer)
	if !ok || preparer == nil || !preparer.ShouldPrepareRequestAuth(auth) {
		return auth, nil
	}

	prepare := func() (*Auth, error) {
		target := auth.Clone()
		if !preparer.ShouldPrepareRequestAuth(target) {
			return target, nil
		}
		updated, errPrepare := preparer.PrepareRequestAuth(ctx, target)
		if errPrepare != nil {
			return auth, errPrepare
		}
		if updated == nil {
			return target, nil
		}
		return updated, nil
	}

	id := strings.TrimSpace(auth.ID)
	if id == "" {
		return prepare()
	}
	lockValue, _ := m.requestPrepareLocks.LoadOrStore(id, &requestAuthPrepareLock{})
	lock, ok := lockValue.(*requestAuthPrepareLock)
	if !ok || lock == nil {
		return prepare()
	}
	lock.mu.Lock()
	defer lock.mu.Unlock()
	return prepare()
}

func (m *Manager) prepareRequestAuth(ctx context.Context, executor ProviderExecutor, auth *Auth) (*Auth, error) {
	if m == nil || executor == nil || auth == nil {
		return auth, nil
	}
	preparer, ok := executor.(RequestAuthPreparer)
	if !ok {
		return auth, nil
	}

	return m.PrepareRequestAuth(ctx, preparer, auth)
}

// PrepareRequestAuth prepares a registered credential using the same serialization
// and lifecycle checks as normal request execution. Management tools use this path too.
func (m *Manager) PrepareRequestAuth(ctx context.Context, preparer RequestAuthPreparer, auth *Auth) (*Auth, error) {
	if m == nil || preparer == nil || auth == nil || !preparer.ShouldPrepareRequestAuth(auth) {
		return auth, nil
	}

	id := strings.TrimSpace(auth.ID)
	if id == "" {
		return preparer.PrepareRequestAuth(ctx, auth.Clone())
	}

	var prepareMu *sync.Mutex
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "meta") {
		// Meta also mints on 401 recovery. Serialize both paths per credential.
		lockValue, _ := m.refreshLocks.LoadOrStore(id, &authRefreshLock{})
		prepareMu = &lockValue.(*authRefreshLock).mu
	} else {
		lockValue, _ := m.requestPrepareLocks.LoadOrStore(id, &requestAuthPrepareLock{})
		prepareMu = &lockValue.(*requestAuthPrepareLock).mu
	}
	prepareMu.Lock()
	defer prepareMu.Unlock()

	target := auth.Clone()
	m.mu.RLock()
	current := m.auths[id]
	if current != nil {
		target = current.Clone()
	}
	m.mu.RUnlock()
	if current == nil && strings.EqualFold(strings.TrimSpace(auth.Provider), "meta") {
		return nil, fmt.Errorf("prepare meta auth: credential no longer registered")
	}

	if !preparer.ShouldPrepareRequestAuth(target) {
		return target, nil
	}

	base := target.Clone()
	updated, errPrepare := preparer.PrepareRequestAuth(ctx, base.Clone())
	if errPrepare != nil {
		return auth, errPrepare
	}
	if updated == nil {
		return target, nil
	}

	saved, errUpdate := m.UpdatePreparedAuth(ctx, base, updated)
	if errUpdate != nil {
		return nil, errUpdate
	}
	if saved != nil {
		return saved, nil
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "meta") {
		return nil, fmt.Errorf("prepare meta auth: credential removed during mint")
	}
	return target, nil
}

func contextWithRequestedModelAlias(ctx context.Context, opts cliproxyexecutor.Options, fallback string) context.Context {
	alias := requestedModelAliasFromOptions(opts, fallback)
	ctx = coreusage.WithRequestedModelAlias(ctx, alias)
	effort := reasoningEffortFromOptions(opts)
	if effort != "" {
		ctx = coreusage.WithReasoningEffort(ctx, effort)
	}
	serviceTier := serviceTierFromOptions(opts)
	if serviceTier != "" {
		ctx = coreusage.WithServiceTier(ctx, serviceTier)
	}
	if generate, ok := generateFromOptions(opts); ok {
		ctx = coreusage.WithGenerate(ctx, generate)
	}
	ctx = coreusage.WithStream(ctx, opts.Stream)
	if selectionID := selectionIDFromOptions(opts); selectionID != "" {
		ctx = coreusage.WithSelectionID(ctx, selectionID)
	} else if _, exists := opts.Metadata[cliproxyexecutor.SelectionIDMetadataKey]; exists {
		ctx = coreusage.WithSelectionID(ctx, "")
	}
	return ctx
}

func selectionIDFromOptions(opts cliproxyexecutor.Options) string {
	return stringMetadataValue(opts.Metadata, cliproxyexecutor.SelectionIDMetadataKey)
}

func requestedModelAliasFromOptions(opts cliproxyexecutor.Options, fallback string) string {
	fallback = strings.TrimSpace(fallback)
	if len(opts.Metadata) == 0 {
		return fallback
	}
	raw, ok := opts.Metadata[cliproxyexecutor.RequestedModelMetadataKey]
	if !ok || raw == nil {
		return fallback
	}
	switch value := raw.(type) {
	case string:
		if strings.TrimSpace(value) == "" {
			return fallback
		}
		return strings.TrimSpace(value)
	case []byte:
		if len(value) == 0 {
			return fallback
		}
		return strings.TrimSpace(string(value))
	default:
		return fallback
	}
}

func reasoningEffortFromOptions(opts cliproxyexecutor.Options) string {
	if len(opts.Metadata) == 0 {
		return ""
	}
	raw, ok := opts.Metadata[cliproxyexecutor.ReasoningEffortMetadataKey]
	if !ok || raw == nil {
		return ""
	}
	switch value := raw.(type) {
	case string:
		return strings.TrimSpace(value)
	case []byte:
		return strings.TrimSpace(string(value))
	default:
		return ""
	}
}

func serviceTierFromOptions(opts cliproxyexecutor.Options) string {
	return stringMetadataValue(opts.Metadata, cliproxyexecutor.ServiceTierMetadataKey)
}

func generateFromOptions(opts cliproxyexecutor.Options) (bool, bool) {
	if len(opts.Metadata) == 0 {
		return false, false
	}
	raw, ok := opts.Metadata[cliproxyexecutor.GenerateMetadataKey]
	if !ok || raw == nil {
		return false, false
	}
	switch value := raw.(type) {
	case bool:
		return value, true
	default:
		return false, false
	}
}

func stringMetadataValue(metadata map[string]any, key string) string {
	if len(metadata) == 0 {
		return ""
	}
	raw, ok := metadata[key]
	if !ok || raw == nil {
		return ""
	}
	switch value := raw.(type) {
	case string:
		return strings.TrimSpace(value)
	case []byte:
		return strings.TrimSpace(string(value))
	default:
		return ""
	}
}

func pinnedAuthIDFromMetadata(meta map[string]any) string {
	if len(meta) == 0 {
		return ""
	}
	raw, ok := meta[cliproxyexecutor.PinnedAuthMetadataKey]
	if !ok || raw == nil {
		return ""
	}
	switch val := raw.(type) {
	case string:
		return strings.TrimSpace(val)
	case []byte:
		return strings.TrimSpace(string(val))
	default:
		return ""
	}
}

func disallowFreeAuthFromMetadata(meta map[string]any) bool {
	if len(meta) == 0 {
		return false
	}
	raw, ok := meta[cliproxyexecutor.DisallowFreeAuthMetadataKey]
	if !ok || raw == nil {
		return false
	}
	switch val := raw.(type) {
	case bool:
		return val
	case string:
		parsed, err := strconv.ParseBool(strings.TrimSpace(val))
		return err == nil && parsed
	case []byte:
		parsed, err := strconv.ParseBool(strings.TrimSpace(string(val)))
		return err == nil && parsed
	default:
		return false
	}
}

func isFreeCodexAuth(auth *Auth) bool {
	if auth == nil || auth.Attributes == nil {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(auth.Attributes["plan_type"]), "free")
}

func publishSelectedAuthMetadata(meta map[string]any, auth *Auth) {
	if len(meta) == 0 || auth == nil {
		return
	}
	if authID := strings.TrimSpace(auth.ID); authID != "" {
		meta[cliproxyexecutor.SelectedAuthMetadataKey] = authID
		if callback, ok := meta[cliproxyexecutor.SelectedAuthCallbackMetadataKey].(func(string)); ok && callback != nil {
			callback(authID)
		}
	}
	if authIndex := strings.TrimSpace(auth.EnsureIndex()); authIndex != "" {
		meta[cliproxyexecutor.SelectedAuthIndexMetadataKey] = authIndex
		if callback, ok := meta[cliproxyexecutor.SelectedAuthIndexCallbackMetadataKey].(func(string)); ok && callback != nil {
			callback(authIndex)
		}
	}
}

func selectedAuthIDFromMetadata(meta map[string]any) string {
	if len(meta) == 0 {
		return ""
	}
	raw, _ := meta[cliproxyexecutor.SelectedAuthMetadataKey].(string)
	return strings.TrimSpace(raw)
}

func noteStreamReplayExcludedAuth(ctx context.Context, authID string) {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	if state := streamReplayStateFromContext(ctx); state != nil {
		state.noteExcluded(authID)
	}
}

func isInferenceAdmissionFailure(err error) bool {
	if err == nil {
		return false
	}
	if cliproxyexecutor.IsInferenceAdmissionError(err) {
		return true
	}
	var authErr *Error
	if errors.As(err, &authErr) && authErr != nil {
		switch strings.ToLower(strings.TrimSpace(authErr.Code)) {
		case "inference_gate_denied":
			return true
		}
		if strings.Contains(strings.ToLower(authErr.Message), "inference admission unavailable") ||
			strings.Contains(strings.ToLower(authErr.Message), "admission unavailable") {
			return true
		}
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "inference admission unavailable") || strings.Contains(lower, "admission unavailable")
}

func (m *Manager) executorFor(provider string) ProviderExecutor {
	m.mu.RLock()
	defer m.mu.RUnlock()
	exec, _ := m.executorLocked(provider)
	return exec
}

// roundTripperContextKey is an unexported context key type to avoid collisions.
type roundTripperContextKey struct{}

// roundTripperFor retrieves an HTTP RoundTripper for the given auth if a provider is registered.
func (m *Manager) roundTripperFor(auth *Auth) http.RoundTripper {
	m.mu.RLock()
	p := m.rtProvider
	m.mu.RUnlock()
	if p == nil || auth == nil {
		return nil
	}
	return p.RoundTripperFor(auth)
}

// RoundTripperProvider defines a minimal provider of per-auth HTTP transports.
type RoundTripperProvider interface {
	RoundTripperFor(auth *Auth) http.RoundTripper
}

// RequestPreparer is an optional interface that provider executors can implement
// to mutate outbound HTTP requests with provider credentials.
type RequestPreparer interface {
	PrepareRequest(req *http.Request, auth *Auth) error
}

func executorKeyFromAuth(auth *Auth) string {
	if auth == nil {
		return ""
	}
	if auth.Attributes != nil {
		providerKey := strings.TrimSpace(auth.Attributes["provider_key"])
		compatName := strings.TrimSpace(auth.Attributes["compat_name"])
		if compatName != "" {
			if providerKey == "" {
				providerKey = compatName
			}
			return util.OpenAICompatibleProviderKey(providerKey)
		}
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "openai-compatibility") {
		providerKey := strings.TrimSpace(auth.Label)
		if providerKey == "" {
			providerKey = "openai-compatibility"
		}
		return util.OpenAICompatibleProviderKey(providerKey)
	}
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	switch provider {
	case "kimi.com":
		return "kimi"
	case "kimi.ai":
		return "kimi-ai"
	default:
		return provider
	}
}

// logEntryWithRequestID returns a logrus entry with request_id field if available in context.
func logEntryWithRequestID(ctx context.Context) *log.Entry {
	if ctx == nil {
		return log.NewEntry(log.StandardLogger())
	}
	if reqID := logging.GetRequestID(ctx); reqID != "" {
		return log.WithField("request_id", reqID)
	}
	return log.NewEntry(log.StandardLogger())
}

func debugLogAuthSelection(entry *log.Entry, auth *Auth, provider string, model string) {
	if !log.IsLevelEnabled(log.DebugLevel) {
		return
	}
	if entry == nil || auth == nil {
		return
	}
	accountType, accountInfo := auth.AccountInfo()
	proxyInfo := auth.ProxyInfo()
	suffix := ""
	if proxyInfo != "" {
		suffix = " " + proxyInfo
	}
	switch accountType {
	case "api_key":
		entry.Debugf("Use API key %s for model %s%s", util.HideAPIKey(accountInfo), model, suffix)
	case "oauth":
		ident := formatOauthIdentity(auth, provider, accountInfo)
		entry.Debugf("Use OAuth %s for model %s%s", ident, model, suffix)
	}
}

func formatOauthIdentity(auth *Auth, provider string, accountInfo string) string {
	if auth == nil {
		return ""
	}
	// Prefer the auth's provider when available.
	providerName := strings.TrimSpace(auth.Provider)
	if providerName == "" {
		providerName = strings.TrimSpace(provider)
	}
	// Only log the basename to avoid leaking host paths.
	// FileName may be unset for some auth backends; fall back to ID.
	authFile := strings.TrimSpace(auth.FileName)
	if authFile == "" {
		authFile = strings.TrimSpace(auth.ID)
	}
	if authFile != "" {
		authFile = filepath.Base(authFile)
	}
	parts := make([]string, 0, 3)
	if providerName != "" {
		parts = append(parts, "provider="+providerName)
	}
	if authFile != "" {
		parts = append(parts, "auth_file="+authFile)
	}
	if len(parts) == 0 {
		return accountInfo
	}
	return strings.Join(parts, " ")
}

func formatAuthIdentity(auth *Auth, provider string) string {
	if auth == nil {
		return "auth=nil"
	}
	accountType, accountInfo := auth.AccountInfo()
	switch accountType {
	case "api_key":
		return fmt.Sprintf("api_key=%s", util.HideAPIKey(accountInfo))
	case "oauth":
		return formatOauthIdentity(auth, provider, accountInfo)
	default:
		if auth.FileName != "" {
			return fmt.Sprintf("auth_file=%s", filepath.Base(auth.FileName))
		}
		if auth.ID != "" {
			return fmt.Sprintf("auth_id=%s", auth.ID)
		}
		if accountInfo != "" {
			return accountInfo
		}
		return "unknown"
	}
}

func warnLogHomeCredentialFailure(ctx context.Context, operation, provider string, auth *Auth, err error) {
	if err == nil {
		return
	}
	provider = strings.TrimSpace(provider)
	if provider == "" && auth != nil {
		provider = strings.TrimSpace(auth.Provider)
	}
	fields := log.Fields{
		"auth":      formatAuthIdentity(auth, provider),
		"operation": operation,
		"provider":  provider,
	}
	if statusCode := statusCodeFromError(err); statusCode != 0 {
		fields["status"] = statusCode
	}
	logEntryWithRequestID(ctx).WithFields(fields).Warnf("Home credential operation failed: err=%s", safeErrorDiagnosticForLog(err))
}

func safeErrorDiagnosticForLog(err error) string {
	if err == nil {
		return ""
	}
	diagnostic := err.Error()
	type logDiagnosticError interface {
		LogDiagnostic() string
	}
	var diagnosticErr logDiagnosticError
	if errors.As(err, &diagnosticErr) && diagnosticErr != nil {
		if markedDiagnostic := strings.TrimSpace(diagnosticErr.LogDiagnostic()); markedDiagnostic != "" {
			diagnostic = markedDiagnostic
		}
	}
	return logging.SafeDiagnosticForLog(diagnostic)
}

func warnLogUpstreamFailure(ctx context.Context, entry *log.Entry, provider, model string, auth *Auth, duration time.Duration, err error) {
	if err == nil {
		return
	}
	if ctx != nil && errors.Is(ctx.Err(), context.Canceled) {
		return
	}
	if errors.Is(err, context.Canceled) {
		return
	}
	if isRequestInvalidError(err) {
		return
	}
	if entry == nil {
		if ctx != nil {
			entry = logEntryWithRequestID(ctx)
		} else {
			entry = log.NewEntry(log.StandardLogger())
		}
	}
	if trace := routingTraceFromContext(ctx); trace != nil {
		entry.WithFields(log.Fields{
			"routing_request_id": trace.data.RequestID,
			"model":              trace.data.Model,
			"status":             statusCodeFromError(err),
		}).Warn("upstream execution failed")
		return
	}
	authIdent := formatAuthIdentity(auth, provider)
	errSummary := safeErrorDiagnosticForLog(err)
	duration = duration.Round(time.Millisecond)
	if statusCode := statusCodeFromError(err); statusCode != 0 {
		entry.Warnf("%3d | %13v | upstream execution failed: provider=%s model=%s auth=%s err=%s", statusCode, duration, provider, model, authIdent, errSummary)
		return
	}
	entry.Warnf("upstream execution failed: provider=%s model=%s auth=%s duration=%s err=%s", provider, model, authIdent, duration, errSummary)
}

// InjectCredentials delegates per-provider HTTP request preparation when supported.
// If the registered executor for the auth provider implements RequestPreparer,
// it will be invoked to modify the request (e.g., add headers).
func (m *Manager) InjectCredentials(req *http.Request, authID string) error {
	if req == nil || authID == "" {
		return nil
	}
	m.mu.RLock()
	a := m.auths[authID]
	var exec ProviderExecutor
	if a != nil {
		exec, _ = m.executorLocked(executorKeyFromAuth(a))
	}
	m.mu.RUnlock()
	if a == nil || exec == nil {
		return nil
	}
	if p, ok := exec.(RequestPreparer); ok && p != nil {
		return p.PrepareRequest(req, a)
	}
	return nil
}

// PrepareHttpRequest injects provider credentials into the supplied HTTP request.
func (m *Manager) PrepareHttpRequest(ctx context.Context, auth *Auth, req *http.Request) error {
	if m == nil {
		return &Error{Code: "provider_not_found", Message: "manager is nil"}
	}
	if auth == nil {
		return &Error{Code: "auth_not_found", Message: "auth is nil"}
	}
	if req == nil {
		return &Error{Code: "invalid_request", Message: "http request is nil"}
	}
	if ctx != nil {
		*req = *req.WithContext(ctx)
	}
	providerKey := executorKeyFromAuth(auth)
	if providerKey == "" {
		return &Error{Code: "provider_not_found", Message: "auth provider is empty"}
	}
	exec := m.executorFor(providerKey)
	if exec == nil {
		return &Error{Code: "provider_not_found", Message: "executor not registered for provider: " + providerKey}
	}
	preparer, ok := exec.(RequestPreparer)
	if !ok || preparer == nil {
		return &Error{Code: "not_supported", Message: "executor does not support http request preparation"}
	}
	return preparer.PrepareRequest(req, auth)
}

// NewHttpRequest constructs a new HTTP request and injects provider credentials into it.
func (m *Manager) NewHttpRequest(ctx context.Context, auth *Auth, method, targetURL string, body []byte, headers http.Header) (*http.Request, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	method = strings.TrimSpace(method)
	if method == "" {
		method = http.MethodGet
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, targetURL, reader)
	if err != nil {
		return nil, err
	}
	if headers != nil {
		httpReq.Header = headers.Clone()
	}
	if errPrepare := m.PrepareHttpRequest(ctx, auth, httpReq); errPrepare != nil {
		return nil, errPrepare
	}
	return httpReq, nil
}

// HttpRequest injects provider credentials into the supplied HTTP request and executes it.
func (m *Manager) HttpRequest(ctx context.Context, auth *Auth, req *http.Request) (*http.Response, error) {
	if m == nil {
		return nil, &Error{Code: "provider_not_found", Message: "manager is nil"}
	}
	if auth == nil {
		return nil, &Error{Code: "auth_not_found", Message: "auth is nil"}
	}
	if req == nil {
		return nil, &Error{Code: "invalid_request", Message: "http request is nil"}
	}
	providerKey := executorKeyFromAuth(auth)
	if providerKey == "" {
		return nil, &Error{Code: "provider_not_found", Message: "auth provider is empty"}
	}
	exec := m.executorFor(providerKey)
	if exec == nil {
		return nil, &Error{Code: "provider_not_found", Message: "executor not registered for provider: " + providerKey}
	}
	return exec.HttpRequest(ctx, auth, req)
}

func ensureCanonicalSessionMetadata(metadata map[string]any, headers http.Header, payload []byte) map[string]any {
	if metadata != nil {
		if canonicalID, ok := metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey].(string); ok && strings.TrimSpace(canonicalID) != "" {
			return metadata
		}
	}
	canonicalID := CanonicalSessionID(headers, payload, metadata)
	if canonicalID == "" {
		return metadata
	}
	out := make(map[string]any, len(metadata)+1)
	for k, v := range metadata {
		out[k] = v
	}
	out[cliproxyexecutor.CanonicalSessionIDMetadataKey] = canonicalID
	return out
}

func syncMetadataSessionToContext(ctx context.Context, metadata map[string]any) context.Context {
	if ctx == nil {
		return nil
	}
	canonicalID := ""
	if len(metadata) > 0 {
		canonicalID, _ = metadata[cliproxyexecutor.CanonicalSessionIDMetadataKey].(string)
		if canonicalID == "" {
			canonicalID, _ = metadata[cliproxyexecutor.LCPAffinitySessionIDMetadataKey].(string)
		}
		if canonicalID == "" {
			if execID, _ := metadata[cliproxyexecutor.ExecutionSessionMetadataKey].(string); execID != "" {
				execID = strings.TrimSpace(execID)
				if !strings.HasPrefix(execID, "execution:") {
					canonicalID = "execution:" + execID
				} else {
					canonicalID = execID
				}
			}
		}
		if canonicalID == "" {
			if derivedID, _ := metadata[cliproxyexecutor.DerivedSessionIDMetadataKey].(string); derivedID != "" {
				derivedID = strings.TrimSpace(derivedID)
				if !strings.HasPrefix(derivedID, "derived:") {
					canonicalID = "derived:" + derivedID
				} else {
					canonicalID = derivedID
				}
			}
		}
	}
	canonicalID = strings.TrimSpace(canonicalID)
	if canonicalID == "" {
		clientMeta := logging.GetClientRequestMetadata(ctx)
		if clientMeta.SessionID != "" || clientMeta.ParentSessionID != "" || clientMeta.NodeKind != "" || clientMeta.IsFork || clientMeta.IsCompaction {
			clientMeta.SessionID = ""
			clientMeta.ParentSessionID = ""
			clientMeta.NodeKind = ""
			clientMeta.IsFork = false
			clientMeta.IsCompaction = false
			ctx = logging.WithClientRequestMetadata(ctx, clientMeta)
		}
		return util.WithSessionID(ctx, "")
	}
	clientMeta := logging.GetClientRequestMetadata(ctx)
	clientMeta.SessionID = cliproxysession.BoundSessionIdentity(canonicalID)
	if parentID, ok := metadata[cliproxyexecutor.ParentSessionIDMetadataKey].(string); ok && strings.TrimSpace(parentID) != "" {
		clientMeta.ParentSessionID = cliproxysession.BoundSessionIdentity(strings.TrimSpace(parentID))
	} else {
		clientMeta.ParentSessionID = ""
	}
	if clientMeta.SessionID == clientMeta.ParentSessionID {
		clientMeta.ParentSessionID = ""
	}
	if nodeKind, ok := metadata[cliproxyexecutor.NodeKindMetadataKey].(string); ok && strings.TrimSpace(nodeKind) != "" {
		clientMeta.NodeKind = strings.TrimSpace(nodeKind)
	} else {
		clientMeta.NodeKind = ""
	}
	if isFork, ok := metadata[cliproxyexecutor.IsForkMetadataKey].(bool); ok {
		clientMeta.IsFork = isFork
	} else {
		clientMeta.IsFork = false
	}
	if isCompaction, ok := metadata[cliproxyexecutor.IsCompactionMetadataKey].(bool); ok {
		clientMeta.IsCompaction = isCompaction
	} else {
		clientMeta.IsCompaction = false
	}
	ctx = logging.WithClientRequestMetadata(ctx, clientMeta)
	return util.WithSessionID(ctx, clientMeta.SessionID)
}

// VerifyInference performs an operator-triggered, account-pinned inference verification
// using an isolated session and minimal non-user prompt/token budget. It never falls back
// to another credential and requires a completed response before marking InferenceVerified.
func (m *Manager) VerifyInference(ctx context.Context, id, model string) (*Auth, error) {
	if m == nil {
		return nil, &Error{Code: "manager_unavailable", Message: "auth manager is not initialized", HTTPStatus: http.StatusServiceUnavailable}
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, &Error{Code: "invalid_request", Message: "auth id is required", HTTPStatus: http.StatusBadRequest}
	}
	auth, ok := m.GetByID(id)
	if !ok || auth == nil {
		return nil, &Error{Code: "auth_not_found", Message: "credential not found", HTTPStatus: http.StatusNotFound}
	}
	if auth.Disabled || auth.Status == StatusDisabled {
		return auth, &Error{Code: "auth_disabled", Message: "credential is disabled", HTTPStatus: http.StatusConflict}
	}
	if auth.RequiresSignIn {
		return auth, &Error{Code: "sign_in_required", Message: "credential requires sign-in before inference verification", HTTPStatus: http.StatusConflict}
	}
	if auth.RequiresCredentialRecovery() && !auth.HasValidAccessToken(time.Now()) {
		return auth, &Error{Code: "credential_recovery_needed", Message: "credential recovery is needed before inference verification", HTTPStatus: http.StatusConflict}
	}
	provider := strings.ToLower(strings.TrimSpace(auth.Provider))
	m.mu.RLock()
	executor := m.executors[provider]
	m.mu.RUnlock()
	if executor == nil {
		return auth, &Error{Code: "executor_not_found", Message: "executor not registered for provider", HTTPStatus: http.StatusBadRequest}
	}
	executor = executorForAuth(executor, auth)

	routeModel := strings.TrimSpace(model)
	if routeModel == "" {
		if models := registry.GetGlobalRegistry().GetModelsForClient(auth.ID); len(models) > 0 && models[0] != nil && strings.TrimSpace(models[0].ID) != "" {
			routeModel = strings.TrimSpace(models[0].ID)
		} else {
			routeModel = "gpt-5"
		}
	}
	verifyModel := routeModel
	candidates, pooled, _, _ := m.inferenceModelCandidates(auth, routeModel, cliproxyexecutor.Request{}, cliproxyexecutor.Options{})
	if len(candidates) > 0 && strings.TrimSpace(candidates[0]) != "" {
		verifyModel = strings.TrimSpace(candidates[0])
	} else if provider == "antigravity" && canonicalModelKey(rewriteModelForAuth(routeModel, auth)) == registry.AntigravityArgon {
		return auth, &Error{Code: "model_not_found", Message: "no eligible Argon tier for verification", HTTPStatus: http.StatusBadRequest}
	}
	stateModel := m.selectionModelKeyForAuth(auth, routeModel)
	if pooled && provider == "antigravity" {
		stateModel = m.stateModelForExecution(auth, routeModel, verifyModel, pooled)
	}
	if stateModel == "" {
		stateModel = canonicalModelKey(routeModel)
	}

	sessionID := fmt.Sprintf("verify-%s-%d", auth.ID, time.Now().UTC().UnixNano())
	// Codex upstreams reject integer max_output_tokens below 16, so the minimal
	// verification budget must sit at that floor.
	payload := []byte(fmt.Sprintf(`{"model":%q,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"ping"}]}],"max_output_tokens":16,"store":false}`, verifyModel))
	req := cliproxyexecutor.Request{
		Model:   verifyModel,
		Payload: payload,
	}
	opts := cliproxyexecutor.Options{
		Stream:          true,
		SourceFormat:    sdktranslator.FormatOpenAIResponse,
		ResponseFormat:  sdktranslator.FormatOpenAIResponse,
		OriginalRequest: payload,
		Headers:         http.Header{"X-Session-Id": {sessionID}},
		Metadata:        map[string]any{cliproxyexecutor.CanonicalSessionIDMetadataKey: sessionID},
	}

	execCtx := m.newUpstreamAttemptContext(ctx)
	execCtx = syncMetadataSessionToContext(execCtx, opts.Metadata)
	executionSeq := m.nextExecutionSeq()
	accessToken := authAccessTokenForRequest(execCtx, auth, opts.Headers)
	credVersion := auth.CredentialVersion
	regEpoch := auth.RegistrationEpoch

	streamRes, errStream := m.streamGateAttempt(execCtx, executor, auth, req, opts)
	if errStream != nil {
		rerr := resultErrorFromError(errStream)
		if rerr != nil && rerr.HTTPStatus == http.StatusNotImplemented {
			opts.Stream = false
			resp, errExec := m.executeGateAttempt(execCtx, executor, auth, req, opts)
			rerrExec := resultErrorFromError(errExec)
			if rerrExec != nil {
				rerrExec.Message = sanitizeRenewalMessage(rerrExec.Message)
			}
			if errExec != nil {
				m.MarkResult(execCtx, Result{
					AuthID:            auth.ID,
					Provider:          provider,
					Model:             stateModel,
					RouteModel:        routeModel,
					Success:           false,
					Error:             rerrExec,
					RetryAfter:        retryAfterFromError(errExec),
					CredentialScope:   isCredentialScopedError(errExec),
					Options:           opts,
					AccessToken:       accessToken,
					RefreshToken:      authRefreshToken(auth),
					CredentialVersion: credVersion,
					RegistrationEpoch: regEpoch,
					ExecutionSeq:      executionSeq,
				})
				updated, _ := m.GetByID(auth.ID)
				return updated, errExec
			}
			if resp.Incomplete || !isCompletedExecutionPayload(resp.Payload) {
				incompleteErr := &Error{Code: "incomplete_response", Message: "verification response did not complete", HTTPStatus: http.StatusBadGateway}
				updated, _ := m.GetByID(auth.ID)
				return updated, incompleteErr
			}
			m.MarkResult(execCtx, Result{
				AuthID:            auth.ID,
				Provider:          provider,
				Model:             stateModel,
				RouteModel:        routeModel,
				Success:           true,
				CompletedResponse: true,
				Options:           opts,
				AccessToken:       accessToken,
				RefreshToken:      authRefreshToken(auth),
				CredentialVersion: credVersion,
				RegistrationEpoch: regEpoch,
				ExecutionSeq:      executionSeq,
			})
			updated, okUpdated := m.GetByID(auth.ID)
			if !okUpdated || updated == nil {
				return nil, &Error{Code: "auth_not_found", Message: "credential was removed during verification", HTTPStatus: http.StatusConflict}
			}
			if updated.CredentialVersion != credVersion || updated.RegistrationEpoch != regEpoch || !updated.InferenceVerified {
				return updated, &Error{Code: "credential_superseded", Message: "credential was replaced during verification; re-run verification for the new credential", HTTPStatus: http.StatusConflict}
			}
			return updated, nil
		}
		if rerr != nil {
			rerr.Message = sanitizeRenewalMessage(rerr.Message)
		}
		m.MarkResult(execCtx, Result{
			AuthID:            auth.ID,
			Provider:          provider,
			Model:             stateModel,
			RouteModel:        routeModel,
			Success:           false,
			Error:             rerr,
			RetryAfter:        retryAfterFromError(errStream),
			CredentialScope:   isCredentialScopedError(errStream),
			Options:           opts,
			AccessToken:       accessToken,
			RefreshToken:      authRefreshToken(auth),
			CredentialVersion: credVersion,
			RegistrationEpoch: regEpoch,
			ExecutionSeq:      executionSeq,
		})
		updated, _ := m.GetByID(auth.ID)
		return updated, errStream
	}

	var sawCompleted bool
	var sawIncomplete bool
	var chunkErr error
	if streamRes != nil && streamRes.Chunks != nil {
		for chunk := range streamRes.Chunks {
			if chunk.Err != nil && chunkErr == nil {
				chunkErr = chunk.Err
			}
			if chunk.Incomplete {
				sawIncomplete = true
			}
			if len(chunk.Payload) > 0 {
				comp, incomp := streamPayloadCompletionFlags(chunk.Payload)
				if comp {
					sawCompleted = true
				}
				if incomp {
					sawIncomplete = true
				}
			}
		}
	}
	if chunkErr != nil {
		rerrChunk := resultErrorFromError(chunkErr)
		if rerrChunk != nil {
			rerrChunk.Message = sanitizeRenewalMessage(rerrChunk.Message)
		}
		m.MarkResult(execCtx, Result{
			AuthID:            auth.ID,
			Provider:          provider,
			Model:             stateModel,
			RouteModel:        routeModel,
			Success:           false,
			Error:             rerrChunk,
			RetryAfter:        retryAfterFromError(chunkErr),
			CredentialScope:   isCredentialScopedError(chunkErr),
			Options:           opts,
			AccessToken:       accessToken,
			RefreshToken:      authRefreshToken(auth),
			CredentialVersion: credVersion,
			RegistrationEpoch: regEpoch,
			ExecutionSeq:      executionSeq,
		})
		updated, _ := m.GetByID(auth.ID)
		return updated, chunkErr
	}
	if !sawCompleted || sawIncomplete {
		incompleteErr := &Error{Code: "incomplete_response", Message: "verification stream ended without a completed response", HTTPStatus: http.StatusBadGateway}
		updated, _ := m.GetByID(auth.ID)
		return updated, incompleteErr
	}
	m.MarkResult(execCtx, Result{
		AuthID:            auth.ID,
		Provider:          provider,
		Model:             stateModel,
		RouteModel:        routeModel,
		Success:           true,
		CompletedResponse: true,
		Options:           opts,
		AccessToken:       accessToken,
		RefreshToken:      authRefreshToken(auth),
		CredentialVersion: credVersion,
		RegistrationEpoch: regEpoch,
		ExecutionSeq:      executionSeq,
	})
	updated, okUpdated := m.GetByID(auth.ID)
	if !okUpdated || updated == nil {
		return nil, &Error{Code: "auth_not_found", Message: "credential was removed during verification", HTTPStatus: http.StatusConflict}
	}
	if updated.CredentialVersion != credVersion || updated.RegistrationEpoch != regEpoch || !updated.InferenceVerified {
		return updated, &Error{Code: "credential_superseded", Message: "credential was replaced during verification; re-run verification for the new credential", HTTPStatus: http.StatusConflict}
	}
	return updated, nil
}

func scheduledExecutionBoundaryError(ctx context.Context, err error, pinnedThread bool) error {
	if RoutingTraceID(ctx) == "" || !hasUpstreamExecutionAttempt(err) {
		err = unwrapExecutionBoundaryError(err)
	}
	if pinnedThread && err != nil && !isRequestStopError(err) {
		return claudeThreadReplayError(err)
	}
	return err
}
