package auth

import (
	"context"
	"errors"
	"net/http"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

const persistentRetryPilotModel = "gpt-6.2-sol"

// persistentRetryLimit enables recoverable-route waiting for enforce-scheduled
// OpenAI HTTP/SSE streams. request-retry remains the only sweep limit;
// persistent-retry-models is still parsed so existing files load but does not
// gate enablement (CPA#161).
func (m *Manager) persistentRetryLimit(ctx context.Context, req executor.Request, opts executor.Options) (limit int, enabled bool) {
	if m.HomeEnabled() || !opts.Stream || opts.Alt != "" || executor.DownstreamWebsocket(ctx) || executor.RequiredUpstreamWebsocket(ctx) {
		return 0, false
	}
	path, _ := opts.Metadata[executor.RequestPathMetadataKey].(string)
	if !(path == "/v1/chat/completions" && opts.SourceFormat == sdktranslator.FormatOpenAI ||
		path == "/v1/responses" && opts.SourceFormat == sdktranslator.FormatOpenAIResponse) {
		return 0, false
	}
	model := authSelectionModelFromOptions(opts, req.Model)
	if !m.ProviderSchedulingEnforced(ctx, model) {
		return 0, false
	}
	// Same numeric meaning as request-retry: -1 unbounded, 0 first sweep only.
	return m.requestRetryLimit(), true
}

// PersistentRetryPilot reports the enforced request's opt-in pilot scope.
func PersistentRetryPilot(ctx context.Context) bool {
	b := requestBudgetFromContext(ctx)
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.persistentRetry
}

func pilotCodex(ctx context.Context, provider string) bool {
	return provider == "codex" && PersistentRetryPilot(ctx)
}

// upstreamCategory classifies the last transient failure for routing traces.
type upstreamCategory string

const errorCodeTransientUpstream = "transient_upstream"

const (
	upstreamCategoryTransient          upstreamCategory = errorCodeTransientUpstream
	upstreamCategoryTransientRateLimit upstreamCategory = ErrorCodeTransientRateLimit
)

// retryStopReason explains why the pilot scheduler stopped repeating a request.
type retryStopReason string

const (
	retryStopCanceled               retryStopReason = "canceled"
	retryStopDeadlineExceeded       retryStopReason = "deadline_exceeded"
	retryStopDeadlineBeforeRecovery retryStopReason = "deadline_before_recovery"
	retryStopNoAvailableRoute       retryStopReason = "no_available_route"
	retryStopNoRecoveryRoute        retryStopReason = "no_recovery_route"
	retryStopNonTransientFailure    retryStopReason = "non_transient_failure"
	retryStopLocalValidation        retryStopReason = "local_validation"
	retryStopLocalDispatch          retryStopReason = "local_dispatch_rejected"
	retryStopRequestPolicy          retryStopReason = "request_policy"
	retryStopUpstreamValidation     retryStopReason = "upstream_validation"
	retryStopUpstreamPolicy         retryStopReason = "upstream_policy"
	retryStopOutputCommitted        retryStopReason = "output_committed"
	retryStopReplayUnsafe           retryStopReason = "replay_unsafe"
	retryStopRetryLimit             retryStopReason = "retry_limit"
	retryStopStreamRecoveryLimit    retryStopReason = "stream_recovery_buffer_limit"
)

func pilotLifecycleError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) && errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return err
}

func pilotRequestStop(err error) retryStopReason {
	switch {
	case isRequestStopError(err), isRequestTerminatedError(err), isSchedulerRejectError(err):
		return retryStopRequestPolicy
	case pilotCodexFailure(err) == PilotCodexPolicy:
		return retryStopUpstreamPolicy
	case pilotCodexFailure(err) == PilotCodexInvalid:
		return retryStopUpstreamValidation
	case isRequestInvalidError(err) && !hasUpstreamExecutionAttempt(err):
		return retryStopLocalValidation
	}
	return retryStopNonTransientFailure
}

func (b *requestBudget) setRetryStop(reason retryStopReason) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.persistentRetry && b.RetryStopReason == "" {
		b.RetryStopReason = string(reason)
		updateRoutingAccounting(b.trace.Load(), b.RequestBudgetSnapshot)
	}
}

func (b *requestBudget) setUpstreamCode(code string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.UpstreamCode = code
	updateRoutingAccounting(b.trace.Load(), b.RequestBudgetSnapshot)
}

// PilotCodexFailure describes facts from the Codex HTTP SSE adapter. It does
// not authorize a replay or prove that any other route is affected.
type PilotCodexFailure string

const (
	PilotCodexRecoverable PilotCodexFailure = "upstream_failure"
	PilotCodexTransport   PilotCodexFailure = "upstream_transport"
	PilotCodexUnknown     PilotCodexFailure = "upstream_unknown"
	PilotCodexInvalid     PilotCodexFailure = "invalid_request"
	PilotCodexPolicy      PilotCodexFailure = "upstream_policy"
	PilotCodexAuth        PilotCodexFailure = "upstream_authentication_required"
	PilotCodexRevoked     PilotCodexFailure = "credential_revoked"
	PilotCodexPermission  PilotCodexFailure = "route_permission_denied"
	PilotCodexQuota       PilotCodexFailure = "quota_exhausted"
	PilotCodexModel       PilotCodexFailure = "route_model_unsupported"
)

func pilotCodexFailure(err error) PilotCodexFailure {
	var fact interface{ PilotCodexFailure() PilotCodexFailure }
	if errors.As(err, &fact) {
		return fact.PilotCodexFailure()
	}
	return ""
}

func pilotUpstreamCode(err error) string {
	var fact interface{ PilotUpstreamCode() string }
	if errors.As(err, &fact) {
		return fact.PilotUpstreamCode()
	}
	return ""
}

func persistentTransient(err error) bool {
	if !hasUpstreamExecutionAttempt(err) || upstreamAttemptProviderFromError(err) != "codex" ||
		isRequestTerminatedError(err) || isRequestStopError(err) || isSchedulerRejectError(err) {
		return false
	}
	switch pilotCodexFailure(err) {
	case PilotCodexRecoverable, PilotCodexTransport:
		return true
	case "":
		// These two are synthesized by the conductor, not responses classified
		// from status or message text. The dispatch marker is still required.
		switch errorCodeFromError(err) {
		case "empty_stream", "stream_bootstrap_timeout":
			return true
		}
	}
	return false
}

type persistentReservationKey struct{}

func isPilotRouteRejection(err error) bool {
	if codexRepairRouteRejected(err) {
		return true
	}
	if !hasUpstreamExecutionAttempt(err) {
		return false
	}
	switch pilotCodexFailure(err) {
	case PilotCodexAuth, PilotCodexRevoked, PilotCodexPermission, PilotCodexQuota, PilotCodexModel:
		return true
	}
	return false
}

// Keep route-local rejections excluded across rounds without reusing raw
// identifiers outside the request ledger.
func notePilotRouteRejection(ctx context.Context, r *routeReservation, err error) {
	if !isPilotRouteRejection(err) {
		return
	}
	b := requestBudgetFromContext(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pilotRejected == nil {
		b.pilotRejected = make(map[string]struct{})
	}
	b.pilotRejected[r.persistentRoute] = struct{}{}
}

func (m *Manager) recordPilotStreamResult(ctx context.Context, result Result, auth *Auth, ephemeral bool, err error, matchedRule bool) {
	reservation, _ := ctx.Value(persistentReservationKey{}).(*routeReservation)
	if codexRepairRouteRejected(err) {
		if reservation != nil {
			reservation.validationFailed = true
			notePilotRouteRejection(ctx, reservation, err)
		}
		if ephemeral {
			m.reportHomeResult(ctx, result, auth)
		} else {
			m.recordAvailabilityNeutralResult(WithSkipPersist(ctx), result)
		}
		return
	}
	if reservation != nil && persistentTransient(err) && (!matchedRule || result.Error == nil || result.Error.Code != ErrorCodeForceCooldown) {
		// A matched request-scoped rule still paces the pilot in memory; the
		// neutral result below keeps persistent cooldown/quota state untouched.
		reservation.notePersistentFailure(ctx, err)
		if result.Error != nil {
			result.Error = &Error{HTTPStatus: statusCodeFromError(err), Code: errorCodeTransientUpstream, Message: "temporary upstream rejection"}
			if result.Error.HTTPStatus == http.StatusTooManyRequests {
				result.Error.Code = ErrorCodeTransientRateLimit
			}
		}
		m.recordAvailabilityNeutralResult(WithSkipPersist(ctx), result)
		return
	}
	if reservation != nil && result.Error != nil {
		if hasUpstreamExecutionAttempt(err) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			reservation.validationFailed = true
		}
		notePilotRouteRejection(ctx, reservation, err)
		// Rules inspected the response before this point. Never persist its text.
		result.Error.Message = "Codex inference rejected"
		if hasUpstreamExecutionAttempt(err) {
			if code := pilotUpstreamCode(err); code != "" {
				result.upstreamCode = code
				requestBudgetFromContext(ctx).setUpstreamCode(code)
			}
		}
		if fact := pilotCodexFailure(err); fact != "" && result.Error.Code == "" {
			result.Error.Code = string(fact)
		}
	}
	m.recordExecutionResult(ctx, result, auth, ephemeral)
}

type unsafePilotDispatchKey struct{}

// WithPilotReplayPayload records the replay implications of the final payload
// on this dispatch. The shared ledger is updated only when that dispatch starts.
func WithPilotReplayPayload(ctx context.Context, payload []byte) context.Context {
	if PersistentRetryPilot(ctx) && requestMayRunHostedTools(payload) {
		return context.WithValue(ctx, unsafePilotDispatchKey{}, true)
	}
	return ctx
}

// ObservePilotCodexOutput conservatively fences an upstream event that may
// represent execution even if the downstream translator drops it.
func ObservePilotCodexOutput(ctx context.Context, eventType string, payload []byte) {
	switch eventType {
	case "response.completed", "response.done", "response.incomplete",
		"response.output_text.delta", "response.output_text.done", "response.output_text.annotation.added",
		"response.reasoning_text.delta", "response.reasoning_text.done",
		"response.reasoning_summary_text.delta", "response.reasoning_summary_text.done",
		"response.reasoning_summary_part.added", "response.reasoning_summary_part.done",
		"response.refusal.delta", "response.refusal.done",
		"response.function_call_arguments.delta", "response.function_call_arguments.done",
		"response.custom_tool_call_input.delta", "response.custom_tool_call_input.done":
		return
	case "response.content_part.added", "response.content_part.done":
		switch ojson.GetBytesNoCopy(payload, "part.type").String() {
		case "output_text", "text", "summary_text", "reasoning_text", "refusal", "signature":
			return
		}
	case "response.output_item.added", "response.output_item.done":
		switch ojson.GetBytesNoCopy(payload, "item.type").String() {
		case "message", "reasoning", "function_call", "custom_tool_call":
			return
		}
	}
	markPilotReplayUnsafe(ctx)
}

func markPilotReplayUnsafe(ctx context.Context) {
	b := requestBudgetFromContext(ctx)
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hostedToolRiskOnly = false
	if b.ReplayUnsafe {
		return
	}
	b.ReplayUnsafe = true
	updateRoutingAccounting(b.trace.Load(), b.RequestBudgetSnapshot)
}
