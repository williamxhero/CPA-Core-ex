package auth

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func discardStreamChunks(ch <-chan cliproxyexecutor.StreamChunk) {
	if ch == nil {
		return
	}
	go func() {
		for range ch {
		}
	}()
}

type streamBootstrapError struct {
	cause   error
	headers http.Header
	// attemptID identifies the upstream attempt marker this wrapper was
	// built from, so syncPreferredUpstreamError can tell a retry hint
	// refreshed for the same attempt apart from one raised by a different
	// credential attempt that surfaced an equal error value.
	attemptID uint64
}

// streamHeaderError attaches upstream response headers to an error that must be
// returned directly (for example a request-fault bootstrap failure) without
// becoming a streamBootstrapError. It exposes Headers() so the error path can
// forward upstream diagnostic headers, while Unwrap preserves the original
// error classification and status.
type streamHeaderError struct {
	cause   error
	headers http.Header
}

func (e *streamHeaderError) Error() string {
	if e == nil || e.cause == nil {
		return ""
	}
	return e.cause.Error()
}

func (e *streamHeaderError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (e *streamHeaderError) Headers() http.Header {
	if e == nil {
		return nil
	}
	return cloneHTTPHeader(e.headers)
}

func newStreamHeaderError(err error, headers http.Header) error {
	if err == nil {
		return nil
	}
	if headers == nil {
		return err
	}
	if existing, ok := err.(*streamHeaderError); ok && existing != nil {
		return &streamHeaderError{cause: existing.cause, headers: cloneHTTPHeader(headers)}
	}
	return &streamHeaderError{cause: err, headers: cloneHTTPHeader(headers)}
}

func discardStreamChunksForReservation(r *routeReservation, ch <-chan cliproxyexecutor.StreamChunk) {
	if r == nil {
		discardStreamChunks(ch)
	}
}

func cloneHTTPHeader(headers http.Header) http.Header {
	if headers == nil {
		return nil
	}
	return headers.Clone()
}

func newStreamBootstrapError(err error, headers http.Header) error {
	if err == nil {
		return nil
	}
	upstreamAttempt := hasUpstreamExecutionAttempt(err)
	provider := upstreamAttemptProviderFromError(err)
	var marked *upstreamExecutionAttemptError
	attemptID := uint64(0)
	if errors.As(err, &marked) && marked != nil {
		attemptID = marked.attemptID
	}
	err = unwrapUpstreamExecutionAttempt(err)
	if existing, ok := err.(*streamBootstrapError); ok && existing != nil {
		// Already wrapped: refresh the captured headers when the caller
		// supplies a newer set, but never nest another wrapper.
		if headers != nil {
			existing.headers = cloneHTTPHeader(headers)
		}
		if attemptID != 0 {
			existing.attemptID = attemptID
		}
		if upstreamAttempt {
			return markUpstreamExecutionAttemptWithProviderAndID(existing, provider, attemptID)
		}
		return existing
	}
	bootstrapErr := &streamBootstrapError{
		cause:     err,
		headers:   cloneHTTPHeader(headers),
		attemptID: attemptID,
	}
	if upstreamAttempt {
		return markUpstreamExecutionAttemptWithProviderAndID(bootstrapErr, provider, attemptID)
	}
	return bootstrapErr
}

func (e *streamBootstrapError) Error() string {
	if e == nil || e.cause == nil {
		return ""
	}
	return e.cause.Error()
}

func (e *streamBootstrapError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// StatusCode preserves the upstream HTTP status when a stream rejects before
// its first payload. Callers use this to distinguish a real capacity response
// from a locally synthesized stream error.
func (e *streamBootstrapError) StatusCode() int {
	if e == nil {
		return 0
	}
	return statusCodeFromError(e.cause)
}

func (e *streamBootstrapError) Headers() http.Header {
	if e == nil {
		return nil
	}
	return cloneHTTPHeader(e.headers)
}

func streamErrorResult(headers http.Header, err error) *cliproxyexecutor.StreamResult {
	ch := make(chan cliproxyexecutor.StreamChunk, 1)
	ch <- cliproxyexecutor.StreamChunk{Err: err}
	close(ch)
	return &cliproxyexecutor.StreamResult{
		Headers: cloneHTTPHeader(headers),
		Chunks:  ch,
	}
}

func validateStreamResult(result *cliproxyexecutor.StreamResult, err error) (*cliproxyexecutor.StreamResult, error) {
	if err != nil {
		return result, err
	}
	if result == nil || result.Chunks == nil {
		return result, &Error{Code: "empty_stream", Message: "upstream stream has no source", Retryable: true}
	}
	return result, nil
}

const maxStreamBootstrapChunks = 256

type streamBootstrapDeadlineKey struct{}

func withStreamBootstrapDeadline(ctx context.Context, timeout time.Duration) context.Context {
	if ctx == nil || timeout <= 0 {
		return ctx
	}
	return context.WithValue(ctx, streamBootstrapDeadlineKey{}, time.Now().Add(timeout))
}

func streamBootstrapTimeoutRemaining(ctx context.Context, fallback time.Duration) time.Duration {
	if ctx != nil {
		if deadline, ok := ctx.Value(streamBootstrapDeadlineKey{}).(time.Time); ok {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return -1
			}
			return remaining
		}
	}
	return fallback
}

func readStreamBootstrap(ctx context.Context, ch <-chan cliproxyexecutor.StreamChunk) ([]cliproxyexecutor.StreamChunk, bool, error) {
	return readStreamBootstrapWithTimeout(ctx, ch, 0)
}

func readStreamBootstrapWithTimeout(ctx context.Context, ch <-chan cliproxyexecutor.StreamChunk, timeout time.Duration) ([]cliproxyexecutor.StreamChunk, bool, error) {
	if ch == nil {
		return nil, true, nil
	}
	var leadingIncomplete bool
	var timer *time.Timer
	var timeoutCh <-chan time.Time
	if timeout > 0 {
		timer = time.NewTimer(timeout)
		defer timer.Stop()
		timeoutCh = timer.C
	}
	bootstrapTimeoutError := func() error {
		RecordStreamBootstrapTimeout(ctx)
		return &Error{Code: "stream_bootstrap_timeout", Message: "upstream stream produced no payload before bootstrap timeout", Retryable: true, HTTPStatus: http.StatusGatewayTimeout}
	}
	if timeout < 0 {
		return nil, false, bootstrapTimeoutError()
	}
	for {
		var (
			chunk cliproxyexecutor.StreamChunk
			ok    bool
		)
		if ctx != nil {
			// Prefer a chunk that is already available so an upstream error delivered together
			// with a context cancellation is not discarded.
			select {
			case chunk, ok = <-ch:
			default:
				select {
				case <-ctx.Done():
					return nil, false, ctx.Err()
				case <-timeoutCh:
					return nil, false, bootstrapTimeoutError()
				case chunk, ok = <-ch:
				}
			}
		} else {
			if timeoutCh == nil {
				chunk, ok = <-ch
			} else {
				select {
				case <-timeoutCh:
					return nil, false, bootstrapTimeoutError()
				case chunk, ok = <-ch:
				}
			}
		}
		if !ok {
			return nil, true, nil
		}
		if chunk.Err != nil {
			return nil, false, chunk.Err
		}
		if len(chunk.Payload) == 0 {
			leadingIncomplete = leadingIncomplete || chunk.Incomplete
			continue
		}
		chunk.Incomplete = chunk.Incomplete || leadingIncomplete
		return []cliproxyexecutor.StreamChunk{chunk}, false, nil
	}
}

// shouldRecordCanceledUpstreamError reports whether an upstream error should
// still be recorded when the request context was canceled while the executor
// was returning: errors carrying RetryAfter, terminal TOS_VIOLATION responses,
// and terminal revoked/invalid OAuth grant errors. Plain client cancellations
// without these markers return false.
func isCanceledTerminalGrantError(err error) bool {
	if err == nil || codex.IsRefreshPreSendError(err) {
		return false
	}
	if isAntigravityRevokedGrantError(err) {
		return true
	}
	code := strings.ToLower(strings.TrimSpace(errorCodeFromError(err)))
	if code == "invalid_grant" || code == antigravityTerminalOAuthGrantCode {
		return true
	}
	status := statusCodeFromError(err)
	if status != http.StatusUnauthorized && status != http.StatusBadRequest {
		return false
	}
	trimmed := strings.TrimSpace(err.Error())
	if trimmed == "" {
		return false
	}
	if strings.HasPrefix(trimmed, "{") && ojson.Valid(trimmed) {
		errField := ojson.Get(trimmed, "error")
		if errField.Exists() && errField.Type == ojson.String && strings.EqualFold(strings.TrimSpace(errField.String()), "invalid_grant") {
			return true
		}
	}
	if status == http.StatusUnauthorized {
		lower := strings.ToLower(trimmed)
		if lower == "invalid_grant" || strings.HasPrefix(lower, "invalid_grant:") || strings.HasPrefix(lower, "invalid_grant ") {
			return true
		}
	}
	return false
}

const (
	streamOutcomeNone int32 = iota
	streamOutcomeSuccess
	streamOutcomeFailure
)

func isConfirmedCanceledTerminalCredentialError(provider string, err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return isTOSViolationErrorForProvider(provider, err) ||
		isCanceledTerminalGrantError(err)
}

func shouldRecordCanceledUpstreamError(provider string, err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if retryAfterFromError(err) != nil {
		return true
	}
	if statusCodeFromError(err) == http.StatusTooManyRequests && isCredentialScopedError(err) {
		return true
	}
	return isConfirmedCanceledTerminalCredentialError(provider, err)
}

// recordCanceledUpstreamCooldown keeps an upstream-confirmed cooldown or
// terminal credential error (RetryAfter, 403 TOS_VIOLATION, or 401/400
// invalid_grant) when the request context was canceled while the executor was
// returning, for example because the downstream connection was closed in
// response to the same upstream error. Plain client cancellations are not
// recorded.
func (m *Manager) recordCanceledUpstreamCooldown(ctx context.Context, auth *Auth, provider, resultModel, routeModel string, opts cliproxyexecutor.Options, err error, ephemeral bool, executionSeq uint64) {
	m.recordCanceledUpstreamCooldownWithStateOnly(ctx, auth, provider, resultModel, routeModel, opts, err, ephemeral, executionSeq, false)
}

func (m *Manager) recordCanceledUpstreamCooldownWithStateOnly(ctx context.Context, auth *Auth, provider, resultModel, routeModel string, opts cliproxyexecutor.Options, err error, ephemeral bool, executionSeq uint64, stateOnly bool) {
	if scheduledAntigravity429(err) != nil || m == nil || auth == nil || !shouldRecordCanceledUpstreamError(provider, err) {
		return
	}
	retryAfter := retryAfterFromError(err)
	action, okAction := matchRequestScopedErrorAction(auth, err, m.requestScopedErrorConfig(ctx))
	result := Result{AuthID: auth.ID, Provider: provider, Model: resultModel, RouteModel: routeModel, Success: false, Error: resultErrorFromError(err), Options: opts, RetryAfter: retryAfter, AccessToken: authAccessTokenForRequest(ctx, auth, opts.Headers), CredentialVersion: auth.CredentialVersion, RegistrationEpoch: auth.RegistrationEpoch, ExecutionSeq: executionSeq, stateOnly: stateOnly}
	result.CredentialScope = isCredentialScopedError(err)
	applyRequestScopedActionToResult(err, action, okAction, &result)
	m.recordPilotStreamResult(context.WithoutCancel(ctx), result, auth, ephemeral, err, okAction)
}

func (m *Manager) streamBootstrapTimeoutForProvider(provider string) time.Duration {
	if m == nil || !strings.EqualFold(strings.TrimSpace(provider), "codex") {
		return 0
	}
	cfg := m.runtimeConfigSnapshot()
	if cfg == nil {
		return 0
	}
	return cfg.Codex.StreamBootstrapTimeoutDuration()
}

// defaultStreamFirstPayloadStall is the SPEC #192 first-real-payload wait.
// It must stay shorter than common client read timeouts (~120s). The Codex
// stream-bootstrap-timeout bounds stream creation and first business output,
// then stops protecting the established stream.
const defaultStreamFirstPayloadStall = 45 * time.Second

func (m *Manager) firstPayloadStallTimeout() time.Duration {
	if m != nil {
		if override := time.Duration(m.streamFirstPayloadStall.Load()); override > 0 {
			return override
		}
	}
	return defaultStreamFirstPayloadStall
}

func (m *Manager) setStreamFirstPayloadStallForTest(d time.Duration) {
	if m == nil {
		return
	}
	m.streamFirstPayloadStall.Store(int64(d))
}

// streamGateAttemptWithTimeout bounds the provider call that creates the
// stream itself. A provider can stall before returning headers or a channel;
// readStreamBootstrapWithTimeout cannot protect that phase because it has not
// received a stream to read yet.
func (m *Manager) streamGateAttemptWithTimeout(ctx context.Context, executor ProviderExecutor, auth *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	if r, _ := ctx.Value(persistentReservationKey{}).(*routeReservation); r != nil {
		return m.pilotStreamGate(ctx, r, func() (*cliproxyexecutor.StreamResult, error) {
			return m.streamGateAttempt(ctx, executor, auth, req, opts)
		})
	}
	timeout := streamBootstrapTimeoutRemaining(ctx, m.streamBootstrapTimeoutForProvider(auth.Provider))
	if timeout < 0 {
		RecordStreamBootstrapTimeout(ctx)
		return nil, &Error{Code: "stream_bootstrap_timeout", Message: "provider did not create a stream before bootstrap timeout", Retryable: true, HTTPStatus: http.StatusGatewayTimeout}
	}
	if timeout <= 0 {
		return m.streamGateAttempt(ctx, executor, auth, req, opts)
	}
	type gateResult struct {
		stream *cliproxyexecutor.StreamResult
		err    error
	}
	resultCh := make(chan gateResult, 1)
	go func() {
		stream, err := m.streamGateAttempt(ctx, executor, auth, req, opts)
		resultCh <- gateResult{stream: stream, err: err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case result := <-resultCh:
		return result.stream, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		RecordStreamBootstrapTimeout(ctx)
		return nil, &Error{Code: "stream_bootstrap_timeout", Message: "provider did not create a stream before bootstrap timeout", Retryable: true, HTTPStatus: http.StatusGatewayTimeout}
	}
}

func (m *Manager) wrapStreamResult(ctx context.Context, auth *Auth, provider, resultModel, routeModel string, headers http.Header, buffered []cliproxyexecutor.StreamChunk, remaining <-chan cliproxyexecutor.StreamChunk, aliasResult OAuthModelAliasResult, ephemeralResult bool, opts cliproxyexecutor.Options, executionSeq uint64, cancels ...context.CancelFunc) *cliproxyexecutor.StreamResult {
	var cancelUpstream context.CancelFunc
	if len(cancels) > 0 {
		cancelUpstream = cancels[0]
	}
	return m.wrapStreamResultWithCancel(ctx, auth, provider, resultModel, routeModel, headers, buffered, remaining, aliasResult, ephemeralResult, opts, executionSeq, cancelUpstream)
}

// drainCanceledStreamChunks synchronously inspects any chunks already buffered
// in ch and then asynchronously drains remaining chunks until ch closes,
// recording at most one canceled upstream error guarded by outcomeState.
// If post-terminal reconciliation already recorded streamOutcomeSuccess before
// a confirmed terminal credential error (403 TOS_VIOLATION / 401 invalid_grant)
// arrived during teardown lag, the terminal credential error is applied as a
// state-only credential update so the credential is disabled/revoked without
// counting a second upstream execution or emitting a duplicate OnResult hook.
// It returns true when an already-buffered error was recorded synchronously.
func (m *Manager) drainCanceledStreamChunks(
	ctx context.Context,
	auth *Auth,
	resolveAuth func() *Auth,
	provider, resultModel, routeModel string,
	opts cliproxyexecutor.Options,
	ephemeral bool,
	executionSeq uint64,
	ch <-chan cliproxyexecutor.StreamChunk,
	outcomeState *atomic.Int32,
) bool {
	if ch == nil {
		return false
	}
	if outcomeState != nil && outcomeState.Load() == streamOutcomeFailure {
		discardStreamChunks(ch)
		return false
	}
	tryRecord := func(err error) bool {
		if err == nil || !shouldRecordCanceledUpstreamError(provider, err) {
			return false
		}
		recordSeq := executionSeq
		stateOnly := false
		if outcomeState != nil {
			if !outcomeState.CompareAndSwap(streamOutcomeNone, streamOutcomeFailure) {
				if !isConfirmedCanceledTerminalCredentialError(provider, err) || !outcomeState.CompareAndSwap(streamOutcomeSuccess, streamOutcomeFailure) {
					return false
				}
				stateOnly = true
				recordSeq = m.nextExecutionSeq()
			}
		}
		active := auth
		if resolveAuth != nil {
			if latest := resolveAuth(); latest != nil {
				active = latest
			}
		}
		m.recordCanceledUpstreamCooldownWithStateOnly(ctx, active, provider, resultModel, routeModel, opts, err, ephemeral, recordSeq, stateOnly)
		return true
	}
	for {
		select {
		case chunk, ok := <-ch:
			if !ok {
				return false
			}
			if tryRecord(chunk.Err) {
				discardStreamChunks(ch)
				return true
			}
		default:
			go func() {
				for chunk := range ch {
					if tryRecord(chunk.Err) {
						for range ch {
						}
						return
					}
				}
			}()
			return false
		}
	}
}

func (m *Manager) wrapStreamResultWithCancel(ctx context.Context, auth *Auth, provider, resultModel, routeModel string, headers http.Header, buffered []cliproxyexecutor.StreamChunk, remaining <-chan cliproxyexecutor.StreamChunk, aliasResult OAuthModelAliasResult, ephemeralResult bool, opts cliproxyexecutor.Options, executionSeq uint64, cancelAttempt context.CancelFunc) *cliproxyexecutor.StreamResult {
	return m.wrapStreamResultWithCancelAndAuthResolver(ctx, auth, nil, provider, resultModel, routeModel, headers, buffered, remaining, aliasResult, ephemeralResult, opts, executionSeq, cancelAttempt)
}

func (m *Manager) wrapStreamResultWithCancelAndAuthResolver(ctx context.Context, auth *Auth, resolveAuth func() *Auth, provider, resultModel, routeModel string, headers http.Header, buffered []cliproxyexecutor.StreamChunk, remaining <-chan cliproxyexecutor.StreamChunk, aliasResult OAuthModelAliasResult, ephemeralResult bool, opts cliproxyexecutor.Options, executionSeq uint64, cancelAttempt context.CancelFunc) *cliproxyexecutor.StreamResult {
	ctx = WithCodexClientRequest(ctx, isOpenAIImageExecutionOptions(opts) || IsCodexClientRequest(ctx, opts.Headers))
	currentAuth := func() *Auth {
		if resolveAuth != nil {
			if latest := resolveAuth(); latest != nil {
				return latest
			}
		}
		return auth
	}
	// Codex client detection is already snapshotted onto ctx above so the stream
	// goroutine never reads reused request headers or gin.Context.
	currentAccessToken := func(a *Auth) string {
		return authAccessTokenForRequest(ctx, a)
	}
	out := make(chan cliproxyexecutor.StreamChunk)
	streamStart := time.Now()
	replay := streamReplayCoordinatorFromContext(ctx)
	replayState := streamReplayStateFromContext(ctx)
	// Unlimited upstream retries prefer hold-until-complete buffering so a
	// mid-stream transient failure can discard partial output and replay
	// without duplicating content already shown to the client.
	downstreamDuplex := cliproxyexecutor.DownstreamWebsocket(ctx)
	holdUntilComplete := !downstreamDuplex && !RequestBudgetEnforced(ctx) && replay != nil && m.requestRetryLimit() < 0 && replayState.holdUntilComplete()
	if replayState != nil {
		replayState.noteProvider(provider)
	}
	reservation, _ := ctx.Value(persistentReservationKey{}).(*routeReservation)
	go func() {
		defer recordMidstreamRecoveryModeIfAbsent(ctx)
		defer reservation.release()
		if state := streamReplayStateFromContext(ctx); state != nil {
			ctx = withStreamReplayState(ctx, state)
		}
		replayState = streamReplayStateFromContext(ctx)
		var failed bool
		var sawCompleted bool
		var sawIncomplete bool
		var completionTracker streamCompletionTracker
		var outcomeState atomic.Int32
		cancelUpstream := cancelAttempt
		if cancelUpstream != nil {
			defer cancelUpstream()
		}
		var sawInterrupted bool
		var committed bool
		var deliveredAny bool
		var preambleReleased bool
		var midstreamAcc MidstreamForwardedAccumulator
		var textContinueStripper *midstreamTextContinueStripper
		replayed := false
		recordedSuccess := false
		recordSuccess := func(resultCtx context.Context, completed bool) {
			if failed || recordedSuccess || !outcomeState.CompareAndSwap(streamOutcomeNone, streamOutcomeSuccess) {
				return
			}
			recordedSuccess = true
			active := currentAuth()
			m.recordExecutionResult(resultCtx, Result{AuthID: active.ID, Provider: provider, Model: resultModel, RouteModel: routeModel, Success: true, CompletedResponse: completed, Options: opts, AccessToken: currentAccessToken(active), CredentialVersion: active.CredentialVersion, RegistrationEpoch: active.RegistrationEpoch, ExecutionSeq: executionSeq}, active, ephemeralResult)
		}
		defer func() {
			if failed || replayed || recordedSuccess || ctx.Err() == nil || (!downstreamDuplex && !sawCompleted && !sawIncomplete) {
				return
			}
			if errors.Is(ctx.Err(), context.Canceled) {
				if deliveryErr, tracked := usage.WaitStreamDelivery(ctx); tracked && deliveryErr == nil {
					recordSuccess(context.WithoutCancel(ctx), !sawIncomplete)
				}
			}
		}()
		// Delivery acknowledgment may wait for the consumer to observe EOF.
		defer close(out)
		drainCanceled := func(source <-chan cliproxyexecutor.StreamChunk) {
			if cancelUpstream != nil {
				cancelUpstream()
			}
			if replayed || failed {
				discardStreamChunksForReservation(reservation, source)
				return
			}
			if m.drainCanceledStreamChunks(ctx, auth, resolveAuth, provider, resultModel, routeModel, opts, ephemeralResult, executionSeq, source, &outcomeState) {
				failed = true
			}
		}
		pending := make([]cliproxyexecutor.StreamChunk, 0, len(buffered))
		pendingBytes := 0
		boundPreamble := pilotCodex(ctx, provider)
		outputFormat := cliproxyexecutor.ResponseFormatOrSource(opts)
		canSendRetryHeartbeat := RequestBudgetEnforced(ctx) && !cliproxyexecutor.DownstreamWebsocket(ctx) &&
			(outputFormat == sdktranslator.FormatOpenAI || outputFormat == sdktranslator.FormatOpenAIResponse)
		// First-real-payload stall (SPEC #192): PING/keepalive must not extend this.
		// Do not reuse the longer stream-bootstrap-timeout here.
		bootstrapTimeout := m.firstPayloadStallTimeout()
		if downstreamDuplex || isOpenAIImageExecutionOptions(opts) {
			// Duplex clients need the response envelope before sending controls.
			// The image handler owns framing of raw SSE fragments.
			bootstrapTimeout = 0
		}
		deferPreambleFlush := !downstreamDuplex && !isOpenAIImageExecutionOptions(opts) && shouldDeferUnbufferedBootstrapFlush(replay, m)
		var bootstrapTimer *time.Timer
		var bootstrapTimeoutCh <-chan time.Time
		verifyCompletion := func() bool {
			return !sawInterrupted && (holdUntilComplete || RequestBudgetEnforced(ctx) || sawIncomplete ||
				(replayState != nil && replayState.forceUnbuffered.Load()))
		}
		startBootstrapTimer := func() {
			if bootstrapTimeout > 0 && bootstrapTimer == nil {
				bootstrapTimer = time.NewTimer(bootstrapTimeout)
				bootstrapTimeoutCh = bootstrapTimer.C
			}
		}
		stopBootstrapTimer := func() {
			if bootstrapTimer != nil {
				bootstrapTimer.Stop()
				bootstrapTimer = nil
				bootstrapTimeoutCh = nil
			}
		}
		resetBootstrapTimer := func() {
			stopBootstrapTimer()
			startBootstrapTimer()
		}
		startBootstrapTimer()
		defer func() {
			stopBootstrapTimer()
			if cancelUpstream != nil {
				cancelUpstream()
			}
		}()
		var rewriter *StreamRewriter
		if aliasResult.ForceMapping && strings.TrimSpace(aliasResult.OriginalAlias) != "" {
			rewriter = NewStreamRewriter(StreamRewriteOptions{RewriteModel: aliasResult.OriginalAlias})
		}
		logRecovery := func(event, stopReason string, err error) {
			entry := logEntryWithRequestID(ctx)
			if entry == nil {
				return
			}
			recoveryMode := ""
			midstreamRecoveryMode := ""
			if replayState != nil {
				recoveryMode = replayState.recoveryMode().String()
				if replayState.midstreamOriginalResendRepeatAllowed() {
					midstreamRecoveryMode = MidstreamRecoveryObservedMode(replayState.midstreamRecoveryClass())
				}
			}
			if midstreamRecoveryMode == "" {
				if budget, ok := RequestBudgetSnapshotFromContext(ctx); ok {
					midstreamRecoveryMode = budget.MidstreamRecoveryMode
				}
			}
			fields := map[string]any{
				"event":                   event,
				"attempt":                 streamReplayAttemptFromContext(ctx) + 1,
				"provider":                provider,
				"auth_id":                 "",
				"buffer_mode":             holdUntilComplete,
				"recovery_mode":           recoveryMode,
				"midstream_recovery_mode": midstreamRecoveryMode,
				"committed_output":        committed,
				"delivered_output":        deliveredAny,
				"pending_bytes":           pendingBytes,
				"stop_reason":             stopReason,
			}
			if event == "stream_recovery_stop" {
				budget, _ := RequestBudgetSnapshotFromContext(ctx)
				fields["replay_unsafe"] = budget.ReplayUnsafe
				fields["budget_can_repeat"] = budgetCanRepeat(ctx)
				fields["upstream_attempt_marked"] = hasUpstreamExecutionAttempt(err)
				fields["scheduled_transient"] = scheduledUpstreamTransient(err)
				fields["midstream_allowed"] = budgetAllowsMidstreamOriginalResend(ctx)
			}
			if trace := routingTraceFromContext(ctx); trace != nil {
				delete(fields, "auth_id")
				delete(fields, "provider")
				fields["routing_request_id"] = trace.data.RequestID
				fields["model"] = trace.data.Model
				if err != nil {
					fields["status"] = statusCodeFromError(err)
				}
			} else {
				if auth != nil {
					fields["auth_id"] = auth.ID
				}
				if err != nil {
					fields["error"] = err.Error()
					fields["status"] = statusCodeFromError(err)
				}
			}
			entry.WithFields(fields).Info("stream recovery")
		}
		send := func(chunk cliproxyexecutor.StreamChunk) bool {
			RecordRequestStreamOutput(ctx, chunk.Payload)
			if chunk.Err != nil {
				if session := continuitySessionFromContext(ctx); session != nil {
					session.setLastStreamProvider(provider)
				}
			}
			if ctx == nil {
				out <- chunk
				return true
			}
			select {
			case <-ctx.Done():
				return false
			case out <- chunk:
				return true
			}
		}
		flushPending := func() bool {
			for _, chunk := range pending {
				if !send(chunk) {
					return false
				}
				deliveredAny = true
			}
			clear(pending)
			pending = pending[:0]
			pendingBytes = 0
			return true
		}
		discardPending := func() {
			clear(pending)
			pending = pending[:0]
			pendingBytes = 0
		}
		creditsStream := canonicalSchedulingProvider(provider) == "antigravity" && AntigravityCreditsRequested(ctx)
		recordFailure := func(err error) error {
			auth := currentAuth()
			accessToken := currentAccessToken(auth)
			entry := logEntryWithRequestID(ctx)
			warnLogUpstreamFailure(ctx, entry, provider, resultModel, auth, time.Since(streamStart), err)
			rerr := resultErrorFromError(err)
			action, okAction := matchRequestScopedErrorAction(auth, err, m.requestScopedErrorConfig(ctx))
			result := Result{AuthID: auth.ID, Provider: provider, Model: resultModel, RouteModel: routeModel, Success: false, Error: rerr, Options: opts, AccessToken: accessToken, CredentialVersion: auth.CredentialVersion, RegistrationEpoch: auth.RegistrationEpoch, ExecutionSeq: executionSeq}
			result.RetryAfter = retryAfterFromError(err)
			result.CredentialScope = isCredentialScopedError(err)
			applyRequestScopedActionToResult(err, action, okAction, &result)
			m.recordPilotStreamResult(ctx, result, auth, ephemeralResult, err, okAction)
			if !creditsStream || isRequestStopError(err) {
				return err
			}
			if isRequestScopedStop(action, okAction) {
				return wrapRequestStopError(err)
			}
			// Only the Responses handler knows whether the forwarded fragments
			// yielded a deliverable frame. Leave that decision to its bootstrap loop.
			if okAction && isAntigravityValidationRequiredError(err) && !IsTerminalAuthError(err) &&
				!isTOSViolationError(err) && !isRequestTerminatedError(err) && !isStreamTruncatedError(err) {
				budget, _ := RequestBudgetSnapshotFromContext(ctx)
				if budget.ReplayUnsafe || streamReplayForbidden(opts) || requestMayRunHostedTools(opts.OriginalRequest) {
					return err
				}
				return antigravityCreditsBootstrapContinue{error: err, authID: auth.ID}
			}
			return err
		}
		retryable := func(err error, allowMidstreamRecovery bool) bool {
			activeReplay := streamReplayCoordinatorFromContext(ctx)
			if activeReplay == nil {
				activeReplay = replay
			}
			// SPEC #192: already delivering tokens is not a hard stop. Midstream
			// recovery (or armed original resend) owns safe continuation; do not
			// gate solely on deliveredAny.
			if err == nil || activeReplay == nil || !budgetCanRepeat(ctx) || (ctx != nil && ctx.Err() != nil) {
				return false
			}
			if imageGenerationRequest(cliproxyexecutor.Request{Payload: opts.OriginalRequest}, opts) {
				var turnErr *cliproxyexecutor.UpstreamWebsocketTurnError
				if errors.As(err, &turnErr) {
					return turnErr.NotSent
				}
				if isConnectionLifecycleError(err) || !clienterror.IsTransientFailure(statusCodeFromError(err), err) {
					return false
				}
			}
			action, okAction := matchRequestScopedErrorAction(auth, err, m.requestScopedErrorConfig(ctx))
			if isRequestStopError(err) || isRequestScopedStop(action, okAction) || isTOSViolationError(err) {
				return false
			}
			if okAction {
				// Antigravity credits VALIDATION_REQUIRED rotation is owned by the
				// Responses handler bootstrap loop (or stays terminal when fenced).
				if creditsStream && isAntigravityValidationRequiredError(err) {
					return false
				}
				// Other pre-output continue rules rotate via stream recovery.
				return true
			}
			if RequestBudgetEnforced(ctx) {
				if scheduledUpstreamTransient(err) {
					return true
				}
				return allowMidstreamRecovery && isRetryableUpstreamFailure(err, clienterror.Classify(statusCodeFromError(err), err.Error()))
			}
			// Gate denials must still rotate once via stream recovery even when
			// the client-facing hidden-retry phrase list excludes them.
			if isInferenceAdmissionFailure(err) {
				return true
			}
			return isRetryableUpstreamFailure(err, clienterror.Classify(statusCodeFromError(err), err.Error()))
		}
		processPayload := func(chunk cliproxyexecutor.StreamChunk, applyRewrite bool) bool {
			if chunk.Incomplete {
				sawIncomplete = true
			}
			if len(chunk.Payload) == 0 {
				return true
			}
			completedChunk, incompleteChunk := completionTracker.Observe(chunk.Payload)
			if completedChunk {
				sawCompleted = true
				RecordStreamTerminalEvent(ctx, "completed")
			}
			if incompleteChunk {
				sawIncomplete = true
				RecordStreamTerminalEvent(ctx, "incomplete")
				if downstreamDuplex && streamPayloadWasInterrupted(chunk.Payload) {
					sawInterrupted = true
				}
			}
			payload := chunk.Payload
			if applyRewrite {
				payload = rewriteForceMappedStreamChunk(rewriter, payload)
			}
			if midstreamAcc.chatLength && !sawCompleted {
				// Suppress trailing usage from a failed reasoning-only attempt.
				return true
			}
			midstreamAcc.Observe(payload)
			if incompleteChunk && midstreamAcc.chatLength && !sawCompleted {
				// A length finish is a valid client terminal unless this attempt
				// produced only reasoning and the request is safe to resend.
				if midstreamAcc.chatReasoning && !midstreamAcc.chatOtherOutput && replay != nil &&
					midstreamRecoveryAllowed(ctx, cliproxyexecutor.Request{}, opts, MidstreamRecoveryNone) &&
					m.canRetryReasoningLength(ctx, auth, routeModel, opts) {
					return true
				}
				// Keep sawIncomplete for verification and quota probe accounting.
				sawCompleted = true
			}
			if textContinueStripper != nil && len(payload) > 0 {
				payload = textContinueStripper.StripPayload(payload)
			}
			if len(payload) == 0 {
				return true
			}
			chunk.Payload = payload
			if holdUntilComplete && (len(pending) >= maxStreamBootstrapChunks || pendingBytes+len(payload) > defaultStreamRecoveryBufferLimit) {
				nextMode := replayState.advancePastBufferLimit()
				holdUntilComplete = false
				preambleReleased = true
				logRecovery("stream_recovery_release", nextMode.String(), nil)
				if !flushPending() {
					return false
				}
			}
			if holdUntilComplete {
				pending = append(pending, chunk)
				pendingBytes += len(payload)
				if streamPayloadCommitsOutput(payload) {
					committed = true
					stopBootstrapTimer()
				}
				if sawCompleted && !sawIncomplete {
					logRecovery("stream_recovery_release", "completed", nil)
					return flushPending()
				}
				return true
			}
			if !committed && !streamPayloadCommitsOutput(payload) {
				// Responses can still emit non-committing events after the
				// executor releases its startup buffer. Bound our buffer too.
				if boundPreamble && (len(pending) >= maxStreamBootstrapChunks || pendingBytes+len(payload) > defaultStreamRecoveryBufferLimit) {
					preambleReleased = true
					if !flushPending() {
						return false
					}
				}
				if preambleReleased {
					deliveredAny = true
					return send(chunk)
				}
				pending = append(pending, chunk)
				pendingBytes += len(payload)
				return true
			}
			if !committed {
				committed = true
				stopBootstrapTimer()
				if !flushPending() {
					return false
				}
			}
			deliveredAny = true
			return send(chunk)
		}
		processError := func(err error, source <-chan cliproxyexecutor.StreamChunk) (<-chan cliproxyexecutor.StreamChunk, bool) {
			if err == nil {
				return nil, false
			}
			if ctx.Err() != nil && !isRequestScopedError(err) {
				if shouldRecordCanceledUpstreamError(provider, err) && outcomeState.CompareAndSwap(streamOutcomeNone, streamOutcomeFailure) {
					m.recordCanceledUpstreamCooldown(ctx, currentAuth(), provider, resultModel, routeModel, opts, err, ephemeralResult, executionSeq)
					failed = true
				}
				drainCanceled(source)
				return nil, false
			}
			if RequestBudgetEnforced(ctx) {
				err = markUpstreamExecutionAttemptFromContext(ctx, err)
			}
			recoveryClass, recoverySnap := midstreamAcc.Classify()
			replayUnsafe := recoveryClass == MidstreamRecoveryReplayUnsafe
			if replayUnsafe {
				stopMidstreamReplayAfterToolCompletion(ctx)
				recordMidstreamRecoveryObserved(ctx, recoveryClass)
			}
			err = recordFailure(err)
			streamReq := cliproxyexecutor.Request{Payload: opts.OriginalRequest}
			committedToClient := committed && !holdUntilComplete
			allowMidstreamRecovery := midstreamRecoveryEligible(ctx, streamReq, opts, recoveryClass, recoverySnap, deliveredAny, committedToClient)
			if !replayUnsafe && !allowMidstreamRecovery && (deliveredAny || committedToClient) &&
				midstreamRecoveryEligible(ctx, streamReq, opts, MidstreamRecoveryNone, MidstreamForwardedSnapshot{}, deliveredAny, committedToClient) {
				// Visible or committed output without a text/tool class still
				// needs an armed original resend so the request budget can repeat.
				recoveryClass = MidstreamRecoveryNone
				recoverySnap = MidstreamForwardedSnapshot{}
				allowMidstreamRecovery = true
			}
			if allowMidstreamRecovery {
				replayState = streamReplayStateFromContext(ctx)
				armMidstreamOriginalResendAccounting(ctx, replayState, recoveryClass, recoverySnap)
			}
			// SPEC #192: do not treat deliveredAny alone as retryStopOutputCommitted.
			activeReplay := streamReplayCoordinatorFromContext(ctx)
			if activeReplay == nil {
				activeReplay = replay
			}
			_, creditsContinue := err.(antigravityCreditsBootstrapContinue)
			if !replayUnsafe && !creditsContinue && !(creditsStream && isRequestStopError(err)) && retryable(err, allowMidstreamRecovery) {
				// The call that just failed shares the sweep gate with later
				// replays, so the ladder cannot add another 1+n on top.
				if g := providerRetryGateFromContext(ctx); g != nil && auth != nil {
					g.Observe(provider, auth.ID, err)
					recordProviderRetryGate(ctx, g)
				}
				// Stop the failed provider before selecting a replacement. This is
				// essential for silent providers whose stream would otherwise remain
				// alive while the client is waiting for recovery.
				if cancelUpstream != nil {
					cancelUpstream()
				}
				discardStreamChunksForReservation(reservation, source)
				// A live retry must not wait on the failed attempt's own slot.
				// release waits for the producer to exit and is idempotent.
				reservation.release()
				if allowMidstreamRecovery && recoveryClass == MidstreamRecoveryTextContinue && !deliveredAny && len(pending) > 0 {
					if !flushPending() {
						failed = true
						return nil, false
					}
				} else {
					discardPending()
				}
				replayState = streamReplayStateFromContext(ctx)
				if replayState != nil {
					replayState.syncExcludedFromContext(ctx)
					if auth != nil {
						replayState.noteExcluded(auth.ID)
					}
					// Mid-stream admission failures may be reported under the
					// outer wrapStreamResult auth; also exclude the scheduler's
					// selected auth so gated credentials cannot be re-picked.
					if isInferenceAdmissionFailure(err) {
						if authID := selectedAuthIDFromMetadata(opts.Metadata); authID != "" {
							replayState.noteExcluded(authID)
						}
					}
				}
				excludedAuthIDs := streamReplayExcludedAuthIDsFromContext(ctx)
				if replayState != nil {
					excludedAuthIDs = replayState.excludedAuthIDs()
				} else if auth != nil && strings.TrimSpace(auth.ID) != "" {
					seen := false
					for _, authID := range excludedAuthIDs {
						if authID == auth.ID {
							seen = true
							break
						}
					}
					if !seen {
						excludedAuthIDs = append(excludedAuthIDs, auth.ID)
					}
				}
				if replayState != nil && m.requestRetryLimit() < 0 {
					scopeProviders := replayState.replayProvidersSnapshot()
					stageModel := replayState.replayModelSnapshot()
					if stageModel == "" {
						stageModel = routeModel
					}
					exhaustionProviders := replayState.exhaustionProviders(scopeProviders)
					stageExhausted := m.streamReplayStageExhausted(exhaustionProviders, stageModel, replayState.excludedAuthIDs())
					for len(exhaustionProviders) > 0 && stageExhausted {
						stageExhausted = false
						nextMode := replayState.recoveryMode()
						if !replayState.advanceOnAuthExhaustion() {
							break
						}
						if advanced := replayState.recoveryMode(); advanced != nextMode {
							logRecovery("stream_recovery_advance", advanced.String(), err)
						}
						exhaustionProviders = replayState.exhaustionProviders(scopeProviders)
						stageExhausted = m.streamReplayStageExhausted(exhaustionProviders, stageModel, replayState.excludedAuthIDs())
					}
					excludedAuthIDs = replayState.excludedAuthIDs()
					holdUntilComplete = !downstreamDuplex && !RequestBudgetEnforced(ctx) && activeReplay != nil && m.requestRetryLimit() < 0 && replayState.holdUntilComplete()
				}
				retryCtx := withStreamReplayExcludedAuthIDs(ctx, excludedAuthIDs)
				if replayState != nil {
					retryCtx = withStreamReplayState(retryCtx, replayState)
				}
				for {
					// CPA#198: while live SSE is already open, emit a comment
					// keepalive before each blocking replay so clients do not
					// idle-timeout while CPA still has budget to send.
					if canSendRetryHeartbeat && !send(cliproxyexecutor.StreamChunk{Payload: []byte(cliproxyexecutor.RetryHeartbeat)}) {
						return nil, false
					}
					recordMidstreamRecoveryForReplay(retryCtx)
					logRecovery("stream_recovery_retry", "replay", err)
					retryResult, retryErr := activeReplay(retryCtx, err)
					if retryErr == nil && retryResult != nil && retryResult.Chunks != nil {
						pending = pending[:0]
						pendingBytes = 0
						failed = false
						sawCompleted = false
						completionTracker = streamCompletionTracker{}
						sawIncomplete = false
						sawInterrupted = false
						committed = false
						deliveredAny = false
						preambleReleased = false
						replayed = true
						midstreamAcc = MidstreamForwardedAccumulator{}
						replayState = streamReplayStateFromContext(retryCtx)
						if replayState != nil && replayState.midstreamRecoveryClass() == MidstreamRecoveryTextContinue {
							textContinueStripper = newMidstreamTextContinueStripper(replayState.midstreamRecoverySnapshot())
						}
						holdUntilComplete = !downstreamDuplex && !RequestBudgetEnforced(ctx) && activeReplay != nil && m.requestRetryLimit() < 0 && replayState != nil && replayState.holdUntilComplete()
						resetBootstrapTimer()
						return retryResult.Chunks, true
					}
					if retryErr != nil {
						// CPA#199 / Ex retry semantics (CPA#120): credential
						// selection failure means no real upstream send. Match
						// the stream-replay coordinator — stop instead of
						// spinning keepalives on an empty/cooling pool.
						if isCredentialSelectionFailure(retryErr) {
							break
						}
						err = retryErr
					}
					// The enforced scheduler owns waiting, rotation and every retry
					// round. Re-entering it after a final decision can spin on heartbeats.
					if RequestBudgetEnforced(ctx) || replayState == nil {
						break
					}
					limit := m.requestRetryLimit()
					// Finite budgets are consumed inside activeReplay; one call
					// either yields a stream or exhausts attempts.
					if limit >= 0 {
						break
					}
					scopeProviders := replayState.replayProvidersSnapshot()
					stageModel := replayState.replayModelSnapshot()
					if stageModel == "" {
						stageModel = routeModel
					}
					exhaustionProviders := replayState.exhaustionProviders(scopeProviders)
					stageExhausted := m.streamReplayStageExhausted(exhaustionProviders, stageModel, replayState.excludedAuthIDs())
					// CPA#198: with unbounded request-retry, do not notify the
					// client while other eligible credentials remain — keep
					// calling activeReplay instead of send(Err).
					if !stageExhausted {
						if !retryable(err, true) {
							break
						}
						excludedAuthIDs = replayState.excludedAuthIDs()
						retryCtx = withStreamReplayExcludedAuthIDs(ctx, excludedAuthIDs)
						retryCtx = withStreamReplayState(retryCtx, replayState)
						continue
					}
					nextMode := replayState.recoveryMode()
					if !replayState.advanceOnAuthExhaustion() {
						break
					}
					if advanced := replayState.recoveryMode(); advanced != nextMode {
						logRecovery("stream_recovery_advance", advanced.String(), err)
					}
					excludedAuthIDs = replayState.excludedAuthIDs()
					holdUntilComplete = !downstreamDuplex && replayState.holdUntilComplete()
					retryCtx = withStreamReplayExcludedAuthIDs(ctx, excludedAuthIDs)
					retryCtx = withStreamReplayState(retryCtx, replayState)
				}
			}
			failed = true
			if replayUnsafe {
				logRecovery("stream_recovery_stop", string(retryStopReplayUnsafe), err)
				err = wrapRequestStopError(err)
			} else {
				logRecovery("stream_recovery_stop", "terminal_error", err)
			}
			if holdUntilComplete {
				discardPending()
			} else if len(pending) > 0 {
				if (!downstreamDuplex && shouldDeferUnbufferedBootstrapFlush(activeReplay, m)) || (!deliveredAny && !creditsContinue && !IsRequestScopedContinueError(err)) {
					// Uncommitted bootstrap frames must not leak after a terminal
					// pre-output failure; bootstrap retries / continue rules own recovery.
					discardPending()
				} else if !flushPending() {
					return nil, false
				}
			}
			if cancelUpstream != nil {
				cancelUpstream()
			}
			action, okAction := matchRequestScopedErrorAction(auth, err, m.requestScopedErrorConfig(ctx))
			if okAction && !isRequestTerminatedError(err) && !isRequestStopError(err) && !isAntigravityTerminalPolicyStopError(provider, err) {
				if isRequestScopedStop(action, okAction) {
					err = wrapRequestStopError(err)
				} else if !(creditsStream && isAntigravityValidationRequiredError(err) && !creditsContinue) {
					// Fenced Antigravity credits validation stays terminal unless
					// recordFailure already marked a handler-owned continuation.
					err = wrapRequestScopedContinueError(err)
				}
			}
			poolProviders := routeProvidersFromContext(ctx)
			if len(poolProviders) == 0 && strings.TrimSpace(provider) != "" {
				poolProviders = []string{provider}
			}
			poolModel := routeModel
			if strings.TrimSpace(poolModel) == "" {
				poolModel = resultModel
			}
			failedAuthID := ""
			if auth != nil {
				failedAuthID = auth.ID
			}
			err = m.AnnotateMidStreamOverloadRetryAfter(ctx, poolProviders, poolModel, opts, failedAuthID, err)
			_ = send(cliproxyexecutor.StreamChunk{Err: err})
			// Home owns the selection until the original producer terminates.
			// Drain after the terminal error without releasing its accounting early.
			if m.HomeEnabled() {
				for {
					select {
					case <-ctx.Done():
						return nil, false
					case _, open := <-source:
						if !open {
							return nil, false
						}
					}
				}
			}
			discardStreamChunksForReservation(reservation, source)
			return nil, false
		}
		processNext := func(next cliproxyexecutor.StreamChunk, ok bool, source <-chan cliproxyexecutor.StreamChunk, rewrite bool) (<-chan cliproxyexecutor.StreamChunk, bool, bool) {
			if !ok {
				// SPEC #192: under enforce, a clean close without response.completed
				// is incomplete even when no incomplete flag was observed (near-empty).
				comp, incomp := completionTracker.Flush()
				sawCompleted = sawCompleted || comp
				sawIncomplete = sawIncomplete || incomp
				if verifyCompletion() && !sawCompleted && !failed {
					retry, okRetry := processError(incompleteStreamError(midstreamAcc.chatLength), source)
					if okRetry {
						return retry, true, false
					}
					return nil, false, true
				}
				if !holdUntilComplete && !flushPending() {
					return nil, false, true
				}
				closed := make(chan cliproxyexecutor.StreamChunk)
				close(closed)
				return closed, false, false
			}
			if next.Err != nil {
				retry, okRetry := processError(next.Err, source)
				if okRetry {
					return retry, true, false
				}
				return nil, false, true
			}
			if !processPayload(next, rewrite) {
				drainCanceled(source)
				return nil, false, true
			}
			return source, false, false
		}

		current := remaining
		applyRewrite := true
		for {
			switched := false
			for chunkIdx, chunk := range buffered {
				if chunk.Err != nil {
					var retry <-chan cliproxyexecutor.StreamChunk
					retry, okRetry := processError(chunk.Err, current)
					if okRetry {
						current = retry
						applyRewrite = false
						buffered = nil
						switched = true
						break
					}
					return
				}
				if !processPayload(chunk, applyRewrite) {
					for _, rem := range buffered[chunkIdx+1:] {
						if shouldRecordCanceledUpstreamError(provider, rem.Err) && outcomeState.CompareAndSwap(streamOutcomeNone, streamOutcomeFailure) {
							m.recordCanceledUpstreamCooldown(ctx, currentAuth(), provider, resultModel, routeModel, opts, rem.Err, ephemeralResult, executionSeq)
							failed = true
						}
					}
					drainCanceled(current)
					return
				}
			}
			if buffered != nil {
				buffered = nil
			}
			if !switched && !committed && len(pending) > 0 {
				if bootstrapTimeoutCh == nil {
					select {
					case next, ok := <-current:
						retry, didSwitch, stop := processNext(next, ok, current, applyRewrite)
						if stop {
							return
						}
						if didSwitch {
							current = retry
							applyRewrite = false
							switched = true
						} else {
							current = retry
						}
					default:
						if !holdUntilComplete && !deferPreambleFlush {
							if !flushPending() {
								return
							}
						}
					}
				} else {
					select {
					case next, ok := <-current:
						retry, didSwitch, stop := processNext(next, ok, current, applyRewrite)
						if stop {
							return
						}
						if didSwitch {
							current = retry
							applyRewrite = false
							switched = true
						} else {
							current = retry
						}
					case <-bootstrapTimeoutCh:
						retry, didSwitch := processError(&Error{Code: "stream_bootstrap_timeout", Message: "upstream stream produced no payload before bootstrap timeout", Retryable: true, HTTPStatus: http.StatusGatewayTimeout}, current)
						if didSwitch {
							current = retry
							applyRewrite = false
							switched = true
						} else {
							return
						}
					}
				}
			}
			if switched {
				continue
			}
			for {
				var (
					chunk cliproxyexecutor.StreamChunk
					ok    bool
				)
				if !committed && bootstrapTimeoutCh != nil {
					select {
					case <-ctx.Done():
						discardPending()
						drainCanceled(current)
						logRecovery("stream_recovery_stop", "client_canceled", ctx.Err())
						return
					case <-bootstrapTimeoutCh:
						retry, okRetry := processError(&Error{Code: "stream_bootstrap_timeout", Message: "upstream stream produced no payload before bootstrap timeout", Retryable: true, HTTPStatus: http.StatusGatewayTimeout}, current)
						if okRetry {
							current = retry
							applyRewrite = false
							switched = true
							break
						}
						return
					case chunk, ok = <-current:
					}
				} else if holdUntilComplete {
					select {
					case <-ctx.Done():
						discardPending()
						drainCanceled(current)
						logRecovery("stream_recovery_stop", "client_canceled", ctx.Err())
						return
					case chunk, ok = <-current:
					}
				} else {
					// Deliver handshake metadata before waiting for more upstream data.
					// Interactive clients need the response ID to interrupt an HTTP turn.
					select {
					case chunk, ok = <-current:
					default:
						if !deferPreambleFlush {
							if !flushPending() {
								return
							}
						}
						select {
						case <-ctx.Done():
							drainCanceled(current)
							return
						case chunk, ok = <-current:
						}
					}
				}
				if !ok {
					comp, incomp := completionTracker.Flush()
					sawCompleted = sawCompleted || comp
					sawIncomplete = sawIncomplete || incomp
					if verifyCompletion() && !sawCompleted && !failed {
						retry, okRetry := processError(incompleteStreamError(midstreamAcc.chatLength), current)
						if okRetry {
							current = retry
							applyRewrite = false
							switched = true
							break
						}
						return
					}
					break
				}
				if chunk.Err != nil {
					retry, okRetry := processError(chunk.Err, current)
					if okRetry {
						current = retry
						applyRewrite = false
						switched = true
						break
					}
					return
				}
				if !processPayload(chunk, applyRewrite) {
					drainCanceled(current)
					return
				}
			}
			if switched {
				continue
			}
			if failed {
				return
			}
			break
		}
		if !replayed {
			if tail := finishForceMappedStreamChunks(rewriter); len(tail) > 0 {
				if !processPayload(cliproxyexecutor.StreamChunk{Payload: tail}, false) {
					return
				}
			}
		}
		if holdUntilComplete {
			if !failed && sawCompleted && len(pending) > 0 && !flushPending() {
				return
			}
		} else if !committed && len(pending) > 0 && !flushPending() {
			return
		}
		if !failed && ctx.Err() == nil {
			clearMidstreamOriginalResendAccounting(ctx)
		}
		if !failed && !replayed && ctx.Err() == nil && (ephemeralResult || claudeOAuthRequestCancellation(ctx, auth, nil) == nil) {
			recordSuccess(ctx, sawCompleted && !sawIncomplete)
			if reservation != nil && ctx.Err() == nil {
				if sawCompleted && !sawIncomplete {
					reservation.completePersistentProbe()
				} else {
					reservation.validationFailed = true
				}
			}
		}
	}()
	return &cliproxyexecutor.StreamResult{Headers: headers, Chunks: out}
}

func (m *Manager) canRetryReasoningLength(ctx context.Context, auth *Auth, model string, opts cliproxyexecutor.Options) bool {
	if !PersistentRetryPilot(ctx) {
		return true
	}
	b := requestBudgetFromContext(ctx)
	gate := providerRetryGateFromContext(ctx)
	if auth != nil && gate.canRetryAfterTransient(auth.ID) {
		return true
	}
	retries, maxCredentials, _ := m.retrySettings()
	snapshot, _ := RequestBudgetSnapshotFromContext(ctx)
	if retries < 0 || snapshot.Round < retries {
		return true
	}
	if maxCredentials > 0 && b.routeCount() >= maxCredentials {
		return false
	}
	return m.scheduledOpportunity(ctx, routeProvidersFromContext(ctx), model, opts, b.credentialSnapshot(), nil).ready
}

func incompleteStreamError(reasoningOnlyLength bool) *Error {
	err := &Error{Code: "incomplete_stream", Message: "upstream stream closed before response.completed", Retryable: true}
	if reasoningOnlyLength {
		// Treat a discarded reasoning-only finish as a transient gateway
		// failure at the same-credential gate, including with cooling enabled.
		err.HTTPStatus = http.StatusBadGateway
	}
	return err
}

func shouldDeferUnbufferedBootstrapFlush(replay streamReplayCoordinator, m *Manager) bool {
	return replay != nil && m != nil && m.requestRetryLimit() < 0
}

func streamPayloadCommitsOutput(payload []byte) bool {
	if len(payload) == 0 {
		return false
	}
	for _, rawLine := range bytes.Split(payload, []byte("\n")) {
		line := bytes.TrimSpace(rawLine)
		if len(line) == 0 || bytes.HasPrefix(line, []byte(":")) || bytes.HasPrefix(line, []byte("event:")) || bytes.HasPrefix(line, []byte("id:")) || bytes.HasPrefix(line, []byte("retry:")) {
			continue
		}
		data := line
		if bytes.HasPrefix(line, []byte("data:")) {
			data = bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		}
		if bytes.Equal(data, []byte("[DONE]")) || len(data) == 0 {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal(data, &obj); err != nil || len(obj) == 0 {
			// Truncated JSON objects (e.g. incomplete response.created) are not
			// client-visible generation. Opaque non-JSON text still commits.
			trimmed := bytes.TrimSpace(data)
			if len(trimmed) > 0 && trimmed[0] == '{' {
				continue
			}
			return true
		}
		eventType, _ := obj["type"].(string)
		switch strings.ToLower(strings.TrimSpace(eventType)) {
		case "response.created", "response.in_progress", "response.metadata", "codex.response.metadata", "codex.rate_limits", "rate_limits.updated", "keepalive", "ping":
			continue
		case "response.output_item.added", "response.output_item.done",
			"response.content_part.added", "response.content_part.done",
			"response.reasoning_summary_part.added", "response.reasoning_summary_part.done",
			"response.reasoning_summary_text.done", "response.reasoning_text.done", "response.output_text.done":
			if util.IsResponsesBootstrapEvent(eventType, data) {
				continue
			}
			return true
		case "message_start":
			// Codex-to-Claude translation emits this envelope before any model
			// output. Keep it pending so an incomplete upstream can be replayed
			// without exposing a failed message ID to the Claude client.
			message, _ := obj["message"].(map[string]any)
			content, _ := message["content"].([]any)
			if len(content) == 0 {
				continue
			}
			return true
		case "content_block_start":
			block, _ := obj["content_block"].(map[string]any)
			blockType, _ := block["type"].(string)
			if (blockType == "text" && block["text"] == "") ||
				(blockType == "thinking" && block["thinking"] == "") {
				continue
			}
			return true
		case "content_block_delta":
			delta, _ := obj["delta"].(map[string]any)
			deltaType, _ := delta["type"].(string)
			// Encrypted reasoning signatures carry replay state, not visible
			// output. Do not let a signature-only thinking block disable retry.
			if deltaType == "signature_delta" ||
				(deltaType == "text_delta" && delta["text"] == "") ||
				(deltaType == "thinking_delta" && delta["thinking"] == "") {
				continue
			}
			return true
		case "content_block_stop":
			// A visible block already committed at its content event. Closing
			// an empty or signature-only block does not commit new output.
			continue
		case "response.completed", "response.done":
			return true
		case "response.output_text.delta", "response.reasoning_text.delta", "response.reasoning_summary_text.delta", "response.refusal.delta":
			if delta, ok := obj["delta"].(string); ok && strings.TrimSpace(delta) == "" {
				continue
			}
			return true
		case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
			if delta, ok := obj["delta"].(string); ok && delta == "" {
				continue
			}
			return true
		default:
			return true
		}
	}
	return false
}

// streamCompletionTracker buffers partial SSE/JSON lines across chunk boundaries
// so completion and incomplete markers split across chunks are still recognized.
type streamCompletionTracker struct {
	lineBuf []byte
}

func (s *streamCompletionTracker) Observe(payload []byte) (completed, incomplete bool) {
	if len(payload) == 0 {
		return false, false
	}
	if len(s.lineBuf) == 0 && payload[len(payload)-1] == '\n' {
		return streamPayloadCompletionFlags(payload)
	}
	s.lineBuf = append(s.lineBuf, payload...)
	for {
		idx := bytes.IndexByte(s.lineBuf, '\n')
		if idx < 0 {
			break
		}
		line := s.lineBuf[:idx+1]
		s.lineBuf = s.lineBuf[idx+1:]
		comp, incomp := streamPayloadCompletionFlags(line)
		if comp {
			completed = true
		}
		if incomp {
			incomplete = true
		}
	}
	if len(s.lineBuf) > 0 {
		trimmed := bytes.TrimSpace(s.lineBuf)
		data := trimmed
		if bytes.HasPrefix(data, []byte("data:")) {
			data = bytes.TrimSpace(bytes.TrimPrefix(data, []byte("data:")))
		}
		if len(data) >= 2 && data[0] == '{' && data[len(data)-1] == '}' && json.Valid(data) {
			comp, incomp := jsonObjectCompletionFlags(data)
			if comp {
				completed = true
			}
			if incomp {
				incomplete = true
			}
			s.lineBuf = nil
			return completed, incomplete
		}
		const maxLineBuf = 1 << 20
		if !mayBeCompletionLinePrefix(s.lineBuf) || len(s.lineBuf) > maxLineBuf {
			s.lineBuf = nil
		}
	}
	return completed, incomplete
}

func mayBeCompletionLinePrefix(buf []byte) bool {
	trimmed := bytes.TrimSpace(buf)
	if len(trimmed) == 0 {
		return false
	}
	if trimmed[0] == '{' {
		return true
	}
	const dataPrefix = "data:"
	if len(trimmed) < len(dataPrefix) {
		return bytes.HasPrefix([]byte(dataPrefix), trimmed)
	}
	if !bytes.HasPrefix(trimmed, []byte(dataPrefix)) {
		return false
	}
	rest := bytes.TrimSpace(trimmed[len(dataPrefix):])
	return len(rest) == 0 || rest[0] == '{'
}

func (s *streamCompletionTracker) Flush() (completed, incomplete bool) {
	if len(s.lineBuf) == 0 {
		return false, false
	}
	rem := s.lineBuf
	s.lineBuf = nil
	return streamPayloadCompletionFlags(rem)
}

func streamPayloadCompletionFlags(payload []byte) (completed, incomplete bool) {
	if len(payload) == 0 {
		return false, false
	}
	for _, rawLine := range bytes.Split(payload, []byte("\n")) {
		line := bytes.TrimSpace(rawLine)
		if len(line) == 0 || bytes.HasPrefix(line, []byte(":")) || bytes.HasPrefix(line, []byte("event:")) || bytes.HasPrefix(line, []byte("id:")) || bytes.HasPrefix(line, []byte("retry:")) {
			continue
		}
		data := line
		if bytes.HasPrefix(line, []byte("data:")) {
			data = bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		}
		if bytes.Equal(data, []byte("[DONE]")) {
			continue
		}
		if len(data) < 2 || data[0] != '{' || data[len(data)-1] != '}' {
			continue
		}
		comp, incomp := jsonObjectCompletionFlags(data)
		if comp {
			completed = true
		}
		if incomp {
			incomplete = true
		}
	}
	return completed, incomplete
}

// anthropicStopReasonFlags classifies an Anthropic stop_reason value with the
// same allow/deny semantics for both streaming message_delta events and
// non-streaming message payloads.
func anthropicStopReasonFlags(stopReason string) (completed, incomplete bool) {
	switch strings.ToLower(strings.TrimSpace(stopReason)) {
	case "max_tokens", "stopsequencemaxtokens", "refusal", "model_context_window_exceeded", "pause_turn":
		return false, true
	case "end_turn", "stop_sequence", "tool_use":
		return true, false
	}
	return false, false
}

// geminiCandidatesCompletionFlags inspects a Gemini/Antigravity candidates slice
// and classifies terminal finishReason values as completed or incomplete.
func geminiCandidatesCompletionFlags(candidates []any) (completed, incomplete bool) {
	for _, item := range candidates {
		cand, okCand := item.(map[string]any)
		if !okCand {
			continue
		}
		fr, okFR := cand["finishReason"].(string)
		if !okFR {
			continue
		}
		switch strings.ToUpper(strings.TrimSpace(fr)) {
		case "MAX_TOKENS",
			"SAFETY",
			"RECITATION",
			"OTHER",
			"MALFORMED_FUNCTION_CALL",
			"UNEXPECTED_TOOL_CALL",
			"MALFORMED_RESPONSE",
			"PROHIBITED_CONTENT",
			"BLOCKLIST",
			"SPII",
			"IMAGE_SAFETY",
			"LANGUAGE",
			"NO_IMAGE":
			incomplete = true
		case "STOP":
			completed = true
		}
	}
	return completed, incomplete
}

func isInteractionsIncompleteFinishReason(finishReason string) bool {
	switch strings.ToLower(strings.TrimSpace(finishReason)) {
	case "length", "max_tokens", "max_output_tokens", "content_filter", "safety", "recitation":
		return true
	}
	return false
}

func jsonObjectCompletionFlags(rawJSON []byte) (completed, incomplete bool) {
	return jsonObjectCompletionFlagsWithInteractions(rawJSON, true)
}

func jsonObjectCompletionFlagsWithInteractions(rawJSON []byte, includeInteractionsSSE bool) (completed, incomplete bool) {
	var obj map[string]any
	if err := json.Unmarshal(rawJSON, &obj); err != nil || len(obj) == 0 {
		return false, false
	}
	if obj["error"] != nil {
		return false, true
	}
	eventType, _ := obj["type"].(string)
	eventType = strings.TrimSpace(eventType)
	usedEventTypeField := false
	if includeInteractionsSSE && eventType == "" {
		if interactionEventType, ok := obj["event_type"].(string); ok {
			eventType = strings.TrimSpace(interactionEventType)
			usedEventTypeField = eventType != ""
		}
	}
	status, _ := obj["status"].(string)
	status = strings.ToLower(strings.TrimSpace(status))
	respObj, hasRespObj := obj["response"].(map[string]any)
	if hasRespObj {
		if respObj["error"] != nil || respObj["incomplete_details"] != nil {
			incomplete = true
		}
		if respStatus, _ := respObj["status"].(string); strings.TrimSpace(respStatus) != "" {
			status = strings.ToLower(strings.TrimSpace(respStatus))
		}
	}
	isInteraction := false
	if includeInteractionsSSE {
		if obj["incomplete_details"] != nil {
			incomplete = true
		}
		objectType, _ := obj["object"].(string)
		objectType = strings.ToLower(strings.TrimSpace(objectType))
		interactionObj, hasInteractionObj := obj["interaction"].(map[string]any)
		isInteraction = hasInteractionObj || objectType == "interaction"
		if hasInteractionObj {
			if interactionObj["error"] != nil || interactionObj["incomplete_details"] != nil {
				incomplete = true
			}
			if interactionStatus, _ := interactionObj["status"].(string); strings.TrimSpace(interactionStatus) != "" {
				status = strings.ToLower(strings.TrimSpace(interactionStatus))
			}
			if fr, okFR := interactionObj["finish_reason"].(string); okFR && isInteractionsIncompleteFinishReason(fr) {
				incomplete = true
			}
		}
		if isInteraction || strings.HasPrefix(eventType, "interaction.") || (usedEventTypeField && eventType == "finish") {
			if fr, okFR := obj["finish_reason"].(string); okFR && isInteractionsIncompleteFinishReason(fr) {
				incomplete = true
			}
		}
	}
	switch status {
	case "incomplete", "failed", "cancelled", "canceled":
		return false, true
	case "completed", "requires_action":
		if isInteraction {
			completed = true
		}
	}
	switch eventType {
	case "response.incomplete", "response.failed", "response.cancelled", "response.canceled", "error":
		return false, true
	case "interaction.incomplete", "interaction.failed", "interaction.cancelled", "interaction.canceled":
		if includeInteractionsSSE {
			return false, true
		}
	case "response.completed", "response.done", "message_stop":
		if status == "" || status == "completed" {
			return true, incomplete
		}
		return false, true
	case "interaction.completed", "interaction.complete", "interaction.done":
		if includeInteractionsSSE {
			if status == "" || status == "completed" || status == "requires_action" {
				return true, incomplete
			}
			return false, true
		}
	case "finish":
		if includeInteractionsSSE && usedEventTypeField {
			if status == "" || status == "completed" || status == "requires_action" {
				return true, incomplete
			}
			return false, true
		}
	case "message_delta":
		if deltaObj, ok := obj["delta"].(map[string]any); ok {
			if sr, okSR := deltaObj["stop_reason"].(string); okSR {
				deltaCompleted, deltaIncomplete := anthropicStopReasonFlags(sr)
				if deltaIncomplete {
					incomplete = true
				}
				if deltaCompleted {
					completed = true
				}
			}
		}
	}
	if choices, ok := obj["choices"].([]any); ok {
		for _, item := range choices {
			choice, okChoice := item.(map[string]any)
			if !okChoice {
				continue
			}
			fr, okFR := choice["finish_reason"].(string)
			if !okFR {
				continue
			}
			switch strings.ToLower(strings.TrimSpace(fr)) {
			case "length", "content_filter":
				incomplete = true
			case "stop", "tool_calls", "function_call", "end_turn":
				completed = true
			}
		}
	}
	if candidates, ok := obj["candidates"].([]any); ok {
		candCompleted, candIncomplete := geminiCandidatesCompletionFlags(candidates)
		if candCompleted {
			completed = true
		}
		if candIncomplete {
			incomplete = true
		}
	}
	if hasRespObj {
		if candidates, ok := respObj["candidates"].([]any); ok {
			candCompleted, candIncomplete := geminiCandidatesCompletionFlags(candidates)
			if candCompleted {
				completed = true
			}
			if candIncomplete {
				incomplete = true
			}
		}
	}
	return completed, incomplete
}

func streamPayloadWasInterrupted(payload []byte) bool {
	for _, raw := range bytes.Split(payload, []byte("\n")) {
		data := bytes.TrimSpace(bytes.TrimPrefix(bytes.TrimSpace(raw), []byte("data:")))
		if ojson.GetBytesNoCopy(data, "type").String() == "response.incomplete" &&
			ojson.GetBytesNoCopy(data, "response.incomplete_details.reason").String() == "interrupted" {
			return true
		}
	}
	return false
}

func isCompletedExecutionPayload(payload []byte) bool {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return false
	}
	var obj map[string]any
	if err := json.Unmarshal(trimmed, &obj); err != nil || len(obj) == 0 {
		return false
	}
	if obj["error"] != nil || obj["incomplete_details"] != nil {
		return false
	}
	comp, incomp := jsonObjectCompletionFlags(trimmed)
	if incomp {
		return false
	}
	if comp {
		return true
	}
	status, _ := obj["status"].(string)
	status = strings.ToLower(strings.TrimSpace(status))
	if respObj, ok := obj["response"].(map[string]any); ok {
		if respObj["error"] != nil || respObj["incomplete_details"] != nil {
			return false
		}
		if respStatus, _ := respObj["status"].(string); strings.TrimSpace(respStatus) != "" {
			status = strings.ToLower(strings.TrimSpace(respStatus))
		}
	}
	switch status {
	case "incomplete", "failed", "cancelled", "canceled", "in_progress", "queued":
		return false
	case "completed":
		return true
	}
	if objType, _ := obj["type"].(string); strings.TrimSpace(objType) == "message" {
		if stopReason, ok := obj["stop_reason"].(string); ok {
			comp, incomp := anthropicStopReasonFlags(stopReason)
			if comp || incomp {
				return comp && !incomp
			}
		}
	}
	if output, ok := obj["output"].([]any); ok && len(output) > 0 && status == "" {
		return true
	}
	return false
}

// countStreamAliasFailure records one failed upstream model attempt.
// stop means this provider has used 1+n transient calls and must not try
// another alias. When the failure is the one being returned, it is marked so
// the outer sweep does not count the same call again. Home mode keeps its
// bypass and does not record the attempt here.
func (m *Manager) countStreamAliasFailure(ctx context.Context, provider, authID string, err error, opts cliproxyexecutor.Options, returning bool) (stop bool) {
	if m != nil && m.HomeEnabled() {
		return false
	}
	gate := providerRetryGateFromContext(ctx)
	if gate == nil || err == nil {
		return false
	}
	if isResponsesCompactAvailabilityNeutralError(opts, err, resultErrorFromError(err)) {
		return false
	}
	stop = gate.Observe(provider, authID, err)
	recordProviderRetryGate(ctx, gate)
	if returning || stop {
		gate.markStreamReturnObserved()
	}
	return stop
}

func (m *Manager) executeStreamWithModelPool(ctx context.Context, executor ProviderExecutor, auth *Auth, provider string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, routeModel, executionModel string, execModels []string, pooled bool, aliasResult OAuthModelAliasResult, routing *apiKeyModelRoutingSnapshot, allowRetry bool, ephemeralResult bool) (*cliproxyexecutor.StreamResult, error) {
	return m.executeStreamWithModelPoolAndAttemptHook(ctx, executor, auth, provider, req, opts, routeModel, executionModel, execModels, pooled, aliasResult, routing, allowRetry, ephemeralResult, nil)
}

func (m *Manager) executeStreamWithModelPoolAndAttemptHook(ctx context.Context, executor ProviderExecutor, auth *Auth, provider string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, routeModel, executionModel string, execModels []string, pooled bool, aliasResult OAuthModelAliasResult, routing *apiKeyModelRoutingSnapshot, allowRetry bool, ephemeralResult bool, onUpstreamAttempt func(*Auth)) (*cliproxyexecutor.StreamResult, error) {
	if executor == nil {
		return nil, &Error{Code: "executor_not_found", Message: "executor not registered"}
	}
	executor = executorForAuth(executor, auth)
	reservation, _ := ctx.Value(persistentReservationKey{}).(*routeReservation)
	discard := func(chunks <-chan cliproxyexecutor.StreamChunk) {
		discardStreamChunksForReservation(reservation, chunks)
	}
	baseCtx := contextWithRequestedModelAlias(ctx, opts, routeModel)
	ctx = baseCtx
	var lastErr error
	var upstreamErr error
	didRefreshOnUnauthorized := false
	readBootstrap := func(attemptCtx context.Context, cancelAttempt context.CancelFunc, ch <-chan cliproxyexecutor.StreamChunk) ([]cliproxyexecutor.StreamChunk, bool, error) {
		timeout := streamBootstrapTimeoutRemaining(attemptCtx, m.streamBootstrapTimeoutForProvider(provider))
		buffered, closed, errBootstrap := readStreamBootstrapWithTimeout(attemptCtx, ch, timeout)
		var timeoutErr *Error
		if errors.As(errBootstrap, &timeoutErr) && timeoutErr != nil && timeoutErr.Code == "stream_bootstrap_timeout" {
			cancelAttempt()
		}
		return buffered, closed, errBootstrap
	}
	for idx, execModel := range execModels {
		if err := m.waitForAliasRetry(baseCtx, providerRetryGateFromContext(baseCtx), auth, provider, lastErr); err != nil {
			return nil, err
		}
		ctx = withUpstreamAttemptProvider(m.newUpstreamAttemptContext(baseCtx), provider)
		resultModel := m.stateModelForExecution(auth, routeModel, execModel, pooled)
		execReq := req
		execReq.Model = execModel
		if executionModel != "" {
			execReq.Model = executionModel
		}
		execOpts := opts
		payload := execOpts.OriginalRequest
		if len(payload) == 0 {
			payload = execReq.Payload
		}
		execOpts.Metadata = ensureCanonicalSessionMetadata(execOpts.Metadata, execOpts.Headers, payload)
		execOpts.Metadata = cloneRequestMetadata(execOpts.Metadata)
		var errIntercept error
		execReq, execOpts, errIntercept = prepareRequestAfterAuth(ctx, executor, auth, provider, execReq, execOpts, requestedModelAliasFromOptions(execOpts, routeModel))
		var routeErr *requestRouteError
		if errIntercept != nil && !errors.As(errIntercept, &routeErr) {
			if isCredentialTerminatedError(errIntercept) && auth != nil {
				recordRequestRefusedAuth(ctx, auth.ID)
			}
			return nil, errIntercept
		}
		execReq = attachResolvedExecutionModelInfo(routing, execReq, auth, routeModel, execModel, executionModel != "")
		if errCtx := ctx.Err(); errCtx != nil {
			return nil, errCtx
		}
		entry := logEntryWithRequestID(ctx)
		ctx = syncMetadataSessionToContext(ctx, execOpts.Metadata)
		executionSeq := m.nextExecutionSeq()
		startStream := time.Now()
		accessToken := authAccessTokenForRequest(ctx, auth, execOpts.Headers)
		if onUpstreamAttempt != nil {
			onUpstreamAttempt(auth)
		}
		var activeAuth *atomic.Pointer[Auth]
		startAttempt := func() (context.Context, context.CancelFunc, func()) {
			// Isolate the auth snapshot so a late callback from an abandoned
			// attempt cannot change the credentials attributed to its retry.
			attemptActiveAuth := &atomic.Pointer[Auth]{}
			activeAuth = attemptActiveAuth
			attemptCtx, cancel := context.WithCancel(ctx)
			attemptCtx = withStreamBootstrapDeadline(attemptCtx, m.streamBootstrapTimeoutForProvider(provider))
			attemptCtx = m.withExecutionAuthRefresh(attemptCtx, executionAuthRefreshOptions{
				ephemeral: ephemeralResult,
				onAuthUpdated: func(updated *Auth) {
					if updated != nil {
						attemptActiveAuth.Store(updated.Clone())
					}
				},
			})
			return attemptCtx, cancel, func() {
				if updated := attemptActiveAuth.Load(); updated != nil {
					auth = updated
					accessToken = authAccessTokenForRequest(attemptCtx, updated, execOpts.Headers)
				}
			}
		}
	retryCodexStream:
		attemptCtx, cancelAttempt, syncActiveAuth := startAttempt()
		abandonCanceledAttempt := func(res *cliproxyexecutor.StreamResult, err error) {
			cancelAttempt()
			syncActiveAuth()
			if shouldRecordCanceledUpstreamError(provider, err) {
				m.recordCanceledUpstreamCooldown(ctx, auth, provider, resultModel, routeModel, execOpts, err, ephemeralResult, executionSeq)
				if res != nil {
					discard(res.Chunks)
				}
			} else if res != nil {
				m.drainCanceledStreamChunks(ctx, auth.Clone(), activeAuth.Load, provider, resultModel, routeModel, execOpts, ephemeralResult, executionSeq, res.Chunks, nil)
			}
		}
		var streamResult *cliproxyexecutor.StreamResult
		errStream := errIntercept
		if errStream == nil {
			streamResult, errStream = m.streamGateAttemptWithTimeout(m.withBusinessInferenceBudget(attemptCtx, auth, execReq, execOpts, routeModel), executor, auth, execReq, execOpts)
		}
		syncActiveAuth()
		errStream = markUpstreamExecutionAttemptFromContext(attemptCtx, errStream)
		if errIntercept == nil && !executorReportsAntigravityBusinessAttempt(executor) && (errStream == nil || hasUpstreamExecutionAttempt(errStream)) {
			recordRequestExecutedAuth(ctx, auth.ID)
		}
		errStream = markAttemptProvider(errStream, provider)
		durationStream := time.Since(startStream)
		if errStream != nil {
			if isHomeExecutorPluginUnavailableError(errStream) {
				cancelAttempt()
				return nil, errStream
			}
			if errCtx := ctx.Err(); errCtx != nil {
				abandonCanceledAttempt(streamResult, errStream)
				return nil, errCtx
			}
			cancelAttempt()
			if streamResult != nil {
				discard(streamResult.Chunks)
			}
			lockAntigravityRequestAfterUnauthorized(ctx, provider, errStream)
			if allowRetry && !ephemeralResult && errIntercept == nil && budgetCanRepeat(ctx) {
				alreadyTried := didRefreshOnUnauthorized
				refreshed, okRefresh, errRefresh := m.refreshAfterUnauthorizedForRequest(newUpstreamAttemptContext(ctx), auth, errStream, alreadyTried, execOpts.Headers)
				if errRefresh != nil {
					return nil, errRefresh
				}
				if okRefresh {
					auth = refreshed
					publishSelectedAuthMetadata(execOpts.Metadata, auth)
					didRefreshOnUnauthorized = true
					ctx = m.newUpstreamAttemptContext(ctx)
					ctx = syncMetadataSessionToContext(ctx, execOpts.Metadata)
					executionSeq = m.nextExecutionSeq()
					startRetry := time.Now()
					accessToken = authAccessTokenForRequest(ctx, auth, execOpts.Headers)
					attemptCtx, cancelAttempt, syncActiveAuth = startAttempt()
					streamResult, errStream = m.streamGateAttemptWithTimeout(m.withBusinessInferenceBudget(attemptCtx, auth, execReq, execOpts, routeModel), executor, auth, execReq, execOpts)
					syncActiveAuth()
					errStream = markUpstreamExecutionAttemptFromContext(attemptCtx, errStream)
					if !executorReportsAntigravityBusinessAttempt(executor) && (errStream == nil || hasUpstreamExecutionAttempt(errStream)) {
						recordRequestExecutedAuth(ctx, auth.ID)
					}
					errStream = markAttemptProvider(errStream, provider)
					durationRetry := time.Since(startRetry)
					if errStream != nil {
						cancelAttempt()
						warnLogUpstreamFailure(ctx, entry, provider, execModel, auth, durationRetry, errStream)
						if errCtx := ctx.Err(); errCtx != nil {
							abandonCanceledAttempt(streamResult, errStream)
							return nil, errCtx
						}
						if streamResult != nil {
							discard(streamResult.Chunks)
						}
					}
				} else {
					warnLogUpstreamFailure(ctx, entry, provider, execModel, auth, durationStream, errStream)
				}
			} else {
				warnLogUpstreamFailure(ctx, entry, provider, execModel, auth, durationStream, errStream)
			}
		}
		if !ephemeralResult {
			if errCancel := claudeOAuthRequestCancellation(ctx, auth, errStream); errCancel != nil {
				return nil, errCancel
			}
		}
		streamResult, errStream = validateStreamResult(streamResult, errStream)
		if errStream != nil {
			cancelAttempt()
			if streamResult != nil {
				discard(streamResult.Chunks)
			}
		}
		errStream = markUpstreamExecutionAttemptFromContext(ctx, errStream)
		if cliproxyexecutor.IsCodexRepairRejection(errStream) {
			var retry bool
			retry, errStream = m.resolveCodexRepair(ctx, providerRetryGateFromContext(ctx), auth, execOpts, errStream)
			if retry {
				ctx = m.newUpstreamAttemptContext(ctx)
				executionSeq = m.nextExecutionSeq()
				startStream = time.Now()
				goto retryCodexStream
			}
		}
		if ephemeralResult && isHomeExecutorPluginUnavailableError(errStream) {
			return nil, errStream
		}
		if noteScheduledAntigravityFailure(ctx, errStream, auth, provider, execReq.Model) {
			return nil, errStream
		}
		if errStream != nil {
			recordAntigravityAttemptedModelFromAttempt(ctx, attemptCtx, provider, auth.ID, resultModel, errStream)
			rerr := resultErrorFromError(errStream)
			action, okAction := matchRequestScopedErrorAction(auth, errStream, m.requestScopedErrorConfig(ctx))
			result := Result{AuthID: auth.ID, Provider: provider, Model: resultModel, RouteModel: routeModel, Success: false, Error: rerr, Options: execOpts, AccessToken: accessToken, CredentialVersion: auth.CredentialVersion, RegistrationEpoch: auth.RegistrationEpoch, ExecutionSeq: executionSeq}
			result.RetryAfter = retryAfterFromError(errStream)
			if isCredentialScopedError(errStream) {
				result.CredentialScope = true
			}
			applyRequestScopedActionToResult(errStream, action, okAction, &result)
			m.recordPilotStreamResult(ctx, result, auth, ephemeralResult, errStream, okAction)
			if ambiguousImagePeerReset(errStream, execReq, execOpts) {
				markPilotReplayUnsafe(ctx)
				return nil, wrapRequestStopError(errStream)
			}
			errStream = annotateTrustedRetryAfterByHint(errStream)
			if shouldWrapRequestScopedContinueError(provider, errStream, action, okAction) {
				errStream = wrapRequestScopedContinueError(errStream)
			}
			syncPreferredUpstreamError(&upstreamErr, errStream)
			if isRequestStopError(errStream) {
				return nil, errStream
			}
			if isRequestScopedStop(action, okAction) || isAntigravityTerminalPolicyStopError(provider, errStream) {
				return nil, wrapRequestStopError(errStream)
			}
			if okAction {
				lastErr = errStream
				if result.CredentialScope || isPilotRouteRejection(errStream) || isAntigravityRetryDelayCeilingExceeded(provider, result.RetryAfter) {
					return nil, preferredExecutionAttemptError(errStream, upstreamErr)
				}
				if m.countStreamAliasFailure(ctx, provider, auth.ID, errStream, execOpts, idx == len(execModels)-1) || idx == len(execModels)-1 {
					return nil, preferredExecutionAttemptError(lastErr, upstreamErr)
				}
				continue
			}
			if isRequestInvalidError(errStream) || cliproxyexecutor.IsUpstreamWebsocketTurnError(errStream) {
				return nil, errStream
			}
			lastErr = errStream
			if result.CredentialScope || isPilotRouteRejection(errStream) || isAntigravityRetryDelayCeilingExceeded(provider, result.RetryAfter) {
				return nil, preferredExecutionAttemptError(errStream, upstreamErr)
			}
			if m.countStreamAliasFailure(ctx, provider, auth.ID, errStream, execOpts, idx == len(execModels)-1) || idx == len(execModels)-1 {
				return nil, preferredExecutionAttemptError(lastErr, upstreamErr)
			}
			continue
		}

		var preRefreshBootstrap error
		buffered, closed, bootstrapErr := readBootstrap(attemptCtx, cancelAttempt, streamResult.Chunks)
		syncActiveAuth()
		bootstrapErr = markUpstreamExecutionAttemptFromContext(attemptCtx, bootstrapErr)
		if errCtx := ctx.Err(); errCtx != nil {
			abandonCanceledAttempt(streamResult, bootstrapErr)
			return nil, errCtx
		}
		if bootstrapErr != nil {
			cancelAttempt()
			lockAntigravityRequestAfterUnauthorized(ctx, provider, bootstrapErr)
			if allowRetry && !ephemeralResult && budgetCanRepeat(ctx) {
				alreadyTried := didRefreshOnUnauthorized
				refreshed, okRefresh, errRefresh := m.refreshAfterUnauthorizedForRequest(newUpstreamAttemptContext(ctx), auth, bootstrapErr, alreadyTried, execOpts.Headers)
				if errRefresh != nil {
					discard(streamResult.Chunks)
					return nil, errRefresh
				}
				if okRefresh {
					preRefreshBootstrap = newStreamBootstrapError(bootstrapErr, streamResult.Headers)
					discard(streamResult.Chunks)
					auth = refreshed
					publishSelectedAuthMetadata(execOpts.Metadata, auth)
					didRefreshOnUnauthorized = true
					ctx = m.newUpstreamAttemptContext(ctx)
					executionSeq = m.nextExecutionSeq()
					startRetry := time.Now()
					accessToken = authAccessTokenForRequest(ctx, auth, execOpts.Headers)
					attemptCtx, cancelAttempt, syncActiveAuth = startAttempt()
					retryStream, retryErr := m.streamGateAttemptWithTimeout(m.withBusinessInferenceBudget(attemptCtx, auth, execReq, execOpts, routeModel), executor, auth, execReq, execOpts)
					syncActiveAuth()
					retryErr = markUpstreamExecutionAttemptFromContext(ctx, retryErr)
					retryStream, retryErr = validateStreamResult(retryStream, retryErr)
					retryErr = markUpstreamExecutionAttemptFromContext(ctx, retryErr)
					if retryErr != nil {
						cancelAttempt()
						if errCtx := ctx.Err(); errCtx != nil {
							abandonCanceledAttempt(retryStream, retryErr)
							return nil, errCtx
						}
						if retryStream != nil {
							discard(retryStream.Chunks)
						}
						bootstrapErr = retryErr
						warnLogUpstreamFailure(ctx, entry, provider, execModel, auth, time.Since(startRetry), bootstrapErr)
						streamResult = &cliproxyexecutor.StreamResult{}
					} else {
						streamResult = retryStream
						buffered, closed, bootstrapErr = readBootstrap(attemptCtx, cancelAttempt, streamResult.Chunks)
						syncActiveAuth()
						bootstrapErr = markUpstreamExecutionAttemptFromContext(attemptCtx, bootstrapErr)
						if ctx.Err() != nil {
							abandonCanceledAttempt(streamResult, bootstrapErr)
							return nil, ctx.Err()
						}
						if bootstrapErr != nil {
							cancelAttempt()
						}
						bootstrapErr = markUpstreamExecutionAttemptFromContext(ctx, bootstrapErr)
						if bootstrapErr != nil {
							warnLogUpstreamFailure(ctx, entry, provider, execModel, auth, time.Since(startRetry), bootstrapErr)
						}
					}
				} else {
					warnLogUpstreamFailure(ctx, entry, provider, execModel, auth, time.Since(startStream), bootstrapErr)
				}
			} else {
				warnLogUpstreamFailure(ctx, entry, provider, execModel, auth, time.Since(startStream), bootstrapErr)
			}
		}
		if !ephemeralResult {
			if errCancel := claudeOAuthRequestCancellation(ctx, auth, bootstrapErr); errCancel != nil {
				discard(streamResult.Chunks)
				return nil, errCancel
			}
		}
		if cliproxyexecutor.IsCodexRepairRejection(bootstrapErr) {
			var retry bool
			retry, bootstrapErr = m.resolveCodexRepair(ctx, providerRetryGateFromContext(ctx), auth, execOpts, bootstrapErr)
			if retry {
				discard(streamResult.Chunks)
				ctx = m.newUpstreamAttemptContext(ctx)
				executionSeq = m.nextExecutionSeq()
				startStream = time.Now()
				goto retryCodexStream
			}
		}
		if noteScheduledAntigravityFailure(ctx, bootstrapErr, auth, provider, execReq.Model) {
			discard(streamResult.Chunks)
			return nil, bootstrapErr
		}
		if bootstrapErr != nil {
			if !hasUpstreamExecutionAttempt(bootstrapErr) {
				syncPreferredUpstreamError(&upstreamErr, preRefreshBootstrap)
			}
			recordAntigravityAttemptedModelFromAttempt(ctx, attemptCtx, provider, auth.ID, resultModel, bootstrapErr)
			action, okAction := matchRequestScopedErrorAction(auth, bootstrapErr, m.requestScopedErrorConfig(ctx))
			result := Result{AuthID: auth.ID, Provider: provider, Model: resultModel, RouteModel: routeModel, Success: false, Error: resultErrorFromError(bootstrapErr), Options: execOpts, AccessToken: accessToken, CredentialVersion: auth.CredentialVersion, RegistrationEpoch: auth.RegistrationEpoch, ExecutionSeq: executionSeq}
			result.RetryAfter = retryAfterFromError(bootstrapErr)
			result.CredentialScope = isCredentialScopedError(bootstrapErr)
			applyRequestScopedActionToResult(bootstrapErr, action, okAction, &result)
			m.recordPilotStreamResult(ctx, result, auth, ephemeralResult, bootstrapErr, okAction)
			bootstrapErr = annotateTrustedRetryAfterByHint(bootstrapErr)
			discard(streamResult.Chunks)
			if shouldWrapRequestScopedContinueError(provider, bootstrapErr, action, okAction) {
				bootstrapErr = wrapRequestScopedContinueError(bootstrapErr)
			}
			if isRequestScopedStop(action, okAction) || (isAntigravityTerminalPolicyStopError(provider, bootstrapErr) && !isRequestStopError(bootstrapErr)) {
				return nil, wrapRequestStopError(newStreamHeaderError(bootstrapErr, streamResult.Headers))
			}
			if isTerminalRequestStopErrorForProvider(provider, bootstrapErr) || isTOSViolationErrorForProvider(provider, bootstrapErr) || (!okAction && ((!isCredentialScopedError(bootstrapErr) && isRequestInvalidError(bootstrapErr)) || cliproxyexecutor.IsUpstreamWebsocketTurnError(bootstrapErr))) {
				return nil, newStreamHeaderError(bootstrapErr, streamResult.Headers)
			}
			currentErr := newStreamBootstrapError(bootstrapErr, streamResult.Headers)
			syncPreferredUpstreamError(&upstreamErr, currentErr)
			if result.CredentialScope || isPilotRouteRejection(bootstrapErr) || isAntigravityRetryDelayCeilingExceeded(provider, result.RetryAfter) {
				return nil, preferredExecutionAttemptError(currentErr, upstreamErr)
			}
			if okAction || (idx < len(execModels)-1 && (!pilotCodex(ctx, provider) || budgetCanRepeat(ctx))) {
				lastErr = currentErr
				if m.countStreamAliasFailure(ctx, provider, auth.ID, bootstrapErr, execOpts, idx == len(execModels)-1) {
					return nil, preferredExecutionAttemptError(lastErr, upstreamErr)
				}
				continue
			}
			return nil, preferredExecutionAttemptError(currentErr, upstreamErr)
		}

		if closed && len(buffered) == 0 {
			cancelAttempt()
			emptyErr := markUpstreamExecutionAttemptFromContext(ctx, &Error{Code: "empty_stream", Message: "upstream stream ended before first payload", Retryable: true})
			currentErr := newStreamBootstrapError(emptyErr, streamResult.Headers)
			if !hasUpstreamExecutionAttempt(emptyErr) {
				syncPreferredUpstreamError(&upstreamErr, preRefreshBootstrap)
			}
			syncPreferredUpstreamError(&upstreamErr, currentErr)
			warnLogUpstreamFailure(ctx, entry, provider, execModel, auth, time.Since(startStream), emptyErr)
			result := Result{AuthID: auth.ID, Provider: provider, Model: resultModel, RouteModel: routeModel, Success: false, Error: resultErrorFromError(emptyErr), Options: execOpts, AccessToken: accessToken, CredentialVersion: auth.CredentialVersion, RegistrationEpoch: auth.RegistrationEpoch, ExecutionSeq: executionSeq}
			m.recordPilotStreamResult(ctx, result, auth, ephemeralResult, emptyErr, false)
			if idx < len(execModels)-1 {
				lastErr = emptyErr
				if m.countStreamAliasFailure(ctx, provider, auth.ID, emptyErr, execOpts, false) {
					return nil, preferredExecutionAttemptError(currentErr, upstreamErr)
				}
				continue
			}
			m.countStreamAliasFailure(ctx, provider, auth.ID, emptyErr, execOpts, true)
			return nil, preferredExecutionAttemptError(currentErr, upstreamErr)
		}

		remaining := streamResult.Chunks
		if closed {
			closedCh := make(chan cliproxyexecutor.StreamChunk)
			close(closedCh)
			remaining = closedCh
		}
		attemptAliasResult := resolveAttemptAliasResult(routing, auth, routeModel, execModel, aliasResult)
		// Keep the replay coordinator on the request context while isolating the
		// old upstream attempt in attemptCtx. The replay must survive the
		// cancellation that tears down the failed provider connection.
		syncActiveAuth()
		return m.wrapStreamResultWithCancelAndAuthResolver(ctx, auth.Clone(), activeAuth.Load, provider, resultModel, routeModel, streamResult.Headers, buffered, remaining, attemptAliasResult, ephemeralResult, execOpts, executionSeq, cancelAttempt), nil
	}
	if lastErr == nil {
		lastErr = &Error{Code: "auth_not_found", Message: "no upstream model available"}
	}
	return nil, preferredExecutionAttemptError(lastErr, upstreamErr)
}
