package auth

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// providerRetryGate is one sweep's same-provider transient retry budget.
// A sweep is one executeMixedOnce, executeCountMixedOnce, or
// executeStreamMixedOnce round. The caller freezes n at request start and
// builds a new gate for every sweep, so the count resets when the next sweep
// begins. Nested stream replays reuse the sweep gate already on the context
// so the replay ladder cannot multiply the same budget.
//
// The gate only counts, locks, and decides the wait. It does not know whether
// the call was streaming, scheduled, or a token count.
//
// Same-credential wait: a positive Retry-After wins. Otherwise the wait is the
// effective transient cooldown from recoverableFailureRetryAfter — configured
// transient-error-cooldown-seconds, the default minute when that setting is
// unset, or zero when cooling is disabled. A positive
// Retry-After that exceeds max-retry-interval (or any positive Retry-After
// when the ceiling is non-positive) is not waited; the provider is exhausted
// for the rest of the sweep. Selecting a different credential of the same
// provider does not wait.
type providerRetryGate struct {
	n                int
	maxRetryInterval time.Duration
	calls            map[string]int
	// traceCalls counts every upstream call in the sweep. It does not drive the
	// 1+n cap; calls remains the transient-only budget.
	traceCalls  map[string]int
	lastAuth    map[string]string
	retryAfter  map[string]time.Duration
	exhausted   map[string]struct{}
	lock        string
	released    bool
	bypassLimit bool
	onlyAuthID  string
	// sweep is the 1-based index of this gate's pass. A positive value stops a
	// reused stream gate from adopting a nested replay's round number.
	sweep        int
	switchReason string
	// suppressed keeps today's immediate switch when a stream must not be
	// replayed (output already committed is handled by the caller).
	suppressed bool
	// streamReturnObserved is set when the stream model pool already recorded
	// the failure it is returning, so the outer sweep does not count it again.
	streamReturnObserved bool
}

type providerRetryGateKey struct{}

type frozenProviderRetries struct {
	n                int
	maxRetryInterval time.Duration
}

type frozenProviderRetriesKey struct{}

func newProviderRetryGate(n int, maxRetryInterval time.Duration) *providerRetryGate {
	if n < 0 {
		n = 0
	}
	return &providerRetryGate{
		n:                n,
		maxRetryInterval: maxRetryInterval,
		calls:            make(map[string]int),
		traceCalls:       make(map[string]int),
		lastAuth:         make(map[string]string),
		retryAfter:       make(map[string]time.Duration),
		exhausted:        make(map[string]struct{}),
	}
}

// withFrozenProviderRetries captures n and the retry ceiling once. Later
// config reloads do not change an in-flight request.
func (m *Manager) withFrozenProviderRetries(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Value(frozenProviderRetriesKey{}).(frozenProviderRetries); ok {
		return ctx
	}
	n := 0
	var maxWait time.Duration
	if m != nil {
		n = m.ProviderTransientRetries()
		_, _, maxWait = m.retrySettings()
	}
	return context.WithValue(ctx, frozenProviderRetriesKey{}, frozenProviderRetries{n: n, maxRetryInterval: maxWait})
}

func withProviderRetryGate(ctx context.Context, gate *providerRetryGate) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, providerRetryGateKey{}, gate)
}

func providerRetryGateFromContext(ctx context.Context) *providerRetryGate {
	if ctx == nil {
		return nil
	}
	gate, _ := ctx.Value(providerRetryGateKey{}).(*providerRetryGate)
	return gate
}

// streamSameProviderRetryAllowed reports whether a failed stream may stay on
// its provider. Requests that cannot be replayed keep the immediate switch.
func streamSameProviderRetryAllowed(req cliproxyexecutor.Request, opts cliproxyexecutor.Options) bool {
	return !replayUnsafeRequest(req, opts)
}

// suppressStay disables same-provider locking for this sweep. Counts already
// recorded stay recorded; later failures no longer lock or consume the budget.
func (g *providerRetryGate) suppressStay() {
	if g == nil {
		return
	}
	g.suppressed = true
	g.releaseStay()
}

// providerSwitchRetriesExhausted means this sweep already used 1+n transient
// calls on the provider. It is not retry_limit, which stops further sweeps.
const providerSwitchRetriesExhausted = "provider_retries_exhausted"

// providerSwitchRetryAfterExceeded means the provider's Retry-After is past
// max-retry-interval, so this sweep will not wait on that credential.
const providerSwitchRetryAfterExceeded = "provider_retry_after_exceeded"

func (g *providerRetryGate) bindSweep(sweep int) {
	if g == nil || g.sweep > 0 {
		return
	}
	if sweep < 1 {
		sweep = 1
	}
	g.sweep = sweep
}

func (m *Manager) newProviderRetrySweep(ctx context.Context) *providerRetryGate {
	ctx = m.withFrozenProviderRetries(ctx)
	frozen, _ := ctx.Value(frozenProviderRetriesKey{}).(frozenProviderRetries)
	return newProviderRetryGate(frozen.n, frozen.maxRetryInterval)
}

// Observe records one real upstream failure. Transient failures consume the
// per-provider budget and may lock the next pick to that provider. Every
// other failure clears the lock so selection keeps today's immediate behavior.
// stopModels is set only after this provider has used 1+n transient calls and
// n is positive, so n == 0 does not interrupt model-alias fallback.
func (g *providerRetryGate) consumeStreamReturnObserved() bool {
	if g == nil || !g.streamReturnObserved {
		return false
	}
	g.streamReturnObserved = false
	return true
}

func (g *providerRetryGate) markStreamReturnObserved() {
	if g == nil {
		return
	}
	g.streamReturnObserved = true
}

func (g *providerRetryGate) Observe(provider, authID string, err error) (stopModels bool) {
	if g == nil || err == nil {
		return false
	}
	// Every failed upstream call is visible on the trace, including a
	// non-transient failure and a sweep that must not stay on the provider.
	// The transient cap below is unchanged.
	g.noteTraceCall(provider)
	if g.suppressed {
		return false
	}
	if !providerTransientConsumesRetry(err) {
		g.releaseStay()
		return false
	}
	g.noteTransient(provider, authID, retryAfterFromError(err))
	return g.n > 0 && g.exhaustedProvider(provider)
}

// noteTraceCall records one upstream call for the routing trace. It is not
// gated by n, exhaustion, or suppression, and it does not change the cap.
func (g *providerRetryGate) noteTraceCall(provider string) {
	if g == nil {
		return
	}
	key := canonicalSchedulingProvider(provider)
	if key == "" {
		return
	}
	if g.traceCalls == nil {
		g.traceCalls = make(map[string]int)
	}
	g.traceCalls[key]++
}

func (g *providerRetryGate) noteTransient(provider, authID string, retryAfter *time.Duration) {
	if g == nil || g.suppressed || g.n <= 0 {
		return
	}
	key := canonicalSchedulingProvider(provider)
	if key == "" {
		return
	}
	if _, done := g.exhausted[key]; done {
		return
	}
	g.calls[key]++
	g.released = false
	g.onlyAuthID = ""
	g.bypassLimit = false
	if retryAfter != nil && *retryAfter > 0 {
		g.retryAfter[key] = *retryAfter
	} else {
		delete(g.retryAfter, key)
	}
	g.lastAuth[key] = authID
	if g.calls[key] >= 1+g.n {
		g.switchReason = providerSwitchRetriesExhausted
		g.exhaust(key)
		return
	}
	g.lock = key
}

func (g *providerRetryGate) exhaust(key string) {
	if key == "" {
		return
	}
	g.exhausted[key] = struct{}{}
	if g.lock == key {
		g.lock = ""
	}
	g.onlyAuthID = ""
	g.released = false
	g.bypassLimit = false
}

func (g *providerRetryGate) releaseStay() {
	if g == nil {
		return
	}
	g.lock = ""
	g.onlyAuthID = ""
	g.released = false
	g.bypassLimit = false
}

func (g *providerRetryGate) exhaustedProvider(provider string) bool {
	if g == nil {
		return false
	}
	_, ok := g.exhausted[canonicalSchedulingProvider(provider)]
	return ok
}

// Narrow removes providers that already used 1+n transient calls and, while
// a retry is still owed, leaves only the locked provider. n == 0 returns the
// input unchanged.
func (g *providerRetryGate) Narrow(providers []string) []string {
	if g == nil || (g.lock == "" && len(g.exhausted) == 0) {
		return providers
	}
	out := make([]string, 0, len(providers))
	for _, provider := range providers {
		key := canonicalSchedulingProvider(provider)
		if _, done := g.exhausted[key]; done {
			continue
		}
		if g.lock != "" && key != g.lock {
			continue
		}
		out = append(out, provider)
	}
	return out
}

func (g *providerRetryGate) staying() bool {
	return g != nil && g.lock != ""
}

func (g *providerRetryGate) wantsRearm() bool {
	return g.staying() && !g.released
}

func (g *providerRetryGate) lastFailedAuth() string {
	if !g.staying() {
		return ""
	}
	return g.lastAuth[g.lock]
}

// SameCredentialWait is the delay before calling the credential that just
// failed. exhaust means Retry-After is past the ceiling: do not wait.
func (g *providerRetryGate) SameCredentialWait(cooldown time.Duration) (wait time.Duration, exhaust bool) {
	if !g.staying() {
		return 0, false
	}
	if hint := g.retryAfter[g.lock]; hint > 0 {
		if g.maxRetryInterval <= 0 || hint > g.maxRetryInterval {
			return 0, true
		}
		return hint, false
	}
	if cooldown < 0 {
		return 0, false
	}
	return cooldown, false
}

func (g *providerRetryGate) markRearmed(authID string) {
	g.released = true
	g.bypassLimit = true
	g.onlyAuthID = authID
}

func (g *providerRetryGate) consumeBypass() bool {
	if g == nil || !g.bypassLimit {
		return false
	}
	g.bypassLimit = false
	return true
}

func (g *providerRetryGate) pinnedAuth() string {
	if g == nil {
		return ""
	}
	return g.onlyAuthID
}

func (g *providerRetryGate) clearPin() {
	if g == nil {
		return
	}
	g.onlyAuthID = ""
}

func providerTransientConsumesRetry(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if isRequestInvalidError(err) || isRequestStopError(err) || isRequestTerminatedError(err) || isSchedulerRejectError(err) || cliproxyexecutor.IsInferenceAdmissionError(err) || IsTerminalAuthError(err) {
		return false
	}
	status := statusCodeFromError(err)
	switch status {
	case http.StatusTooManyRequests, http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden:
		return false
	}
	class := clienterror.Classify(status, err.Error())
	if class == clienterror.FailureQuotaExhausted {
		return false
	}
	return isRetryableUpstreamFailure(err, class)
}

func (m *Manager) transientRetryCooldown(auth *Auth) time.Duration {
	disable := false
	if m != nil {
		disable = m.cooldownDisabledForAuth(auth)
	}
	now := time.Now()
	if m != nil {
		now = m.getContinuityClock().Now()
	}
	deadline := recoverableFailureRetryAfter(now, disable)
	if deadline.IsZero() || !deadline.After(now) {
		return 0
	}
	return deadline.Sub(now)
}

// rearmSameProviderCredential waits out a same-credential retry and makes that
// credential selectable again. again reports that the sweep loop should pick
// once more; a too-long Retry-After exhausts the provider and still continues
// so another provider can be selected.
func (m *Manager) rearmSameProviderCredential(ctx context.Context, gate *providerRetryGate, tried map[string]struct{}, model string) (bool, error) {
	if m == nil || !gate.wantsRearm() {
		return false, nil
	}
	authID := gate.lastFailedAuth()
	var auth *Auth
	if authID != "" {
		m.mu.RLock()
		auth = m.auths[authID]
		m.mu.RUnlock()
	}
	wait, exhaust := gate.SameCredentialWait(m.transientRetryCooldown(auth))
	if exhaust {
		gate.switchReason = providerSwitchRetryAfterExceeded
		gate.exhaust(gate.lock)
		recordProviderRetryGate(ctx, gate)
		return true, nil
	}
	if wait > 0 {
		// The same signal the scheduler uses, so a long cooldown still emits
		// downstream keep-alives for every provider.
		cliproxyexecutor.NotifyContinuityWaitStart(ctx)
		defer cliproxyexecutor.NotifyContinuityWaitEnd(ctx)
		if err := m.getContinuityClock().Wait(ctx, wait); err != nil {
			return false, err
		}
	} else if ctx != nil {
		// A zero wait does not enter the clock, so a canceled context would
		// otherwise put the same credential back into the sweep.
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	if authID != "" {
		delete(tried, authID)
		m.reopenTransientRetryCredential(authID, model)
	}
	gate.markRearmed(authID)
	return true, nil
}

// reopenTransientRetryCredential drops the transient deadline this request
// already waited out, so the selector can return the same credential. Quota,
// disablement, and credential-scoped blocks are left in place. The wall clock
// and an injected request clock can disagree; the wait above is the policy.
func (m *Manager) reopenTransientRetryCredential(authID, model string) {
	if m == nil || authID == "" {
		return
	}
	release := m.lockAuthMutation(authID)
	defer release()
	m.mu.Lock()
	auth := m.auths[authID]
	if auth == nil || auth.Disabled || auth.Status == StatusDisabled || hasUnauthorizedAuthFailure(auth) {
		m.mu.Unlock()
		return
	}
	if auth.Quota.Exceeded && auth.Quota.Reason == "credential_quota" {
		m.mu.Unlock()
		return
	}
	now := time.Now()
	if state := existingModelState(auth, model); state != nil && !state.Quota.Exceeded {
		state.Unavailable = false
		state.NextRetryAfter = time.Time{}
		state.Status = StatusActive
		state.UpdatedAt = now
	}
	if auth.StatusMessage == "transient upstream error" {
		auth.Unavailable = false
		auth.NextRetryAfter = time.Time{}
		auth.Status = StatusActive
		auth.StatusMessage = ""
	}
	auth.Generation++
	auth.UpdatedAt = now
	snapshot := auth.Clone()
	m.mu.Unlock()
	if m.scheduler != nil {
		m.scheduler.upsertAuth(snapshot)
	}
}

func pinProviderRetryAuth(opts cliproxyexecutor.Options, authID string) cliproxyexecutor.Options {
	if authID == "" {
		return opts
	}
	opts.Metadata = cloneRequestMetadata(opts.Metadata)
	opts.Metadata[cliproxyexecutor.PinnedAuthMetadataKey] = authID
	return opts
}
