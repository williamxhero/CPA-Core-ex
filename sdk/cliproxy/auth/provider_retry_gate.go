package auth

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// providerRetryGate is one sweep's same-credential transient retry budget.
// A sweep is one executeMixedOnce, executeCountMixedOnce, or
// executeStreamMixedOnce round. The caller freezes n at request start and
// builds a new gate for every sweep, so the count resets when the next sweep
// begins. Nested stream replays reuse the sweep gate already on the context
// so the replay ladder cannot multiply the same budget.
//
// The gate only counts, locks, and decides the wait. It does not know whether
// the call was streaming, scheduled, or a token count.
//
// Budgets are per credential (auth ID / API key). A transient failure keeps
// the next pick on that credential until 1+n attempts are used; only then may
// selection move to another credential that shares the same provider name.
// Same-credential wait is the positive Retry-After alone. Without one, it is
// min-retry-interval when cooling is enabled for that auth, and zero when
// cooling is disabled. A missing or invalid Retry-After counts as absent.
// A non-positive minimum adds no local wait. Selecting a different
// credential or provider does not wait. A sole remaining provider still
// uses this wait; it is not a switch.
type providerRetryGate struct {
	n                int
	minRetryInterval time.Duration
	// calls counts transient failures per credential in this sweep.
	calls map[string]int
	// traceCalls counts every upstream call by scheduling provider. It does
	// not drive the 1+n cap; calls remains the transient-only budget.
	traceCalls map[string]int
	retryAfter map[string]time.Duration
	exhausted  map[string]struct{}
	// lock is the auth ID that still owes same-credential retries.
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
	requestCtx           context.Context
	// switchThreshold is retry-after-switch-threshold frozen at request start.
	switchThreshold time.Duration
	routeProviders  []string
	routeModel      string
	routeOpts       cliproxyexecutor.Options
}

type providerRetryGateKey struct{}

type frozenProviderRetries struct {
	n                int
	minRetryInterval time.Duration
	switchThreshold  time.Duration
}

type frozenProviderRetriesKey struct{}

func newProviderRetryGate(n int, minRetryInterval time.Duration) *providerRetryGate {
	if n < 0 {
		n = 0
	}
	if minRetryInterval < 0 {
		minRetryInterval = 0
	}
	return &providerRetryGate{
		n:                n,
		minRetryInterval: minRetryInterval,
		calls:            make(map[string]int),
		traceCalls:       make(map[string]int),
		retryAfter:       make(map[string]time.Duration),
		exhausted:        make(map[string]struct{}),
	}
}

// withFrozenProviderRetries captures n and the same-credential cooldown once.
// Later config reloads do not change an in-flight request.
func (m *Manager) withFrozenProviderRetries(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Value(frozenProviderRetriesKey{}).(frozenProviderRetries); ok {
		return ctx
	}
	n := 0
	var minWait, switchThreshold time.Duration
	if m != nil {
		n = m.ProviderTransientRetries()
		minWait = m.minRetryIntervalSetting()
		switchThreshold = m.RetryAfterSwitchThreshold()
	}
	return context.WithValue(ctx, frozenProviderRetriesKey{}, frozenProviderRetries{n: n, minRetryInterval: minWait, switchThreshold: switchThreshold})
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
// its credential. Requests that cannot be replayed keep the immediate switch.
func streamSameProviderRetryAllowed(req cliproxyexecutor.Request, opts cliproxyexecutor.Options) bool {
	return !replayUnsafeRequest(req, opts)
}

// suppressStay disables same-credential locking for this sweep. Counts already
// recorded stay recorded; later failures no longer lock or consume the budget.
func (g *providerRetryGate) suppressStay() {
	if g == nil {
		return
	}
	g.suppressed = true
	g.releaseStay()
}

// providerSwitchRetriesExhausted means this sweep already used 1+n transient
// calls on the credential. It is not retry_limit, which stops further sweeps.
const providerSwitchRetriesExhausted = "provider_retries_exhausted"

// providerSwitchRetryAfterOverThreshold means a Retry-After above
// retry-after-switch-threshold moved the sweep to another credential.
const providerSwitchRetryAfterOverThreshold = "retry_after_over_threshold"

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
	gate := newProviderRetryGate(frozen.n, frozen.minRetryInterval)
	gate.requestCtx = ctx
	gate.switchThreshold = frozen.switchThreshold
	return gate
}

// bindRoute records what this sweep may select so a long Retry-After can be
// checked against the remaining eligible credentials.
func (g *providerRetryGate) bindRoute(providers []string, model string, opts cliproxyexecutor.Options) {
	if g == nil {
		return
	}
	g.routeProviders = providers
	g.routeModel = model
	g.routeOpts = opts
}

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

// Observe records one real upstream failure. Transient failures consume the
// per-credential budget and may lock the next pick to that credential. Every
// other failure clears the lock so selection keeps today's immediate behavior.
// stopModels is set only after this credential has used 1+n transient calls and
// n is positive, so n == 0 does not interrupt model-alias fallback.
func (g *providerRetryGate) Observe(provider, authID string, err error) (stopModels bool) {
	if g == nil || err == nil {
		return false
	}
	// Every failed upstream call is visible on the trace, including a
	// non-transient failure and a sweep that must not stay on the credential.
	// The transient cap below is unchanged.
	g.noteTraceCall(provider)
	if !isConfiguredTLSHandshakeTimeoutError(err) && clienterror.IsTerminalFailure(statusCodeFromError(err), err) {
		noteRequestTerminalAuth(g.requestCtx, authID)
	}
	if g.suppressed {
		return false
	}
	if !providerTransientConsumesRetry(err) {
		g.releaseStay()
		return false
	}
	g.noteTransient(authID, retryAfterFromError(err))
	return g.n > 0 && g.exhaustedCredential(authID)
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

func (g *providerRetryGate) noteTransient(authID string, retryAfter *time.Duration) {
	if g == nil || g.suppressed || g.n <= 0 {
		return
	}
	key := strings.TrimSpace(authID)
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

func (g *providerRetryGate) exhaustedCredential(authID string) bool {
	if g == nil {
		return false
	}
	_, ok := g.exhausted[strings.TrimSpace(authID)]
	return ok
}

// canRetryAfterTransient predicts whether this failure leaves a same-credential retry.
func (g *providerRetryGate) canRetryAfterTransient(authID string) bool {
	return g != nil && !g.suppressed && g.n > 0 && !g.exhaustedCredential(authID) && g.calls[authID] < g.n
}

// Narrow keeps the provider list intact. Same-credential sticking is enforced
// by pinning the failed auth ID after rearm, not by dropping sibling API keys
// that share a provider name.
func (g *providerRetryGate) Narrow(providers []string) []string {
	return providers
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
	return g.lock
}

// SameCredentialWait is the delay before calling the credential that just
// failed. Retry-After is a remaining duration: delay-seconds, or a future
// HTTP-date already converted to remaining seconds. A positive hint is the
// whole wait. Absent or invalid hints leave the configured cooldown, unless
// coolingDisabled, which zeros that local wait. The result is never turned
// into credential exhaustion.
func (g *providerRetryGate) SameCredentialWait(coolingDisabled bool) time.Duration {
	if g == nil || !g.staying() {
		return 0
	}
	return sameCredentialRetryWait(g.retryAfter[g.lock], g.minRetryInterval, coolingDisabled)
}

func sameCredentialRetryWait(hint, configured time.Duration, coolingDisabled bool) time.Duration {
	if hint > 0 {
		return hint
	}
	if coolingDisabled {
		return 0
	}
	return max(0, configured)
}

func (m *Manager) sameCredentialWaitForError(ctx context.Context, auth *Auth, cause error) time.Duration {
	frozen, _ := ctx.Value(frozenProviderRetriesKey{}).(frozenProviderRetries)
	var hint time.Duration
	if retryAfter := retryAfterFromError(cause); retryAfter != nil {
		hint = *retryAfter
	}
	return sameCredentialRetryWait(hint, frozen.minRetryInterval, m.cooldownDisabledForAuth(auth))
}

func (m *Manager) waitForAliasRetry(ctx context.Context, gate *providerRetryGate, auth *Auth, provider string, cause error) error {
	if gate == nil || !gate.wantsRearm() || isAntigravityProvider(provider) || !providerTransientConsumesRetry(cause) {
		return nil
	}
	return m.waitForSameCredentialRetry(ctx, m.sameCredentialWaitForError(ctx, auth, cause))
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

// skipUnavailablePin lets the same round try an untried credential if the
// route lost eligibility while the just-failed credential was cooling down.
func (g *providerRetryGate) skipUnavailablePin(err error, tried map[string]struct{}) bool {
	id := g.pinnedAuth()
	if id == "" {
		return false
	}
	if _, unavailable := errors.AsType[scheduledUnavailablePick](err); !unavailable && !isCredentialSelectionFailure(err) {
		return false
	}
	tried[id] = struct{}{}
	g.exhaust(id)
	return true
}

func providerTransientConsumesRetry(err error) bool {
	if err == nil || isRequestInvalidError(err) {
		return false
	}
	return clienterror.IsTransientFailure(statusCodeFromError(err), err)
}

// rearmSameProviderCredential waits out a same-credential retry and makes that
// credential selectable again. again reports that the sweep loop should pick
// once more.
func (m *Manager) rearmSameProviderCredential(ctx context.Context, gate *providerRetryGate, tried map[string]struct{}, model string) (bool, error) {
	if m == nil || !gate.wantsRearm() {
		return false, nil
	}
	authID := gate.lastFailedAuth()
	auth, _ := m.GetByID(authID)
	if model == "" {
		model = gate.routeModel
	}
	if m.retryAfterSwitchesCredential(ctx, gate, authID, tried, model) {
		gate.switchReason = providerSwitchRetryAfterOverThreshold
		gate.exhaust(authID)
		return false, nil
	}
	wait := gate.SameCredentialWait(m.cooldownDisabledForAuth(auth))
	if auth != nil && gate.retryAfter[authID] > 0 && pilotCodex(ctx, auth.Provider) {
		// The adapter returns a remaining duration. The route also enforces
		// the wire hint from producer exit, which can be slightly later.
		// Align this single wait with the actual deadline before re-picking.
		route := m.scheduledRouteIdentity(auth, gate.routeModel)
		u := &m.providerSchedulingUse
		u.mu.Lock()
		state := u.backoff[route]
		u.mu.Unlock()
		if state.source == "retry_after" {
			wait = max(wait, state.at.Sub(m.getContinuityClock().Now()))
		}
	}
	if err := m.waitForSameCredentialRetry(ctx, wait); err != nil {
		return false, err
	}
	if auth != nil {
		if !m.reopenTransientRetryCredential(authID, auth.RegistrationEpoch, auth.Generation, model) {
			gate.releaseStay()
			return false, nil
		}
		delete(tried, authID)
		// Enforced rounds remember both the credential and its logical route.
		// A same-credential retry must release both exclusions for this pick.
		delete(tried, m.scheduledRouteIdentity(auth, gate.routeModel))
	}
	gate.markRearmed(authID)
	return true, nil
}

// retryAfterSwitchesCredential reports whether a positive Retry-After above
// retry-after-switch-threshold should end the same-credential stay because
// another eligible credential that this sweep has not tried can be sent now.
// A sole remaining credential keeps waiting the Retry-After.
func (m *Manager) retryAfterSwitchesCredential(ctx context.Context, gate *providerRetryGate, authID string, tried map[string]struct{}, model string) bool {
	if gate == nil || gate.switchThreshold <= 0 || authID == "" {
		return false
	}
	if hint := gate.retryAfter[authID]; hint <= gate.switchThreshold {
		return false
	}
	if model == "" {
		model = gate.routeModel
	}
	excluded := make(map[string]struct{}, len(tried)+len(gate.exhausted)+1)
	for id := range tried {
		excluded[id] = struct{}{}
	}
	for id := range gate.exhausted {
		excluded[id] = struct{}{}
	}
	excluded[authID] = struct{}{}
	return m.hasAlternativeTargetExcluding(ctx, gate.routeProviders, model, gate.routeOpts, excluded)
}

func (m *Manager) waitForSameCredentialRetry(ctx context.Context, wait time.Duration) error {
	if wait > 0 {
		// The same signal the scheduler uses, so a long cooldown still emits
		// downstream keep-alives for every provider.
		cliproxyexecutor.NotifyContinuityWaitStart(ctx)
		defer cliproxyexecutor.NotifyContinuityWaitEnd(ctx)
		clock := m.getContinuityClock()
		start := clock.Now()
		err := clock.Wait(ctx, wait)
		if b := requestBudgetFromContext(ctx); b != nil {
			elapsed := clock.Now().Sub(start)
			b.mu.Lock()
			// The retry delay is observable, but never consumes or refills
			// the distinct scheduler availability wait budget.
			b.SameCredentialWait += max(0, elapsed)
			updateRoutingAccounting(b.trace.Load(), b.RequestBudgetSnapshot)
			b.mu.Unlock()
		}
		return err
	}
	return ctx.Err()
}

// reopenTransientRetryCredential drops the transient deadline this request
// already waited out, so the selector can return the same credential. Quota,
// disablement, and credential-scoped blocks are left in place. The wall clock
// and an injected request clock can disagree; the wait above is the policy.
func (m *Manager) reopenTransientRetryCredential(authID string, registrationEpoch, generation uint64, model string) bool {
	if m == nil || authID == "" {
		return false
	}
	release := m.lockAuthMutation(authID)
	defer release()
	m.mu.Lock()
	auth := m.auths[authID]
	if isAuthDisabled(auth) || auth.RegistrationEpoch != registrationEpoch || auth.Generation != generation || hasUnauthorizedAuthFailure(auth) {
		m.mu.Unlock()
		return false
	}
	if auth.Quota.Exceeded && auth.Quota.Reason == "credential_quota" {
		m.mu.Unlock()
		return false
	}
	now := time.Now()
	if state := existingModelState(auth, model); state != nil && !state.Quota.Exceeded &&
		state.Status != StatusDisabled && !effectiveModelForceUntil(state).After(now) {
		state.Unavailable = false
		state.NextRetryAfter = time.Time{}
		state.Status = StatusActive
		state.UpdatedAt = now
	}
	if auth.StatusMessage == "transient upstream error" && !effectiveAuthForceUntil(auth).After(now) {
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
	return true
}

func pinProviderRetryAuth(opts cliproxyexecutor.Options, authID string) cliproxyexecutor.Options {
	if authID == "" {
		return opts
	}
	opts.Metadata = cloneRequestMetadata(opts.Metadata)
	opts.Metadata[cliproxyexecutor.PinnedAuthMetadataKey] = authID
	return opts
}
