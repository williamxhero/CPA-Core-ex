package auth

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	executor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

type requestBudgetKey struct{}

// scheduledAlternateRound lets selection explore the next round without
// spending it until a new credential starts a business attempt.
type scheduledAlternateRound struct {
	from     int
	excluded map[string]struct{}
}

type scheduledAlternateRoundKey struct{}

func scheduledAlternateRoundFromContext(ctx context.Context) *scheduledAlternateRound {
	round, _ := ctx.Value(scheduledAlternateRoundKey{}).(*scheduledAlternateRound)
	return round
}

// RequestBudgetSnapshot contains request accounting, never route identities or payloads.
// Round is zero-based. RoundAttempts counts business sends, not selected credentials.
type RequestBudgetSnapshot struct {
	Attempts              int
	Round                 int
	RoundAttempts         int
	ActiveWait            time.Duration
	SameCredentialWait    time.Duration
	OutputCommitted       bool
	ReplayUnsafe          bool
	UpstreamCode          string
	UpstreamCategory      string
	pacedStatus           int
	UpstreamRetryAt       time.Time
	UpstreamRetrySource   string
	ServedModel           string
	UpstreamDecision      string
	RetryStopReason       string
	MidstreamRecoveryMode string
}

type requestBudget struct {
	streamFallbackUsed atomic.Bool
	trace              atomic.Pointer[routingTrace]
	mu                 sync.Mutex
	RequestBudgetSnapshot
	enforced                       bool
	protectChatReplay              bool
	hostedToolRiskOnly             bool
	retryLimitReached              bool
	persistentRetry                bool
	persistentLimit                int
	pilotTransientSweep            int
	waiting                        bool
	deadline                       time.Time
	configuredWait                 time.Duration
	credentials                    map[string]struct{}
	routes                         map[string]struct{}
	pilotRejected                  map[string]struct{}
	maxCredentials                 int
	antigravityFailure             scheduledAntigravityFailure
	antigravityWaitUsed            bool
	midstreamOriginalResendPending bool
	now                            func() time.Time
}

func requestBudgetFromContext(ctx context.Context) *requestBudget {
	if ctx == nil {
		return nil
	}
	b, _ := ctx.Value(requestBudgetKey{}).(*requestBudget)
	return b
}

// WithRequestBudget shares a ledger with any retry, bridge or nested call
// derived from this context. A new downstream request normally has a new context.
func WithRequestBudget(ctx context.Context) context.Context {
	if requestBudgetFromContext(ctx) != nil {
		return ctx
	}
	return WithFreshRequestBudget(ctx)
}

// InheritRequestBudget shares host-only accounting with a derived execution
// context. The inbound deadline constrains recovery waits, not inference.
func InheritRequestBudget(ctx, requestCtx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	b := requestBudgetFromContext(ctx)
	if b == nil {
		b = requestBudgetFromContext(requestCtx)
		if b == nil {
			ctx = WithFreshRequestBudget(ctx)
			b = requestBudgetFromContext(ctx)
		} else {
			ctx = context.WithValue(ctx, requestBudgetKey{}, b)
		}
	}
	if requestCtx != nil {
		if deadline, ok := requestCtx.Deadline(); ok {
			b.mu.Lock()
			if b.deadline.IsZero() || deadline.Before(b.deadline) {
				b.deadline = deadline
			}
			b.mu.Unlock()
		}
	}
	return ctx
}

// WithFreshRequestBudget starts an independent downstream turn on a reused connection.
func WithFreshRequestBudget(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(executor.WithFreshCodexRepair(ctx), requestBudgetKey{}, &requestBudget{credentials: make(map[string]struct{}), routes: make(map[string]struct{})})
}

// RequestBudgetSnapshotFromContext exposes the accounting to trusted host diagnostics.
func RequestBudgetSnapshotFromContext(ctx context.Context) (RequestBudgetSnapshot, bool) {
	b := requestBudgetFromContext(ctx)
	if b == nil {
		return RequestBudgetSnapshot{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.RequestBudgetSnapshot, true
}

// RequestBudgetEnforced reports whether the shared ledger owns this request's repeat decisions.
func RequestBudgetEnforced(ctx context.Context) bool {
	b := requestBudgetFromContext(ctx)
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.enforced
}

func (m *Manager) setupRequestBudget(ctx context.Context, req executor.Request, opts executor.Options) (context.Context, executor.Options) {
	ctx = executor.WithCodexRepair(WithRequestBudget(ctx))
	b := requestBudgetFromContext(ctx)
	model := authSelectionModelFromOptions(opts, req.Model)
	enforce := m.ProviderSchedulingEnforced(ctx, model)
	if enforce {
		opts = m.scheduleRequestOptions(req, opts)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !opts.Stream && opts.SourceFormat == translator.FormatOpenAI {
		b.protectChatReplay = true
	}
	if !b.enforced && enforce {
		b.enforced = true
		_, b.maxCredentials, _ = m.retrySettings()
		b.configuredWait = m.runtimeConfigSnapshot().ProviderSchedulingWait()
		b.now = m.getContinuityClock().Now
		b.persistentLimit, b.persistentRetry = m.persistentRetryLimit(ctx, req, opts)
		if b.persistentRetry {
			recordRoutingRetryPolicy(b.trace.Load(), string(opts.SourceFormat), b.persistentLimit, m.runtimeConfigSnapshot())
		}
	}
	return ctx, opts
}

func (b *requestBudget) nextRound(from int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.Round != from || b.ReplayUnsafe {
		return false
	}
	if b.OutputCommitted && !b.midstreamOriginalResendPending {
		return false
	}
	b.advanceRoundLocked()
	return true
}

func (b *requestBudget) advanceRoundLocked() {
	b.Round++
	b.RoundAttempts = 0
	clear(b.credentials)
	clear(b.routes)
}

func (b *requestBudget) credentialSnapshot() map[string]struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make(map[string]struct{}, len(b.credentials)+len(b.routes))
	maps.Copy(out, b.credentials)
	maps.Copy(out, b.routes)
	maps.Copy(out, b.pilotRejected)
	return out
}

func (b *requestBudget) routeCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.routes)
}

// The legacy loops counted credentials as soon as they selected one. An
// enforced round only spends a credential slot when business dispatch starts.
func roundCredentialLimitReached(ctx context.Context, attempted map[string]struct{}, limit int) bool {
	if limit == 0 {
		return false
	}
	if RequestBudgetEnforced(ctx) {
		b := requestBudgetFromContext(ctx)
		b.mu.Lock()
		defer b.mu.Unlock()
		if pending := scheduledAlternateRoundFromContext(ctx); pending != nil && b.Round == pending.from {
			return false
		}
		return len(b.routes) >= limit
	}
	return len(attempted) >= limit
}

func requestSentToCredential(ctx context.Context, id string) bool {
	b := requestBudgetFromContext(ctx)
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.credentials[id]
	return ok
}

// RecordRequestStreamOutput marks a payload offered for downstream delivery.
// Marking just before handoff also closes the window between the reader
// receiving output and the scheduler receiving the next failure.
func RecordRequestStreamOutput(ctx context.Context, payload []byte) {
	b := requestBudgetFromContext(ctx)
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.OutputCommitted || !streamPayloadCommitsOutput(payload) {
		return
	}
	b.OutputCommitted = true
	updateRoutingAccounting(b.trace.Load(), b.RequestBudgetSnapshot)
}

var errBudgetReplayUnsafe = &Error{Code: "replay_unsafe", Message: "request cannot be safely repeated", HTTPStatus: http.StatusBadGateway}
var errBudgetCredentialLimit = &Error{Code: "request_retry_limit", Message: "request execution budget exhausted", HTTPStatus: http.StatusServiceUnavailable}

func (m *Manager) withBusinessInferenceBudget(ctx context.Context, auth *Auth, req executor.Request, opts executor.Options, routeModel string) context.Context {
	if requestBudgetFromContext(ctx) == nil || auth == nil {
		return ctx
	}
	routeIdentity := auth.ID
	if RequestBudgetEnforced(ctx) && !m.HomeEnabled() {
		routeIdentity = m.scheduledRouteIdentity(auth, routeModel)
	}
	if routeIdentity == "" {
		routeIdentity = auth.ID
	}
	return bindBusinessInferenceBudget(ctx, auth, routeIdentity, req, opts)
}

// BindPluginInferenceBudget accounts for observable sends by a direct plugin
// route. Selecting or invoking the plugin does not itself spend an attempt.
func (m *Manager) BindPluginInferenceBudget(ctx context.Context, pluginID string, req executor.Request, opts executor.Options) context.Context {
	if m == nil {
		return ctx
	}
	ctx, _ = m.setupRequestBudget(ctx, req, opts)
	return bindBusinessInferenceBudget(ctx, nil, "plugin:"+pluginID, req, opts)
}

func bindBusinessInferenceBudget(ctx context.Context, auth *Auth, routeIdentity string, req executor.Request, opts executor.Options) context.Context {
	b := requestBudgetFromContext(ctx)
	forbidden := streamReplayForbidden(opts)
	unsafe := forbidden || requestMayRunHostedTools(req.Payload) || requestMayRunHostedTools(opts.OriginalRequest)
	return executor.WithBusinessAttemptRecorder(ctx, func(sendCtx context.Context) error {
		b.mu.Lock()
		defer b.mu.Unlock()
		if err := sendCtx.Err(); err != nil {
			return err
		}
		if b.persistentRetry && !b.deadline.IsZero() && !b.now().Before(b.deadline) {
			return context.DeadlineExceeded
		}
		if (b.enforced || b.protectChatReplay) && b.ReplayUnsafe && b.Attempts > 0 {
			return errBudgetReplayUnsafe
		}
		if b.enforced {
			if auth == nil {
				// An unbound plugin cannot prove it is a different upstream
				// platform after the protected Antigravity rejection.
				if b.antigravityFailure.authID != "" {
					return errBudgetCredentialLimit
				}
			} else if !b.antigravityAdmit(sendCtx, auth, req.Model) {
				return errBudgetCredentialLimit
			}
			// b.mu is already held. Reading a budget snapshot here would re-lock it.
			state := streamReplayStateFromContext(sendCtx)
			if b.OutputCommitted && !b.midstreamOriginalResendPending && !state.midstreamOriginalResendRepeatAllowed() {
				return errBudgetReplayUnsafe
			}
			if pending := scheduledAlternateRoundFromContext(sendCtx); pending != nil {
				triedID := false
				if auth != nil {
					_, triedID = pending.excluded[auth.ID]
				}
				_, triedRoute := pending.excluded[routeIdentity]
				if triedID || triedRoute || (b.Round != pending.from && b.Round != pending.from+1) {
					return errBudgetCredentialLimit
				}
				if b.Round == pending.from {
					b.advanceRoundLocked()
				}
			}
			if _, same := b.routes[routeIdentity]; !same && b.maxCredentials > 0 && len(b.routes) >= b.maxCredentials {
				return errBudgetCredentialLimit
			}
		}
		if auth != nil && b.enforced && b.antigravityFailure.authID != "" && canonicalSchedulingProvider(auth.Provider) != "antigravity" {
			b.UpstreamDecision = "alternate"
		}
		b.ServedModel = ""
		b.Attempts++
		b.RoundAttempts++
		if auth != nil {
			b.credentials[auth.ID] = struct{}{}
		}
		b.routes[routeIdentity] = struct{}{}
		unsafeDispatch, _ := sendCtx.Value(unsafePilotDispatchKey{}).(bool)
		// Only an explicit pre-execution rejection can discharge a risk
		// inferred solely from the presence of hosted tools on this send.
		b.hostedToolRiskOnly = !b.ReplayUnsafe && !forbidden && (unsafe || unsafeDispatch)
		b.ReplayUnsafe = b.ReplayUnsafe || unsafe || unsafeDispatch
		updateRoutingAccounting(b.trace.Load(), b.RequestBudgetSnapshot)
		return nil
	})
}

func requestMayRunHostedTools(payload []byte) bool {
	root := ojson.ParseBytes(payload)
	if root.Get("previous_response_id").Exists() || root.Get("web_search_options").IsObject() {
		return true
	}
	inspectTools := func(tools ojson.Result) bool {
		if !tools.IsArray() {
			return false
		}
		for _, tool := range tools.Array() {
			switch tool.Get("type").String() {
			case "function":
			case "image_generation":
			default:
				if tool.Get("type").String() != "" || (!tool.Get("name").Exists() && !tool.Get("functionDeclarations").Exists() && !tool.Get("function_declarations").Exists()) {
					return true
				}
			}
		}
		return false
	}
	if inspectTools(root.Get("tools")) {
		return true
	}
	if input := root.Get("input"); input.IsArray() {
		for _, item := range input.Array() {
			if item.Get("type").String() == "additional_tools" && inspectTools(item.Get("tools")) {
				return true
			}
		}
	}
	return false
}

func budgetCanRepeat(ctx context.Context) bool {
	if !RequestBudgetEnforced(ctx) {
		if b := requestBudgetFromContext(ctx); b != nil {
			b.mu.Lock()
			defer b.mu.Unlock()
			return !b.protectChatReplay || !b.ReplayUnsafe
		}
		return true
	}
	if budgetAllowsMidstreamOriginalResend(ctx) {
		return true
	}
	s, _ := RequestBudgetSnapshotFromContext(ctx)
	if s.ReplayUnsafe || (ctx != nil && ctx.Err() != nil) {
		return false
	}
	// SPEC #192: OutputCommitted alone must not block armed stream recovery.
	// Without a midstream arm, committed output still stops further rounds.
	return !s.OutputCommitted
}

// IsPilotBusinessSendDenied distinguishes the local ledger's denial of a
// nested send from the previous send's transport failure.
func IsPilotBusinessSendDenied(err error) bool {
	return isBudgetReplayStop(err) || errors.Is(err, context.DeadlineExceeded)
}

func isBudgetReplayStop(err error) bool {
	return errors.Is(err, errBudgetReplayUnsafe) || errors.Is(err, errBudgetCredentialLimit)
}

func scheduledUpstreamTransient(err error) bool {
	if err == nil {
		return false
	}
	var streamErr *Error
	if errors.As(err, &streamErr) && streamErr != nil {
		switch streamErr.Code {
		case "empty_stream", "incomplete_stream", "stream_bootstrap_timeout":
			// First-payload stall and incomplete/empty closes are recoverable
			// even when the attempt marker was not re-wrapped on the synthetic err.
			return true
		}
	}
	if !hasUpstreamExecutionAttempt(err) {
		return false
	}
	if isRequestInvalidError(err) {
		return false
	}
	return clienterror.IsTransientFailure(statusCodeFromError(err), err)
}

func (m *Manager) canOpenScheduledRound(ctx context.Context, opts executor.Options, err error, round, defaultRetry, homeLimit int, providers []string, model string) bool {
	if !budgetCanRepeat(ctx) || !scheduledRecoveryTransient(ctx, err) {
		return false
	}
	if defaultRetry < 0 {
		return true
	}
	return round < defaultRetry
}

// scheduledTrustedRecovery matches the governing deadline against explicit,
// current provenance on the exact blocked model or credential. Default
// backoff, sibling-model hints and older observations cannot open a wait.
func scheduledTrustedRecovery(a *Auth, model string, deadline, now time.Time) bool {
	if a == nil || !deadline.After(now) {
		return false
	}
	if a.Quota.Exceeded && a.Quota.Reason == "credential_quota" && a.Quota.NextRecoverAt.After(now) {
		return a.Quota.NextRecoverAt.Equal(deadline) && a.providerRetryAt.Equal(deadline)
	}
	modelKey := canonicalModelLookupKey(model)
	for key, state := range a.ModelStates {
		if canonicalModelLookupKey(key) != modelKey || state == nil {
			continue
		}
		blocked, _, next := availabilityBlock(state.Unavailable, state.Quota.Exceeded, state.NextRetryAfter, state.Quota.NextRecoverAt, now)
		if blocked && next.Equal(deadline) && state.providerRetryAt.Equal(deadline) {
			return true
		}
	}
	return a.providerRetryAt.Equal(deadline) && (a.credentialRetryAfter.Equal(deadline) || (modelKey == "" && a.NextRetryAfter.Equal(deadline)))
}

type scheduledRetryOpportunity struct {
	ready                bool
	at                   time.Time
	changed              <-chan struct{}
	antigravityShortWait bool
	sameCredentialWait   bool
	persistentWait       bool
	probePending         bool
	capacityPending      bool
	refreshPending       bool
	queuePending         bool
	routes               map[string]struct{}
	route, timingSource  string
	cadenceTier          string
	alarmAt              time.Time
	waiters              int
	bufferBytes          int
	stop                 retryStopReason
}

func (o scheduledRetryOpportunity) eventPending() bool {
	return o.probePending || o.capacityPending || o.refreshPending || o.queuePending
}

func (o *scheduledRetryOpportunity) noteRoute(route string, at time.Time, source string) {
	if o.routes != nil {
		o.routes[route] = struct{}{}
	}
	if o.route == "" || (!at.IsZero() && (o.at.IsZero() || at.Before(o.at))) {
		o.route, o.at, o.timingSource = route, at, source
	}
}

func (m *Manager) awaitScheduledRecovery(ctx context.Context, opportunity scheduledRetryOpportunity, singleLimit time.Duration) (bool, error) {
	b := requestBudgetFromContext(ctx)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if opportunity.ready {
		return true, nil
	}
	if (opportunity.at.IsZero() && !(opportunity.persistentWait && opportunity.eventPending())) || !budgetCanRepeat(ctx) {
		return false, nil
	}
	clock := m.getContinuityClock()
	start := clock.Now()
	wait := opportunity.at.Sub(start)
	if !opportunity.at.IsZero() && wait <= 0 && !opportunity.persistentWait {
		return !opportunity.antigravityShortWait, nil
	}
	b.mu.Lock()
	if b.waiting || (opportunity.antigravityShortWait && b.antigravityWaitUsed) ||
		(!opportunity.persistentWait && !opportunity.sameCredentialWait && (wait > singleLimit || wait > b.configuredWait-b.ActiveWait)) {
		b.mu.Unlock()
		return false, nil
	}
	if deadline, ok := ctx.Deadline(); (ok && !opportunity.at.Before(deadline)) || (!b.deadline.IsZero() && !opportunity.at.Before(b.deadline)) {
		if !(opportunity.persistentWait && opportunity.eventPending()) {
			b.mu.Unlock()
			return false, nil
		}
		// Another candidate can still recover by event before this timer.
		opportunity.at = time.Time{}
	}
	// Join outside the budget lock; route selection uses the inverse order.
	b.mu.Unlock()
	if opportunity.persistentWait {
		if err := m.joinPilotWait(ctx, &opportunity, start); err != nil {
			var full pilotBackpressure
			if errors.As(err, &full) {
				b.setRetryStop(full.limit)
			}
			return false, err
		}
	}
	b.mu.Lock()
	b.waiting = true
	if opportunity.antigravityShortWait {
		b.antigravityWaitUsed = true
		b.UpstreamDecision = "short_wait"
	}
	recordRoutingRecoveryWait(b.trace.Load(), opportunity)
	b.mu.Unlock()
	executor.NotifyContinuityWaitStart(ctx)
	defer executor.NotifyContinuityWaitEnd(ctx)
	var err error
	wakeAt := opportunity.at
	// A dwell alarm is only an observation while a real waiter is alive.
	// It neither advances the route timer nor authorizes a send.
	if !opportunity.alarmAt.IsZero() && (wakeAt.IsZero() || opportunity.alarmAt.Before(wakeAt)) {
		wakeAt = opportunity.alarmAt
	}
	if wakeAt.IsZero() {
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-opportunity.changed:
			err = ctx.Err()
		}
	} else if delay := wakeAt.Sub(clock.Now()); delay > 0 {
		err = waitForRecoverySignal(ctx, clock, delay, opportunity.changed)
	} else {
		err = ctx.Err()
	}
	elapsed := clock.Now().Sub(start)
	b.mu.Lock()
	b.ActiveWait += max(0, elapsed)
	b.waiting = false
	updateRoutingAccounting(b.trace.Load(), b.RequestBudgetSnapshot)
	b.mu.Unlock()
	return err == nil, err
}

// The real clock selects directly on the update signal; the existing clock
// seam accepts cancellation, including a cancellation used only to wake a
// controlled wait on a state update.
func waitForRecoverySignal(ctx context.Context, clock continuityClock, wait time.Duration, changed <-chan struct{}) error {
	if _, real := clock.(realContinuityClock); real {
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
			return ctx.Err()
		case <-t.C:
			return ctx.Err()
		}
	}
	if changed == nil {
		return clock.Wait(ctx, wait)
	}
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-changed:
			cancel()
		case <-waitCtx.Done():
		}
	}()
	err := clock.Wait(waitCtx, wait)
	if errors.Is(err, context.Canceled) && ctx.Err() == nil {
		return nil
	}
	return err
}

func (m *Manager) scheduledOpportunity(ctx context.Context, providers []string, model string, opts executor.Options, excluded map[string]struct{}, err error) scheduledRetryOpportunity {
	now := m.getContinuityClock().Now()
	if m.HomeEnabled() {
		var cooldown *homeDispatchRetryAfterError
		if errors.As(err, &cooldown) {
			if wait := cooldown.RetryAfter(); wait != nil && *wait > 0 {
				return scheduledRetryOpportunity{at: now.Add(*wait)}
			}
		}
		var exhausted *homeRetryRoundExhaustedError
		if errors.As(err, &exhausted) {
			if exhausted.retryNow {
				return scheduledRetryOpportunity{ready: true}
			}
			if wait := exhausted.RetryAfter(); hasUpstreamExecutionAttempt(err) && wait != nil && *wait > 0 {
				return scheduledRetryOpportunity{at: now.Add(*wait)}
			}
		}
		return scheduledRetryOpportunity{}
	}
	return m.scheduledNextAvailability(ctx, providers, model, opts, excluded, now, false)
}

type scheduledExecution[T any] func(context.Context, executor.Options, int, int, *int) (T, error)

func runScheduledExecution[T any](m *Manager, ctx context.Context, providers []string, req executor.Request, opts executor.Options, prior error, execute scheduledExecution[T]) (_ T, finalErr error) {
	var zero T
	b := requestBudgetFromContext(ctx)
	if b.persistentRetry {
		if !m.retainPilotTrace(b.trace.Load()) {
			b.setRetryStop(pilotTraceCapacity)
			return zero, pilotBackpressure{pilotTraceCapacity}
		}
		defer func() {
			finalErr = pilotLifecycleError(ctx, finalErr)
			switch {
			case errors.Is(finalErr, context.Canceled):
				b.setRetryStop(retryStopCanceled)
			case errors.Is(finalErr, context.DeadlineExceeded):
				b.setRetryStop(retryStopDeadlineExceeded)
			}
		}()
	}
	defaultRetry, maxCredentials, maxWait := m.retrySettings()
	roundLimit := defaultRetry
	if defaultRetry < 0 {
		roundLimit = int(^uint(0) >> 1)
	}
	model := authSelectionModelFromOptions(opts, req.Model)
	homeLimit := -1
	var previous error
	// A failed stream that never reached an outer caller still carries the
	// transport evidence from the live attempt.
	if prior != nil {
		previous = prior
		if !budgetCanRepeat(ctx) || !scheduledRecoveryTransient(ctx, prior) {
			return zero, prior
		}
	}
	first := true
	persistentRoundPending := false
	homeWaitedAfter := -1
	roundCause := prior
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		s, _ := RequestBudgetSnapshotFromContext(ctx)
		if !budgetCanRepeat(ctx) {
			b.setRetryStop(retryStopReplayUnsafe)
			if previous != nil {
				return zero, previous
			}
			return zero, errBudgetReplayUnsafe
		}
		attempted := b.credentialSnapshot()
		ctxRound := seedScheduledRoundExclusions(ctx, attempted)
		room := maxCredentials == 0 || b.routeCount() < maxCredentials
		var pickWake <-chan struct{}
		var pickErr error
		// A stream can hand back a failed send after its credential filled the
		// round. The same-credential gate still owns that retry and its delay.
		sameCredentialRetry := first && prior != nil && providerRetryGateFromContext(ctx).wantsRearm()
		if sameCredentialRetry || (room && (first || m.scheduledOpportunity(ctx, providers, model, opts, attempted, nil).ready)) {
			if b.persistentRetry {
				pickWake = m.providerSchedulingWake.watch()
			}
			result, err := execute(ctxRound, withAttemptedAuthTracker(opts, make(map[string]struct{})), s.Round, roundLimit, &homeLimit)
			if err == nil {
				return result, nil
			}
			if ctx.Err() != nil {
				return zero, ctx.Err()
			}
			if b.persistentRetry && errors.Is(err, context.DeadlineExceeded) {
				return zero, err
			}
			if isRequestInvalidError(err) || isRequestTerminatedError(err) || isRequestStopError(err) || isSchedulerRejectError(err) {
				b.setRetryStop(pilotRequestStop(err))
				return zero, err
			}
			// Keep the best actual upstream result for the public
			// response, but never authorize a new round using evidence
			// from an earlier round that exhausted its opportunity.
			if previous == nil || hasUpstreamExecutionAttempt(err) {
				previous = err
			}
			if hasUpstreamExecutionAttempt(err) || roundCause == nil {
				roundCause = err
			}
			pickErr = err
			if persistentRoundPending {
				after, _ := RequestBudgetSnapshotFromContext(ctx)
				persistentRoundPending = after.Attempts == s.Attempts
			}
			if !budgetCanRepeat(ctx) {
				b.setRetryStop(retryStopReplayUnsafe)
				return zero, previous
			}
			attempted = b.credentialSnapshot()
			room = maxCredentials == 0 || b.routeCount() < maxCredentials
		}
		first = false
		if facts := scheduledAntigravity429(previous); facts != nil {
			if !m.canOpenScheduledRound(ctx, opts, previous, s.Round, defaultRetry, homeLimit, providers, model) {
				return zero, scheduledAntigravityTerminal(ctx, facts)
			}
			// A full credential round may have stopped before an eligible
			// provider was reached. Try that provider without waiting. Home
			// owns its selection, so only a real send opens the next round.
			if !room && (m.HomeEnabled() || m.scheduledOpportunity(ctx, providers, model, opts, attempted, nil).ready) {
				probe := &scheduledAlternateRound{from: s.Round, excluded: attempted}
				alternateCtx := context.WithValue(seedScheduledRoundExclusions(ctx, attempted), scheduledAlternateRoundKey{}, probe)
				alternateHomeLimit := homeLimit
				result, alternateErr := execute(alternateCtx, withAttemptedAuthTracker(opts, make(map[string]struct{})), s.Round+1, roundLimit, &alternateHomeLimit)
				if ctx.Err() != nil {
					return zero, ctx.Err()
				}
				if alternateErr == nil {
					return result, nil
				}
				if current, _ := RequestBudgetSnapshotFromContext(ctx); current.Round != s.Round {
					if isRequestInvalidError(alternateErr) || isRequestTerminatedError(alternateErr) || isRequestStopError(alternateErr) || isSchedulerRejectError(alternateErr) {
						return zero, alternateErr
					}
					homeLimit = alternateHomeLimit
					previous, roundCause = alternateErr, alternateErr
					continue
				}
			}
			delay := facts.RetryAt.Sub(facts.ObservedAt)
			if delay <= 0 || delay >= 3*time.Second {
				return zero, scheduledAntigravityTerminal(ctx, facts)
			}
			// Immediately usable alternatives have already been exhausted.
			// This one recovery targets precisely the same credential and model.
			opportunity := scheduledRetryOpportunity{at: facts.RetryAt, antigravityShortWait: true}
			proceed, waitErr := m.awaitScheduledRecovery(ctx, opportunity, maxWait)
			if waitErr != nil {
				return zero, waitErr
			}
			if !proceed || !b.nextRound(s.Round) {
				return zero, scheduledAntigravityTerminal(ctx, facts)
			}
			retryCtx, retryOpts := b.scheduledAntigravityRepeat(ctx, opts)
			result, retryErr := execute(retryCtx, retryOpts, s.Round+1, roundLimit, &homeLimit)
			if ctx.Err() != nil {
				return zero, ctx.Err()
			}
			if retryErr == nil {
				return result, nil
			}
			if retryFacts := scheduledAntigravity429(retryErr); retryFacts != nil {
				return zero, scheduledAntigravityTerminal(ctx, retryFacts)
			}
			if hasUpstreamExecutionAttempt(retryErr) || isRequestTerminatedError(retryErr) {
				return zero, retryErr
			}
			return zero, scheduledAntigravityTerminal(ctx, facts)
		}
		current, _ := RequestBudgetSnapshotFromContext(ctx)
		if b.persistentRetry && current.Attempts == 0 {
			// Re-enter the same round after a timer or state change. No
			// reservation or additional send has been spent by this request.
			// Only a failed pick justifies re-evaluation here, not an
			// execution preparation failure against an unchanged route.
			var unavailable scheduledUnavailablePick
			var blockedBy retryStopReason
			if errors.As(roundCause, &unavailable) || executor.IsInferenceAdmissionError(roundCause) {
				opportunity := m.scheduledNextAvailability(ctx, providers, model, opts, attempted, m.getContinuityClock().Now(), true)
				opportunity.persistentWait = true
				opportunity.bufferBytes = len(req.Payload) + len(opts.OriginalRequest)
				blockedBy = opportunity.stop
				proceed, err := m.awaitScheduledRecovery(ctx, opportunity, maxWait)
				if err != nil {
					return zero, err
				}
				if proceed && (!opportunity.ready || m.scheduledPickChanged(roundCause, pickWake)) {
					first = true
					roundCause = nil
					continue
				}
				if opportunity.ready {
					b.setRetryStop(retryStopLocalDispatch)
					break
				}
				if !opportunity.at.IsZero() {
					b.setRetryStop(retryStopDeadlineBeforeRecovery)
					break
				}
			}
			if !errors.As(roundCause, &unavailable) && roundCause != nil && !executor.IsInferenceAdmissionError(roundCause) {
				b.setRetryStop(retryStopLocalDispatch)
				return zero, roundCause
			}
			if blockedBy == "" {
				blockedBy = retryStopNoAvailableRoute
			}
			b.setRetryStop(blockedBy)
			break
		}
		// Use the ledger's paced Codex failure as evidence even when the last
		// error is another route's rejection. Other providers' trace categories
		// do not authorize Codex recovery.
		b.mu.Lock()
		pacedPilotFailure := b.pilotTransientSweep == s.Round+1
		b.mu.Unlock()
		if b.persistentRetry && (persistentTransient(roundCause) || pilotCodexFailure(roundCause) != "" || pacedPilotFailure) {
			routeStop := retryStopReason(pilotCodexFailure(roundCause))
			if codexRepairRouteRejected(roundCause) {
				routeStop = retryStopNoRecoveryRoute
			}
			recoverable := persistentTransient(roundCause) || pacedPilotFailure
			canAdvance := persistentRoundPending || (recoverable && (defaultRetry < 0 || s.Round < defaultRetry))
			nextRound := s.Round + 1
			if persistentRoundPending {
				nextRound = s.Round
			}
			nextExcluded := m.roundExclusions(nextRound, roundLimit)
			alternateExcluded := maps.Clone(attempted)
			maps.Copy(alternateExcluded, nextExcluded)
			// A full per-round route cap must not make a previously tried
			// route beat an available untried route. Charge the new round at send.
			if !room && canAdvance && m.scheduledOpportunity(ctx, providers, model, opts, alternateExcluded, nil).ready {
				alternate := &scheduledAlternateRound{from: s.Round, excluded: attempted}
				alternateCtx := context.WithValue(ctxRound, scheduledAlternateRoundKey{}, alternate)
				alternateWake := m.providerSchedulingWake.watch()
				result, alternateErr := execute(alternateCtx, withAttemptedAuthTracker(opts, make(map[string]struct{})), s.Round+1, roundLimit, &homeLimit)
				if alternateErr == nil {
					return result, nil
				}
				if ctx.Err() != nil {
					return zero, ctx.Err()
				}
				if isRequestInvalidError(alternateErr) || isRequestTerminatedError(alternateErr) || isRequestStopError(alternateErr) || isSchedulerRejectError(alternateErr) {
					b.setRetryStop(pilotRequestStop(alternateErr))
					return zero, alternateErr
				}
				if after, _ := RequestBudgetSnapshotFromContext(ctx); after.Attempts > current.Attempts {
					previous, roundCause = alternateErr, alternateErr
					first = false
					continue
				}
				if m.scheduledOpportunity(ctx, providers, model, opts, alternateExcluded, nil).ready {
					if m.scheduledPickChanged(alternateErr, alternateWake) {
						continue
					}
					b.setRetryStop(retryStopLocalDispatch)
					break
				}
			}
			if recoverable && !canAdvance {
				b.setRetryStop(retryStopRetryLimit)
				break
			}
			if !room && !canAdvance {
				b.setRetryStop(routeStop)
				break
			}
			// A route-local rejection does not authorize reusing that route in
			// this request. An eligible untried route can still recover by event.
			excluded := attempted
			if !room {
				excluded = alternateExcluded
			}
			if recoverable {
				excluded = nextExcluded
				if excluded == nil {
					excluded = make(map[string]struct{})
				}
				b.mu.Lock()
				maps.Copy(excluded, b.pilotRejected)
				b.mu.Unlock()
			}
			opportunity := m.scheduledNextAvailability(ctx, providers, model, opts, excluded, m.getContinuityClock().Now(), true)
			opportunity.persistentWait = true
			opportunity.bufferBytes = len(req.Payload) + len(opts.OriginalRequest)
			proceed, err := m.awaitScheduledRecovery(ctx, opportunity, maxWait)
			if err != nil {
				return zero, err
			}
			if !proceed {
				if !opportunity.at.IsZero() {
					b.setRetryStop(retryStopDeadlineBeforeRecovery)
				} else {
					if opportunity.stop != "" && opportunity.stop != retryStopNoAvailableRoute {
						b.setRetryStop(opportunity.stop)
					} else if !recoverable && routeStop != "" {
						b.setRetryStop(routeStop)
					} else {
						b.setRetryStop(retryStopNoRecoveryRoute)
					}
				}
				break
			}
			if !opportunity.ready {
				continue
			}
			if !recoverable {
				// In a route-local stop, the cap-full alternate above must
				// advance the round at the next real send, not clear exclusions.
				if !room {
					b.setRetryStop(routeStop)
					break
				}
				first = true
				continue
			}
			if persistentRoundPending {
				if pickWake != nil && !m.scheduledPickChanged(pickErr, pickWake) {
					b.setRetryStop(retryStopLocalDispatch)
					break
				}
			} else if !b.nextRound(s.Round) {
				break
			}
			// Keep the real error and the same round if another request wins the reservation.
			persistentRoundPending = true
			first = true
			continue
		}
		if room {
			opportunity := m.scheduledOpportunity(ctx, providers, model, opts, attempted, roundCause)
			// Home already explored its entire round in one RPC loop. A
			// typed pre-admission cooldown is the sole same-round wait.
			if m.HomeEnabled() {
				if !isHomeDispatchCooldown(roundCause) || homeWaitedAfter == s.Attempts {
					opportunity = scheduledRetryOpportunity{}
				}
			}
			// Readiness without a concrete recovery can be a result of a
			// preparation failure (no business send), so never spin on it.
			if !opportunity.ready && !opportunity.at.IsZero() {
				if proceed, err := m.awaitScheduledRecovery(ctx, opportunity, maxWait); err != nil {
					return zero, err
				} else if proceed {
					homeWaitedAfter = s.Attempts
					roundCause = nil
					first = true
					continue
				}
			}
		}
		if !m.canOpenScheduledRound(ctx, opts, roundCause, s.Round, defaultRetry, homeLimit, providers, model) {
			if defaultRetry >= 0 && s.Round >= defaultRetry && scheduledRecoveryTransient(ctx, roundCause) {
				b.mu.Lock()
				b.retryLimitReached = true
				b.mu.Unlock()
			}
			break
		}
		opportunity := m.scheduledOpportunity(ctx, providers, model, opts, nil, roundCause)
		var sameCredential *Auth
		if providerTransientConsumesRetry(roundCause) && hasUpstreamExecutionAttempt(roundCause) {
			sameCredential = m.soleTransientRetryCandidate(ctx, opts, providers, model, s.Round, defaultRetry, attempted)
		}
		if sameCredential != nil {
			wait := m.sameCredentialWaitForError(ctx, sameCredential, roundCause)
			opportunity = scheduledRetryOpportunity{
				ready:              wait == 0,
				at:                 m.getContinuityClock().Now().Add(wait),
				sameCredentialWait: true,
			}
		} else if m.requestRetryLimit() < 0 && opportunity.ready &&
			(m.HomeEnabled() || !m.scheduledOpportunity(ctx, providers, model, opts, attempted, nil).ready) {
			// Unlimited means bounded recovery from actual transient failure.
			// Do not turn disabled cooldown/no hint into an unbounded tight loop.
			break
		}
		proceed, err := m.awaitScheduledRecovery(ctx, opportunity, maxWait)
		if err != nil {
			return zero, err
		}
		if proceed && sameCredential != nil {
			proceed = m.reopenTransientRetryCredential(sameCredential.ID, sameCredential.RegistrationEpoch, sameCredential.Generation, m.selectionModelForAuth(sameCredential, model))
			if proceed {
				proceed = m.scheduledOpportunity(ctx, providers, model, opts, nil, nil).ready
			}
		}
		if !proceed || !b.nextRound(s.Round) {
			break
		}
		roundCause = nil
		first = true
	}
	if previous != nil && (hasUpstreamExecutionAttempt(previous) || isBudgetReplayStop(previous)) {
		return zero, previous
	}
	return zero, newNoAvailableRouteError(model)
}

// Retry an apparent readiness mismatch only after a typed miss and an
// observed state change. A locally unexecutable route cannot drive a spin.
func (m *Manager) scheduledPickChanged(err error, changed <-chan struct{}) bool {
	var unavailable scheduledUnavailablePick
	if !errors.As(err, &unavailable) {
		return false
	}
	if !unavailable.recheckAt.IsZero() && !m.getContinuityClock().Now().Before(unavailable.recheckAt) {
		return true
	}
	select {
	case <-changed:
		return true
	default:
		return false
	}
}

func isHomeDispatchCooldown(err error) bool {
	var cooldown *homeDispatchRetryAfterError
	return errors.As(err, &cooldown)
}

func seedScheduledRoundExclusions(ctx context.Context, attempted map[string]struct{}) context.Context {
	ids := streamReplayExcludedAuthIDsFromContext(ctx)
	merged := append([]string(nil), ids...)
	for id := range attempted {
		if !slices.Contains(ids, id) {
			merged = append(merged, id)
		}
	}
	return withStreamReplayExcludedAuthIDs(ctx, merged)
}

func (m *Manager) executeScheduledStream(ctx context.Context, providers []string, req executor.Request, opts executor.Options, pinnedThread bool) (*executor.StreamResult, error) {
	run := func(ctx context.Context, prior error) (*executor.StreamResult, error) {
		return runScheduledExecution(m, ctx, providers, req, opts, prior, func(ctx context.Context, opts executor.Options, round, roundLimit int, homeLimit *int) (*executor.StreamResult, error) {
			_, maxCredentials, _ := m.retrySettings()
			return m.executeStreamMixedOnce(ctx, providers, req, opts, maxCredentials, homeLimit, round, roundLimit)
		})
	}
	if !m.HomeEnabled() && !streamReplayForbidden(opts) && !executor.RequiredUpstreamWebsocket(ctx) {
		ctx = withStreamReplayCoordinator(ctx, func(replayCtx context.Context, cause error) (*executor.StreamResult, error) {
			// Retain the original scheduler scope but not the transport's
			// per-attempt exclusions: the shared ledger seeds them by round.
			replayReq := req
			replayReq.Payload = append([]byte(nil), req.Payload...)
			replayOpts := opts
			replayOpts.OriginalRequest = append([]byte(nil), opts.OriginalRequest...)
			if len(replayOpts.OriginalRequest) == 0 && len(replayReq.Payload) > 0 {
				replayOpts.OriginalRequest = append([]byte(nil), replayReq.Payload...)
			}
			recordMidstreamRecoveryForReplay(replayCtx)
			applyMidstreamRecoveryToReplay(streamReplayStateFromContext(replayCtx), &replayReq, &replayOpts)
			return runScheduledExecution(m, withStreamReplayExcludedAuthIDs(replayCtx, nil), providers, replayReq, replayOpts, cause, func(ctx context.Context, opts executor.Options, round, roundLimit int, homeLimit *int) (*executor.StreamResult, error) {
				_, maxCredentials, _ := m.retrySettings()
				return m.executeStreamMixedOnce(ctx, providers, replayReq, opts, maxCredentials, homeLimit, round, roundLimit)
			})
		})
	}
	res, err := run(ctx, nil)
	err = scheduledExecutionBoundaryError(ctx, err, pinnedThread)
	var bootstrapErr *streamBootstrapError
	if errors.As(err, &bootstrapErr) {
		return streamErrorResult(bootstrapErr.Headers(), err), nil
	}
	return res, err
}
