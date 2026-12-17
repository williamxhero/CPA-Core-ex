package auth

import (
	"context"
	"maps"
	"slices"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

type InferenceAdmission func(context.Context, *Auth, string) error
type inferenceAdmissionHolder struct {
	check   InferenceAdmission
	inspect func(context.Context, *Auth, string) (*resource.QuotaGateEvidence, error)
}

// SetInferenceAdmission installs an instance-owned authority, not a result hook.
func (m *Manager) SetInferenceAdmission(check InferenceAdmission) {
	if check == nil {
		m.inferenceAdmission.Store(nil)
		return
	}
	m.inferenceAdmission.Store(&inferenceAdmissionHolder{check: check})
}

// SetInferenceAdmissionInspector attaches the read-only native gate projection
// alongside the normal authority. The inspector must make the same decision.
func (m *Manager) SetInferenceAdmissionInspector(check InferenceAdmission, inspect func(context.Context, *Auth, string) (*resource.QuotaGateEvidence, error)) {
	if check == nil {
		m.inferenceAdmission.Store(nil)
		return
	}
	m.inferenceAdmission.Store(&inferenceAdmissionHolder{check: check, inspect: inspect})
}

// NotifyInferenceAdmissionChanged wakes existing waiters after an authority
// commits a changed admission state. It does not itself open any route.
func (m *Manager) NotifyInferenceAdmissionChanged() {
	if m != nil {
		m.providerSchedulingWake.signal()
	}
}

// ErrorCodePersistentQuotaGate marks a published pause. MarkResult must not
// create a second cooldown with the same event's quota reset deadline.
const ErrorCodePersistentQuotaGate = "persistent_quota_gate"

// ErrorCodeUnconfirmedCodexQuota describes a native rejection whose pause was
// not proved or published. It excludes the credential for this request only.
const ErrorCodeUnconfirmedCodexQuota = "unconfirmed_codex_quota"

type codexQuotaFallbackKey struct{}

// StableCodexQuotaFallback returns the local stable attempt's read-only
// availability check, or nil for an attempt outside this policy. The normal
// picker and transport still authorize every fallback send.
func StableCodexQuotaFallback(ctx context.Context) func() bool {
	ready, _ := ctx.Value(codexQuotaFallbackKey{}).(func() bool)
	return ready
}

func (m *Manager) withCodexQuotaFallback(ctx context.Context, a *Auth, providers []string, model string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, tried map[string]struct{}, attemptCount, limit int) context.Context {
	observer := m.codexQuotaRejection.Load()
	if a == nil || a.Provider != "codex" || a.SourcePluginID != "" || a.ResourceIdentity == nil || a.AuthKind() != AuthKindOAuth ||
		observer == nil || !observer.confirms || m.HomeEnabled() || PersistentRetryPilot(ctx) {
		return ctx
	}
	// Stream bootstrap can time out independently of its executor. Retain
	// immutable exclusions and request inputs for the observer, not loop state.
	excluded := maps.Clone(tried)
	opts = m.scheduleRequestOptions(req, opts)
	opts.Metadata = cloneRequestMetadata(opts.Metadata)
	return context.WithValue(ctx, codexQuotaFallbackKey{}, func() bool {
		used := attemptCount
		if RequestBudgetEnforced(ctx) {
			used = requestBudgetFromContext(ctx).routeCount()
		}
		if ctx.Err() != nil || !budgetCanRepeat(ctx) || limit > 0 && used >= limit ||
			streamReplayForbidden(opts) || requestMayRunHostedTools(req.Payload) || requestMayRunHostedTools(opts.OriginalRequest) {
			return false
		}
		if m.HomeEnabled() || pinnedAuthIDFromMetadata(opts.Metadata) != "" ||
			len(extractRequestScopedErrorRules(a, m.requestScopedErrorConfig(ctx))) != 0 {
			return false
		}
		if m.ProviderSchedulingEnforced(ctx, model) {
			return m.enforcedCodexFallbackReady(ctx, providers, model, opts, excluded)
		}
		return m.legacyCodexFallbackReady(ctx, providers, model, opts, excluded)
	})
}

// Use the enforcing picker's candidate and capacity gates. Unlike a general
// retry opportunity, readiness here also requires a usable business model.
func (m *Manager) enforcedCodexFallbackReady(ctx context.Context, providers []string, model string, opts cliproxyexecutor.Options, tried map[string]struct{}) bool {
	candidates, selector := m.scheduledCandidates(ctx, providers, model, opts, tried, m.getContinuityClock().Now(), false)
	if !codexFallbackSelectorSupported(selector) {
		return false
	}
	u := &m.providerSchedulingUse
	u.mu.Lock()
	available, _ := m.scheduledAvailable(candidates)
	u.mu.Unlock()
	for _, a := range available {
		if m.codexFallbackModelReady(ctx, a, model, opts) {
			return true
		}
	}
	return false
}

func (m *Manager) codexFallbackModelReady(ctx context.Context, a *Auth, model string, opts cliproxyexecutor.Options) bool {
	if a.SourcePluginID != "" || knownSchedulingFormat(a) == "" {
		return false
	}
	models, pooled, _, _ := m.executionModelCandidatesWithAliasOrdered(a, model, false)
	return len(m.filterExecutionModelsForRequest(ctx, a, model, models, pooled, opts.Headers)) != 0
}

// Prove a ready alternative using the legacy mixed picker's local eligibility
// and the final inference admission check, without advancing a selector.
func (m *Manager) legacyCodexFallbackReady(ctx context.Context, providers []string, model string, opts cliproxyexecutor.Options, tried map[string]struct{}) bool {
	// Match the mixed picker: a host without an active scheduler does not pick routes.
	if m.hasPluginScheduler() {
		return false
	}
	eligibility := authSelectionEligibilityForRequest(ctx, opts)
	providerSet := mixedProviderSet(providers)
	reg := registry.GetGlobalRegistry()
	now := time.Now()
	m.mu.RLock()
	selector := m.selector
	if !codexFallbackSelectorSupported(selector) {
		m.mu.RUnlock()
		return false
	}
	for key := range providerSet {
		if _, ok := m.executorLocked(key); !ok {
			delete(providerSet, key)
		}
	}
	fastPath := m.scheduler != nil && isBuiltInSelector(selector) && !m.mixedNeedsLegacySelectionLocked(ctx, providerSet, model, opts, tried, eligibility)
	var candidates []*Auth
	for _, a := range m.auths {
		if !m.mixedCandidateEligibleLocked(a, providerSet, eligibility, reg, model) {
			continue
		}
		if _, used := tried[a.ID]; used {
			continue
		}
		candidates = append(candidates, a)
	}
	// Admission can reject all of the first priority tier, after which the
	// legacy picker proceeds to the next tier. Check the whole available pool.
	available, _, err := m.availableAuthsForSelector(ctx, selector, candidates, "mixed", model, now, true, opts.Headers)
	m.mu.RUnlock()
	if err != nil {
		return false
	}
	authority := m.inferenceAdmission.Load()
	for _, a := range available {
		if fastPath && !m.scheduler.hasReadyMixedAuth(a, model, now) {
			continue
		}
		if !m.codexFallbackModelReady(ctx, a, model, opts) || len(schedulingProtocolReasons(a, opts)) != 0 ||
			len(m.scheduledModelCapabilityReasons(a, model, opts, reg)) != 0 {
			continue
		}
		if authority == nil || authority.check(ctx, a, model) == nil {
			return true
		}
	}
	return false
}

func codexFallbackSelectorSupported(selector Selector) bool {
	if affinity, ok := selector.(*SessionAffinitySelector); ok {
		// A read-only snapshot cannot settle every explicit/derived/LCP binding.
		return !affinity.rebindOnNever && isBuiltInSelector(affinity.fallback)
	}
	return isBuiltInSelector(selector)
}

type codexQuotaRejectionHolder struct {
	observe  func(context.Context, *Auth, time.Time, resource.CodexQuotaRejection) cliproxyexecutor.CodexQuotaOutcome
	confirms bool
}

func (m *Manager) SetCodexQuotaRejectionObserver(observe func(context.Context, *Auth, time.Time, resource.CodexQuotaRejection) bool) {
	if observe == nil {
		m.codexQuotaRejection.Store(nil)
		return
	}
	m.codexQuotaRejection.Store(&codexQuotaRejectionHolder{observe: func(ctx context.Context, a *Auth, start time.Time, rejection resource.CodexQuotaRejection) cliproxyexecutor.CodexQuotaOutcome {
		if observe(ctx, a, start, rejection) {
			return cliproxyexecutor.CodexQuotaHandled
		}
		return cliproxyexecutor.CodexQuotaUnhandled
	}})
}

// SetCodexQuotaConfirmationObserver installs a typed confirmation authority.
// Unlike legacy observers it may explicitly leave a rejection request-local.
func (m *Manager) SetCodexQuotaConfirmationObserver(observe func(context.Context, *Auth, time.Time, resource.CodexQuotaRejection) cliproxyexecutor.CodexQuotaOutcome) {
	if observe == nil {
		m.codexQuotaRejection.Store(nil)
		return
	}
	m.codexQuotaRejection.Store(&codexQuotaRejectionHolder{observe: observe, confirms: true})
}

func (m *Manager) withInferenceAdmission(ctx context.Context, a *Auth, model string) context.Context {
	if m.inferenceAdmission.Load() == nil && a == nil {
		return ctx
	}
	if p := m.codexQuotaRejection.Load(); p != nil && a != nil && a.Provider == "codex" && a.SourcePluginID == "" && a.ResourceIdentity != nil {
		start := time.Now()
		observerCtx := ctx
		ctx = cliproxyexecutor.WithCodexQuotaOutcomeObserver(ctx, func(e resource.CodexQuotaRejection) cliproxyexecutor.CodexQuotaOutcome {
			return p.observe(observerCtx, a, start, e)
		})
	}
	// Read the currently installed authority on EVERY transport attempt. Retaining
	// a selected credential does not retain an earlier permission.
	return cliproxyexecutor.WithInferenceAdmission(ctx, func(ctx context.Context) error {
		// A retained local selection cannot authorize a resend after manual disable.
		// Home-dispatched credentials are not in the local registry; Home owns their
		// availability and must not be filtered by the Auth object's disable flags.
		if a != nil {
			m.mu.RLock()
			latest := m.auths[a.ID]
			m.mu.RUnlock()
			if latest != nil && (a.Disabled || a.Status == StatusDisabled || latest.Disabled || latest.Status == StatusDisabled) {
				return &cliproxyexecutor.InferenceAdmissionError{}
			}
		}
		p := m.inferenceAdmission.Load()
		if p == nil {
			return nil
		}
		return p.check(ctx, a, model)
	})
}

// Check native funding admission before consuming a credential attempt. The
// final transport still rechecks admission to close the selection/send race.
func (m *Manager) pickNextMixedForInference(ctx context.Context, providers []string, model string, opts cliproxyexecutor.Options, tried map[string]struct{}) (*Auth, ProviderExecutor, string, error) {
	if filtered, restricted := m.filterSignedAntigravityFailoverProviders(ctx, providers); restricted {
		if len(filtered) == 0 {
			return nil, nil, "", antigravityCredentialReplayError()
		}
		providers = filtered
	}
	if committedID := committedAntigravityCredentialID(ctx); committedID != "" {
		if pinned := pinnedAuthIDFromMetadata(opts.Metadata); pinned != "" && pinned != committedID {
			return nil, nil, "", antigravityCredentialReplayError()
		} else if pinned == "" {
			if opts.Metadata == nil {
				opts.Metadata = make(map[string]any, 1)
			}
			opts.Metadata[cliproxyexecutor.PinnedAuthMetadataKey] = committedID
			defer delete(opts.Metadata, cliproxyexecutor.PinnedAuthMetadataKey)
		}
	}
	if !m.HomeEnabled() && m.ProviderSchedulingEnforced(ctx, model) {
		opts.EnsureMetadata()
		return m.pickScheduledRoute(ctx, providers, model, opts, tried)
	}
	report := func(*Auth) {}
	if m.providerSchedulingMode(ctx, model) == internalconfig.ProviderSchedulingShadow && wantsSchedulingDecision(ctx) {
		view := SchedulingDecision{Mode: internalconfig.ProviderSchedulingShadow, Model: model, Proposal: "unobservable"}
		if !m.HomeEnabled() {
			view = m.schedulingSnapshot(ctx, providers, model, m.scheduleRequestOptions(cliproxyexecutor.Request{Model: model}, opts), tried)
		}
		report = func(a *Auth) {
			id, _ := schedulingResource(a)
			view.ActualResourceID = catalogRoutingID(id)
			switch {
			case a != nil && view.ActualResourceID == "", view.Proposal == "unobservable", view.Proposal == "equally_ranked", view.Proposal == "available" && view.ProposedResourceID == "":
				view.Comparison = "unobservable"
			case a == nil && view.Proposal == "no_available_route", a != nil && view.ActualResourceID == view.ProposedResourceID:
				view.Comparison = "same"
			default:
				view.Comparison = "different"
			}
			publishSchedulingDecision(ctx, view)
		}
	}
	if tried == nil {
		tried = make(map[string]struct{})
	}
	var held bool
	canRediscover := ctx != nil && pinnedAuthIDFromMetadata(opts.Metadata) == "" &&
		slices.Contains(providers, "antigravity") && m.lazyAntigravityCatalogEnabled()
	for {
		a, executor, provider, err := m.pickNextMixed(ctx, providers, model, opts, tried)
		if err != nil {
			if canRediscover && ctx.Err() == nil && !isSchedulerRejectError(err) {
				canRediscover = false
				m.EnsureLazyAntigravityCatalog(withLazyAntigravityCatalogExcludedAuths(ctx, tried), model)
				continue
			}
			report(nil)
			if held && isCredentialSelectionFailure(err) {
				return nil, nil, "", &Error{Code: "auth_unavailable", Message: "no auth available: inference admission restricted", HTTPStatus: 503}
			}
			return a, executor, provider, err
		}
		if a == nil {
			report(nil)
			return a, executor, provider, nil
		}
		boundSubscription := a.ResourceIdentity != nil && (a.Provider == "codex" || a.SourcePluginID == "cpa-credential-opencode" || a.SourcePluginID == "cpa-credential-qwen")
		if !boundSubscription {
			report(a)
			return a, executor, provider, nil
		}
		authority := m.inferenceAdmission.Load()
		if authority == nil || authority.check(ctx, a, model) == nil {
			report(a)
			return a, executor, provider, nil
		}
		tried[a.ID] = struct{}{}
		held = true
	}
}

func (m *Manager) executeGateAttempt(ctx context.Context, e ProviderExecutor, a *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	ctx = m.withInferenceAdmission(ctx, a, req.Model)
	if err := cliproxyexecutor.AdmitInference(ctx); err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return e.Execute(ctx, a, req, opts)
}
func (m *Manager) streamGateAttempt(ctx context.Context, e ProviderExecutor, a *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	ctx = m.withInferenceAdmission(ctx, a, req.Model)
	if err := cliproxyexecutor.AdmitInference(ctx); err != nil {
		return nil, err
	}
	return e.ExecuteStream(m.transportContext(ctx, false), a, req, opts)
}
func (m *Manager) countGateAttempt(ctx context.Context, e ProviderExecutor, a *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	ctx = m.withInferenceAdmission(ctx, a, req.Model)
	if err := cliproxyexecutor.AdmitInference(ctx); err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return e.CountTokens(ctx, a, req, opts)
}
