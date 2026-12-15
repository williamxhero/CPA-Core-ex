package management

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/credentialquota"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/resourcecatalog"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
	log "github.com/sirupsen/logrus"
)

// WaitCodexQuotaConfirmations blocks until every async WHAM confirmation
// started for a healthy-fallback rejection has finished publishing (or failed).
func (h *Handler) WaitCodexQuotaConfirmations() {
	if h == nil {
		return
	}
	h.codexQuotaWG.Wait()
}

func (h *Handler) observeCodexQuotaRejection(ctx context.Context, dispatched *coreauth.Auth, start time.Time, evidence resource.CodexQuotaRejection) executor.CodexQuotaOutcome {
	fallback := coreauth.StableCodexQuotaFallback(ctx)
	unconfirmed := executor.CodexQuotaUnhandled
	if fallback != nil {
		unconfirmed = executor.CodexQuotaUnconfirmed
	}
	if h.resourceCatalog == nil || dispatched == nil || dispatched.ResourceIdentity == nil {
		return unconfirmed
	}
	selected := dispatched.Clone()
	selected.Storage = nil // Validating a binding must not write shared token metadata.
	current := h.currentRuntimeSource(selected)
	if current == nil || !reflect.DeepEqual(dispatched.ResourceIdentity.Targets, current.ResourceIdentity.Targets) {
		return unconfirmed
	}
	source := h.quotaSource(ctx, current)
	if source.Protocol != "codex-oauth-wham" || source.State != "ready" || source.AccountProvenance != "selected_oauth_account" {
		return unconfirmed
	}
	var handled bool
	if evidence.Model == "" {
		// A confirmed eligible fallback transfers the read to the catalog
		// lifetime. All other requests keep synchronous confirmation.
		handled = h.runCodexQuotaConfirmation(ctx, dispatched, source, start, evidence, fallback != nil && fallback())
	} else {
		handled = h.publishCodexQuotaRejection(ctx, dispatched, source, start, evidence)
	}
	if handled {
		return executor.CodexQuotaHandled
	}
	return unconfirmed
}

func (h *Handler) publishCodexQuotaRejection(ctx context.Context, dispatched *coreauth.Auth, source resource.QuotaSource, start time.Time, evidence resource.CodexQuotaRejection) bool {
	var err error
	// Runtime-only registration changes need not change the catalog binding.
	// Order: credential mutation fence, confirmation lifecycle, catalog CAS.
	// Neither source revalidation nor WHAM acquisition runs under these locks.
	handled := h.authManager.PublishIfCredentialRegistrationCurrent(ctx, dispatched, func() bool {
		h.codexQuotaMu.Lock()
		defer h.codexQuotaMu.Unlock()
		if h.resourceCatalogClosed || ctx.Err() != nil {
			return false
		}
		binding := source.Binding
		authIndex := source.AuthIndex
		sourceVersion := source.SourceVersion
		// Async confirmation can outlive a catalog snapshot revision bump and
		// projection-group refresh. Republish against the live scope/targets for
		// the same credential resource id.
		if snap, snapErr := h.resourceCatalog.Snapshot(); snapErr == nil {
			binding.Scope = snap.Version
			if len(binding.Targets) > 0 {
				id := binding.Targets[0].ResourceID
				for _, row := range snap.Resources {
					if row.ResourceID == id && row.Identity == "valid" && row.Readiness == "ready" {
						binding.Targets = append([]resource.Target{row.Target}, row.SourceBindings...)
						break
					}
				}
			}
		}
		var ok bool
		ok, err = h.resourceCatalog.ObserveCodexQuotaRejection(binding, authIndex, sourceVersion, start, evidence)
		return ok
	})
	if err != nil {
		log.WithFields(log.Fields{
			"component": "credential_quota", "provider": "codex", "window": evidence.Window, "model": evidence.Model, "err": err.Error(),
		}).Warn("Native scoped quota rejection could not publish")
	}
	if handled {
		h.authManager.NotifyInferenceAdmissionChanged()
	}
	return handled
}

// No queue: a single read per credential lifecycle can use an existing quota
// slot. Without a ready fallback, the first read still waits on the request.
// Duplicates neither start another read nor claim the in-flight read as proof.
func (h *Handler) runCodexQuotaConfirmation(ctx context.Context, dispatched *coreauth.Auth, source resource.QuotaSource, start time.Time, evidence resource.CodexQuotaRejection, fallback bool) bool {
	if len(source.Targets) != 1 {
		return false
	}
	target := source.Targets[0]
	slots, network := h.codexQuotaReadResources()
	h.codexQuotaMu.Lock()
	if h.resourceCatalogClosed || ctx.Err() != nil {
		h.codexQuotaMu.Unlock()
		return false
	}
	if _, exists := h.codexQuotaInFlight[target]; exists {
		h.codexQuotaMu.Unlock()
		return false
	}
	select {
	case slots <- struct{}{}:
	default:
		h.codexQuotaMu.Unlock()
		return false
	}
	if h.codexQuotaInFlight == nil {
		h.codexQuotaInFlight = make(map[resource.Target]struct{})
	}
	h.codexQuotaInFlight[target] = struct{}{}
	h.codexQuotaWG.Add(1)
	parent := h.codexQuotaContext
	h.codexQuotaMu.Unlock()
	finish := func() {
		h.codexQuotaMu.Lock()
		delete(h.codexQuotaInFlight, target)
		<-slots
		h.codexQuotaMu.Unlock()
		h.codexQuotaWG.Done()
	}

	if fallback {
		// The selected read may outlive the response, but not its deadline
		// or instance. Do not carry request values into the catalog's work.
		deadline := time.Now().Add(codexWholeQuotaConfirmTimeout)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		queryCtx, cancel := context.WithDeadline(parent, deadline)
		go func() {
			defer finish()
			defer cancel()
			h.confirmAndPublishCodexQuota(queryCtx, dispatched, source, start, evidence, network)
		}()
		return false
	}
	defer finish()
	queryCtx, cancel := context.WithTimeout(ctx, codexWholeQuotaConfirmTimeout)
	defer cancel()
	canceled := make(chan struct{})
	stop := context.AfterFunc(parent, func() {
		cancel()
		close(canceled)
	})
	defer func() {
		if !stop() {
			<-canceled
		}
	}()
	return h.confirmAndPublishCodexQuota(queryCtx, dispatched, source, start, evidence, network)
}

func (h *Handler) confirmAndPublishCodexQuota(ctx context.Context, dispatched *coreauth.Auth, source resource.QuotaSource, start time.Time, evidence resource.CodexQuotaRejection, network credentialquota.NetworkOptions) bool {
	if !h.codexQuotaStillCurrent(ctx, dispatched, source) || !h.readWholeCodexQuota(ctx, dispatched, source, evidence, network) || !h.codexQuotaStillCurrent(ctx, dispatched, source) {
		return false
	}
	return h.publishCodexQuotaRejection(ctx, dispatched, source, start, evidence)
}

func (h *Handler) codexQuotaReadResources() (chan struct{}, credentialquota.NetworkOptions) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.quotaSlots == nil {
		h.quotaSlots = make(chan struct{}, 4)
	}
	return h.quotaSlots, h.quotaNetwork
}

func (h *Handler) readWholeCodexQuota(ctx context.Context, a *coreauth.Auth, source resource.QuotaSource, evidence resource.CodexQuotaRejection, network credentialquota.NetworkOptions) bool {
	// The standard bucket may coexist with separate model limits or usable credits.
	obs := credentialquota.Codex(ctx, source.Binding, a.Metadata, network)
	return ctx.Err() == nil && obs.AccountProvenance == source.AccountProvenance && codexQuotaConfirmsWholeAccount(obs, evidence, time.Now())
}

func (h *Handler) codexQuotaStillCurrent(ctx context.Context, a *coreauth.Auth, source resource.QuotaSource) bool {
	if ctx.Err() != nil {
		return false
	}
	live, ok := h.authManager.GetByID(a.ID)
	if !ok || live.Disabled || live.Status == coreauth.StatusDisabled ||
		live.RegistrationEpoch != a.RegistrationEpoch || live.CredentialVersion != a.CredentialVersion {
		return false
	}
	account, _ := a.Metadata["account_id"].(string)
	liveAccount, _ := live.Metadata["account_id"].(string)
	if account == "" || liveAccount != account {
		return false
	}
	// Async WHAM confirmation races MarkResult: the live auth may be in an error
	// cooldown while the same OAuth grant and catalog binding remain current.
	// Prefer the live ResourceIdentity match before a re-bind that can fail mid-flight.
	if live.ResourceIdentity != nil && reflect.DeepEqual(*live.ResourceIdentity, source.Binding) {
		return ctx.Err() == nil
	}
	live.Storage = nil
	current := h.currentRuntimeSource(live)
	return current != nil && reflect.DeepEqual(*current.ResourceIdentity, source.Binding) &&
		h.quotaSource(ctx, current).SourceVersion == source.SourceVersion && ctx.Err() == nil
}

const codexWholeQuotaConfirmTimeout = 3 * time.Second

// codexQuotaConfirmsWholeAccount accepts the same exhausted standard window as
// the upstream rejection. Another standard window may still be below its own
// limit: the weekly cap still blocks the account until it resets, so requiring
// every window to be rate-limited kept plus/prolite weekly exhaustion from ever
// becoming a durable pause. Independent model limits and usable credits still
// forbid a whole-account decision.
func codexQuotaConfirmsWholeAccount(obs resource.QuotaObservation, evidence resource.CodexQuotaRejection, now time.Time) bool {
	if obs.QueryStatus != "success" || !obs.Complete || !obs.StandardOnlyNoCredits ||
		obs.TimestampProvenance != "upstream_http_date" || obs.ObservedAtMS < evidence.ObservedAtMS ||
		(len(obs.Windows) != 2 && len(obs.Windows) != 1) {
		return false
	}
	seen := map[string]bool{}
	confirmed := false
	for _, window := range obs.Windows {
		reset, err := time.Parse(time.RFC3339, window.ResetAt)
		if window.Model != "" || window.LimitName != "" || seen[window.Name] || err != nil || !reset.After(now) ||
			(window.SourceStatus != "rate-limited" && window.SourceStatus != "allowed") {
			return false
		}
		seen[window.Name] = true
		if window.Name == evidence.Window && window.LimitWindowSeconds == evidence.WindowSeconds &&
			window.CodexUsage == resource.CodexWindowUsageAtLimit &&
			reset.Sub(time.UnixMilli(evidence.ResetAtMS)).Abs() <= time.Minute {
			confirmed = true
		}
	}
	if !confirmed || !seen["primary"] || (!seen["secondary"] && evidence.WindowSeconds != 604800) {
		return false
	}
	return true
}

type codexQuotaRecheck struct {
	resource.Binding
	AuthIndex     string `json:"auth_index"`
	SourceID      string `json:"sourceId"`
	SubjectID     string `json:"subjectId"`
	SourceVersion string `json:"sourceVersion"`
	ObservedAtMS  int64  `json:"observedAtMs"`
	PublishedAtMS int64  `json:"publishedAtMs"`
	RecheckAtMS   int64  `json:"recheckAtMs"`
	ResetID       string `json:"resetId"`
}

// This read projects only current query authority. It cannot clear an
// existing pause or create a refresh; Manager still validates the live lease.
func (h *Handler) codexQuotaRechecks(ctx context.Context, state resource.GateState) []codexQuotaRecheck {
	if !state.Ready || h.authManager == nil {
		return nil
	}
	type pending struct {
		gate   resource.Gate
		due    *resource.QuotaGateEvidence
		intake int64
	}
	var due []pending
	policyPauses := make(map[string]resource.Gate)
	for _, gate := range state.Gates {
		if gate.Applicability != "current" || len(gate.Targets) == 0 || gate.Subject == "provider" {
			continue
		}
		details, intake := resourcecatalog.QuotaGateDetails(gate.Owner, gate.EvidenceID)
		if details != nil {
			due = append(due, pending{gate, details, intake})
		} else if gate.Reason == "quota_windows_exhausted" && gate.Model == "" && strings.HasPrefix(gate.Owner, "cpa-manager.credential-policy.v1/") {
			policyPauses[gate.Targets[0].ResourceID] = gate
		}
	}
	slices.SortFunc(due, func(a, b pending) int {
		if a.due.RecheckAtMS < b.due.RecheckAtMS {
			return -1
		}
		if a.due.RecheckAtMS > b.due.RecheckAtMS {
			return 1
		}
		return strings.Compare(a.gate.EvidenceID, b.gate.EvidenceID)
	})
	candidates := make(map[string]*coreauth.Auth)
	for _, a := range h.authManager.List() {
		if a != nil && ((a.Provider == "codex" && a.SourcePluginID == "") || a.SourcePluginID == "cpa-credential-opencode" || a.SourcePluginID == "cpa-credential-qwen") && a.ResourceIdentity != nil && len(a.ResourceIdentity.Targets) > 0 {
			id := a.ResourceIdentity.Targets[0].ResourceID
			if _, exists := candidates[id]; exists {
				candidates[id] = nil
			} else {
				candidates[id] = a
			}
		}
	}
	var out []codexQuotaRecheck
	leases := make(map[string]resource.QuotaSource)
	// A native 429 can fall back to a credential cooldown without creating
	// a durable gate. Manager-owned gates can also lack reset metadata.
	for id, a := range candidates {
		if a == nil || ctx.Err() != nil {
			continue
		}
		policy, paused := policyPauses[id]
		cooling := a.Quota.Exceeded && a.Quota.Reason == "credential_quota"
		if !cooling && !paused {
			continue
		}
		bound := h.currentRuntimeSource(a)
		if bound == nil || bound.ResourceIdentity.Scope != state.Scope {
			continue
		}
		source := h.quotaSource(ctx, bound)
		leases[id] = source
		if source.State != "ready" || (!cooling && (source.SourceVersion != policy.SourceVersion || !reflect.DeepEqual(source.Targets, policy.Targets))) {
			continue
		}
		// Token renewal can move UpdatedAt without a new quota observation.
		observed := a.Quota.ObservedAt.UnixMilli()
		if observed <= 0 {
			observed = a.UpdatedAt.UnixMilli()
		}
		if observed <= 0 {
			continue
		}
		var reset int64
		if cooling && a.Quota.NextRecoverAt.UnixMilli() > observed {
			reset = a.Quota.NextRecoverAt.UnixMilli()
		}
		digest := sha256.Sum256([]byte(fmt.Sprintf("cooldown/%s/%d/%d", id, observed, reset)))
		out = append(out, codexQuotaRecheck{
			Binding: source.Binding, AuthIndex: source.AuthIndex, SourceID: source.SourceID,
			SubjectID: source.SubjectID, SourceVersion: source.SourceVersion,
			ObservedAtMS: observed, PublishedAtMS: observed, RecheckAtMS: reset, ResetID: hex.EncodeToString(digest[:]),
		})
	}
	for _, item := range due {
		if ctx.Err() != nil {
			break
		}
		id := item.gate.Targets[0].ResourceID
		source, known := leases[id]
		if !known {
			if a := h.currentRuntimeSource(candidates[id]); a != nil && a.ResourceIdentity.Scope == state.Scope {
				source = h.quotaSource(ctx, a)
			}
			leases[id] = source
		}
		if (source.Protocol != "codex-oauth-wham" && source.Protocol != "opencode-go-usage" && source.Protocol != "qwen-coding-plan-cli" && source.Protocol != "qwen-token-plan-cli") || source.State != "ready" || source.SourceVersion != item.gate.SourceVersion ||
			!h.resourceCatalog.CodexQuotaRecheckCurrent(state.Revision, item.gate, source.Binding) {
			continue
		}
		digest := sha256.Sum256([]byte(item.gate.EvidenceID))
		out = append(out, codexQuotaRecheck{
			Binding: source.Binding, AuthIndex: source.AuthIndex, SourceID: source.SourceID,
			SubjectID: source.SubjectID, SourceVersion: source.SourceVersion,
			ObservedAtMS: item.due.ObservedAtMS, PublishedAtMS: (item.intake-1)/int64(time.Millisecond) + 1, RecheckAtMS: item.due.RecheckAtMS,
			ResetID: hex.EncodeToString(digest[:]),
		})
	}
	return out
}

func quotaGateState(state resource.GateState, rechecks []codexQuotaRecheck) any {
	type gateView struct {
		resource.Gate
		Quota   *resource.QuotaGateEvidence   `json:"quota,omitempty"`
		Funding *resource.FundingGateEvidence `json:"funding,omitempty"`
	}
	var gates []gateView
	if state.Gates != nil {
		gates = make([]gateView, 0, len(state.Gates))
	}
	for _, gate := range state.Gates {
		facts, _ := resourcecatalog.QuotaGateDetails(gate.Owner, gate.EvidenceID)
		gates = append(gates, gateView{Gate: gate, Quota: facts, Funding: resourcecatalog.FundingGateDetails(gate.Owner, gate.EvidenceID)})
	}
	return struct {
		resource.GateState
		Gates         []gateView          `json:"gates"`
		QuotaRechecks []codexQuotaRecheck `json:"quotaRechecks,omitempty"`
	}{state, gates, rechecks}
}
