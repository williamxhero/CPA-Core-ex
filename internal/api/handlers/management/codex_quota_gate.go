package management

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/credentialquota"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/resourcecatalog"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
	log "github.com/sirupsen/logrus"
)

func (h *Handler) observeCodexQuotaRejection(ctx context.Context, dispatched *coreauth.Auth, start time.Time, evidence resource.CodexQuotaRejection) bool {
	if h.resourceCatalog == nil || dispatched.ResourceIdentity == nil {
		return false
	}
	fallback := coreauth.StableCodexQuotaFallback(ctx)
	if fallback != nil {
		dispatched = dispatched.Clone()
		dispatched.Storage = nil // The read-only proof must not write shared token metadata.
	}
	current := h.currentRuntimeSource(dispatched)
	if current == nil || !reflect.DeepEqual(dispatched.ResourceIdentity.Targets, current.ResourceIdentity.Targets) {
		return false
	}
	source := h.quotaSource(ctx, current)
	if source.Protocol != "codex-oauth-wham" || source.State != "ready" || source.AccountProvenance != "selected_oauth_account" {
		return false
	}
	if evidence.Model == "" {
		if fallback != nil {
			// When fallback is ready, this already-authorized selected read
			// belongs to the catalog, not the failed inference attempt.
			return h.runCodexQuotaConfirmation(ctx, current, source, start, evidence, fallback())
		}
		if !h.confirmWholeCodexQuota(ctx, current, source, evidence) {
			return false
		}
	}
	return h.publishCodexQuotaRejection(source, start, evidence)
}

func (h *Handler) publishCodexQuotaRejection(source resource.QuotaSource, start time.Time, evidence resource.CodexQuotaRejection) bool {
	handled, err := h.resourceCatalog.ObserveCodexQuotaRejection(source.Binding, source.AuthIndex, source.SourceVersion, start, evidence)
	if err != nil {
		log.WithFields(log.Fields{
			"component": "credential_quota", "provider": "codex", "window": evidence.Window, "model": evidence.Model,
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
func (h *Handler) runCodexQuotaConfirmation(ctx context.Context, a *coreauth.Auth, source resource.QuotaSource, start time.Time, evidence resource.CodexQuotaRejection, fallback bool) bool {
	if len(source.Targets) != 1 {
		return false
	}
	target := source.Targets[0]
	h.mu.Lock()
	if h.resourceCatalogClosed || ctx.Err() != nil {
		h.mu.Unlock()
		return false
	}
	if _, exists := h.codexQuotaInFlight[target]; exists {
		h.mu.Unlock()
		return false
	}
	if h.quotaSlots == nil {
		h.quotaSlots = make(chan struct{}, 4)
	}
	slots, network := h.quotaSlots, h.quotaNetwork
	select {
	case slots <- struct{}{}:
	default:
		h.mu.Unlock()
		return false
	}
	if h.codexQuotaInFlight == nil {
		h.codexQuotaInFlight = make(map[resource.Target]struct{})
	}
	h.codexQuotaInFlight[target] = struct{}{}
	h.codexQuotaWG.Add(1)
	parent := h.codexQuotaContext
	h.mu.Unlock()

	if fallback {
		// The selected read may outlive the response, but not its deadline
		// or instance. Do not carry request values into the catalog's work.
		deadline := time.Now().Add(codexWholeQuotaConfirmTimeout)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		queryCtx, cancel := context.WithDeadline(parent, deadline)
		go func() {
			defer cancel()
			h.finishCodexQuotaConfirmation(queryCtx, a, source, start, evidence, network, slots)
		}()
		return false
	}
	queryCtx, cancel := context.WithTimeout(ctx, codexWholeQuotaConfirmTimeout)
	defer cancel()
	stop := context.AfterFunc(parent, cancel)
	defer stop()
	return h.finishCodexQuotaConfirmation(queryCtx, a, source, start, evidence, network, slots)
}

func (h *Handler) finishCodexQuotaConfirmation(ctx context.Context, a *coreauth.Auth, source resource.QuotaSource, start time.Time, evidence resource.CodexQuotaRejection, network credentialquota.NetworkOptions, slots chan struct{}) bool {
	defer func() {
		h.mu.Lock()
		delete(h.codexQuotaInFlight, source.Targets[0])
		<-slots
		h.mu.Unlock()
		h.codexQuotaWG.Done()
	}()
	if !h.stableCodexQuotaStillCurrent(ctx, a, source) || !h.readWholeCodexQuota(ctx, a, source, evidence, network) {
		return false
	}
	// Serialize publication with catalog shutdown, not with the network read.
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.resourceCatalogClosed && h.stableCodexQuotaStillCurrent(ctx, a, source) && h.publishCodexQuotaRejection(source, start, evidence)
}

// Other existing callers keep synchronous confirmation on the request context.
func (h *Handler) confirmWholeCodexQuota(ctx context.Context, a *coreauth.Auth, source resource.QuotaSource, evidence resource.CodexQuotaRejection) bool {
	h.mu.Lock()
	if h.quotaSlots == nil {
		h.quotaSlots = make(chan struct{}, 4)
	}
	slots, network := h.quotaSlots, h.quotaNetwork
	h.mu.Unlock()
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	default:
		return false
	}
	queryCtx, cancel := context.WithTimeout(ctx, codexWholeQuotaConfirmTimeout)
	defer cancel()
	return h.readWholeCodexQuota(queryCtx, a, source, evidence, network) && h.codexQuotaBindingStillCurrent(queryCtx, a, source)
}

func (h *Handler) readWholeCodexQuota(ctx context.Context, a *coreauth.Auth, source resource.QuotaSource, evidence resource.CodexQuotaRejection, network credentialquota.NetworkOptions) bool {
	// The standard bucket may coexist with separate model limits or usable credits.
	obs := credentialquota.Codex(ctx, source.Binding, a.Metadata, network)
	return ctx.Err() == nil && obs.AccountProvenance == source.AccountProvenance && codexQuotaConfirmsWholeAccount(obs, evidence, time.Now())
}

func (h *Handler) stableCodexQuotaStillCurrent(ctx context.Context, a *coreauth.Auth, source resource.QuotaSource) bool {
	live, ok := h.authManager.GetByID(a.ID)
	if !ok || live.Disabled || live.Status == coreauth.StatusDisabled ||
		live.RegistrationEpoch != a.RegistrationEpoch || live.CredentialVersion != a.CredentialVersion {
		return false
	}
	live.Storage = nil
	return h.codexQuotaBindingStillCurrent(ctx, live, source)
}

func (h *Handler) codexQuotaBindingStillCurrent(ctx context.Context, a *coreauth.Auth, source resource.QuotaSource) bool {
	if ctx.Err() != nil {
		return false
	}
	current := h.currentRuntimeSource(a)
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
	for _, gate := range state.Gates {
		if gate.Applicability != "current" || len(gate.Targets) == 0 || gate.Subject == "provider" {
			continue
		}
		details, intake := resourcecatalog.QuotaGateDetails(gate.Owner, gate.EvidenceID)
		if details != nil && details.RecheckAtMS > 0 {
			due = append(due, pending{gate, details, intake})
		}
	}
	if len(due) == 0 {
		return nil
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
		if (source.Protocol != "codex-oauth-wham" && source.Protocol != "opencode-go-usage" && source.Protocol != "qwen-coding-plan-cli") || source.State != "ready" || source.SourceVersion != item.gate.SourceVersion ||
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
