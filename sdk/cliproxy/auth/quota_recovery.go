package auth

import (
	"context"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
)

// RecoverCredentialQuota reconciles the dispatcher's legacy credential cooldown
// even when no durable gate was written for the original rejection. The caller
// supplies the selected live observation and a catalog publication fence.
func (m *Manager) RecoverCredentialQuota(ctx context.Context, selected *Auth, started time.Time, obs resource.QuotaObservation, publish func(func() bool) bool) (bool, error) {
	if selected == nil || publish == nil || !selected.Quota.Exceeded || selected.Quota.Reason != "credential_quota" ||
		obs.ProtocolVersion != 1 || obs.QueryStatus != "success" || !obs.Complete || !obs.RecoveryEligible || len(obs.Windows) == 0 {
		return false, nil
	}
	switch obs.Protocol {
	case "codex-oauth-wham":
		if selected.Provider != "codex" || selected.SourcePluginID != "" || obs.AccountProvenance != "selected_oauth_account" || obs.TimestampProvenance != "upstream_http_date" {
			return false, nil
		}
	case "opencode-go-usage":
		if selected.SourcePluginID != "cpa-credential-opencode" || obs.AccountProvenance != "selected_key_subscription" || obs.TimestampProvenance != "upstream_http_date" {
			return false, nil
		}
	case "qwen-coding-plan-cli", "qwen-token-plan-cli":
		if selected.SourcePluginID != "cpa-credential-qwen" || obs.AccountProvenance != "configured_cli_profile" || obs.TimestampProvenance != "local_cli_acquisition_time" {
			return false, nil
		}
	default:
		return false, nil
	}
	snapshot, _, err := m.resetQuota(WithSkipPersist(ctx), selected.ID, selected, func(a *Auth, now time.Time) bool {
		if a.Generation != selected.Generation || !a.Quota.Exceeded || a.Quota.Reason != "credential_quota" ||
			!started.After(a.UpdatedAt) || obs.ObservedAtMS <= a.UpdatedAt.UnixMilli() || obs.ObservedAtMS <= a.Quota.ObservedAt.UnixMilli() ||
			obs.ObservedAtMS < now.Add(-5*time.Minute).UnixMilli() || obs.ObservedAtMS > now.Add(time.Minute).UnixMilli() ||
			!isQuotaCooldownLastError(a.LastError) || a.nonQuotaCooldownUntil.After(now) || a.credentialRetryAfter.After(now) {
			return false
		}
		for _, w := range obs.Windows {
			reset, parseErr := time.Parse(time.RFC3339Nano, w.ResetAt)
			if parseErr != nil || !reset.After(now) || (w.SourceStatus != "allowed" && w.SourceStatus != "ok") || !(w.RemainingFraction > 0) ||
				(obs.Protocol == "codex-oauth-wham" && w.CodexUsage != resource.CodexWindowUsageBelowLimit) {
				return false
			}
		}
		if obs.Protocol == "codex-oauth-wham" && !codexCooldownCovered(a.LastError, a.StatusMessage, a.Quota, obs) {
			return false
		}
		return publish(func() bool {
			// Propagated models retain their own underlying cooldowns. A
			// restored reporting model may have lost its propagation flag.
			disabled := a.Disabled || a.Status == StatusDisabled
			status, message := a.Status, a.StatusMessage
			// Mark only the original reporting layer before restoring any
			// independent shadow, even if that shadow also carried a 429.
			for model, state := range a.ModelStates {
				if state == nil || state.Status == StatusDisabled || state.credentialQuotaPropagated || !state.Quota.Exceeded || state.Quota.Reason != "quota" ||
					!state.Quota.NextRecoverAt.Equal(a.Quota.NextRecoverAt) ||
					state.nonQuotaCooldownUntil.After(now) || effectiveModelForceUntil(state).After(now) ||
					obs.Protocol != "codex-oauth-wham" || model == resource.CodexSparkModel ||
					!codexCooldownCovered(state.LastError, state.StatusMessage, state.Quota, obs) {
					continue
				}
				state.credentialQuotaPropagated = true
			}
			releaseCredentialQuota(a, a.Clone(), now, false)
			a.providerRetryAt = time.Time{}
			if disabled {
				a.Status, a.StatusMessage, a.Unavailable = status, message, true
			}
			return true
		})
	})
	if snapshot != nil {
		m.NotifyInferenceAdmissionChanged()
	}
	return snapshot != nil, err
}

// Match the exhausted window's duration, never its old reset deadline: the
// provider may start a new cycle early and round header/body times differently.
func codexCooldownCovered(last *Error, message string, quota QuotaState, obs resource.QuotaObservation) bool {
	if last != nil {
		if last.HTTPStatus != 429 {
			return false
		}
		message = last.Message
	}
	if limit := quota.Signals["X-Codex-Active-Limit"]; limit != "" && limit != "premium" && limit != "codex" {
		return false
	}
	detail := ojson.GetBytes([]byte(message), "error")
	minutes := detail.Get("limit_window_minutes").Int()
	if detail.Get("type").String() != "usage_limit_reached" || minutes <= 0 || minutes > 100800 {
		return false
	}
	for _, w := range obs.Windows {
		if w.Model == "" && w.LimitName == "" && w.LimitWindowSeconds == 60*minutes {
			return true
		}
	}
	return false
}
