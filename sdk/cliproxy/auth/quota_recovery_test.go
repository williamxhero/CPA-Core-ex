package auth

import (
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
)

func TestRecoverCredentialQuotaFencesAndProjections(t *testing.T) {
	for _, scenario := range []string{"recovered", "independent", "disabled", "stale", "changed binding", "replaced", "newer failure", "still exhausted", "wrong scope", "ordinary 429", "incomplete", "unverified"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := WithSkipPersist(t.Context())
			m := NewManager(nil, nil, nil)
			store := &recordingCooldownStateStore{}
			m.SetCooldownStateStore(store)
			const id = "codex-weekly-reset"
			if _, err := m.Register(ctx, &Auth{ID: id, Provider: "codex", Metadata: map[string]any{"access_token": "fixture"}}); err != nil {
				t.Fatal(err)
			}
			if scenario == "independent" {
				m.MarkResult(ctx, Result{AuthID: id, Provider: "codex", Model: "other", Error: &Error{HTTPStatus: 403, Message: "model denied"}})
			}
			m.MarkResult(ctx, Result{AuthID: id, Provider: "codex", Model: "sibling", Success: true})
			wait := 110 * time.Hour
			rejection := Result{AuthID: id, Provider: "codex", Model: "current", CredentialScope: true, RetryAfter: &wait, Error: &Error{HTTPStatus: 429, Message: `{"error":{"type":"usage_limit_reached","limit_window_minutes":10080}}`}}
			if scenario == "ordinary 429" {
				rejection.Error.Message = "rate limited"
			}
			m.MarkResult(ctx, rejection)
			selected, _ := m.GetByID(id)
			if !selected.Unavailable || !selected.Quota.Exceeded || len(store.savedRecords()) == 0 {
				t.Fatal("quota cooldown missing")
			}
			started := time.Now().Add(time.Millisecond)
			obs := resource.QuotaObservation{Protocol: "codex-oauth-wham", ProtocolVersion: 1, TimestampProvenance: "upstream_http_date", AccountProvenance: "selected_oauth_account", QueryStatus: "success", Complete: true, RecoveryEligible: true, ObservedAtMS: started.Add(time.Second).UnixMilli(), Windows: []resource.QuotaWindow{{Name: "primary", SourceStatus: "allowed", RemainingFraction: 1, CodexUsage: resource.CodexWindowUsageBelowLimit, LimitWindowSeconds: 604800, ResetAt: started.Add(168 * time.Hour).Format(time.RFC3339)}}}
			switch scenario {
			case "disabled":
				m.mu.Lock()
				m.auths[id].Disabled = true
				m.auths[id].Status = StatusDisabled
				m.mu.Unlock()
				selected, _ = m.GetByID(id)
			case "stale":
				obs.ObservedAtMS = selected.UpdatedAt.UnixMilli()
			case "newer failure":
				m.MarkResult(ctx, rejection)
			case "replaced":
				selected.CredentialVersion++
			case "still exhausted":
				obs.Windows[0].RemainingFraction = 0
			case "wrong scope":
				obs.Windows[0].LimitWindowSeconds = 18000
			case "incomplete":
				obs.Complete = false
			case "unverified":
				obs.AccountProvenance = "unverified"
			}
			changed, err := m.RecoverCredentialQuota(ctx, selected, started, obs, func(apply func() bool) bool { return scenario != "changed binding" && apply() })
			want := scenario == "recovered" || scenario == "disabled" || scenario == "independent"
			if err != nil || changed != want {
				t.Fatalf("changed=%t want=%t error=%v", changed, want, err)
			}
			live, _ := m.GetByID(id)
			for _, model := range []string{"current", "sibling"} {
				blocked, _, _ := isAuthBlockedForModel(live, model, time.Now())
				if blocked != (!want || scenario == "disabled") {
					t.Fatalf("blocked=%v for %s", blocked, model)
				}
			}
			if scenario == "disabled" && (!live.Disabled || live.Status != StatusDisabled) {
				t.Fatal("manual disable was lost")
			}
			if scenario == "independent" {
				if blocked, _, _ := isAuthBlockedForModel(live, "other", time.Now()); !blocked {
					t.Fatal("independent denial was lost")
				}
			}
			if scenario == "recovered" && (len(store.savedRecords()) != 0 || !live.providerRetryAt.IsZero()) {
				t.Fatal("stale persisted or provider cooldown")
			}
		})
	}
}
