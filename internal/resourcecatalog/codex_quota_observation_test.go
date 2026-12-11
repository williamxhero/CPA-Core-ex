package resourcecatalog

import (
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
	"strings"
	"testing"
	"time"
)

func TestObserveCodexQuotaRejectionPausesCurrentCredentialWithoutPolicy(t *testing.T) {
	c, _, _, snapshot := publicationFixture(t)
	var b resource.Binding
	for _, r := range snapshot.Resources {
		if r.Kind == "credential" && r.ParentID == "" {
			b = resource.Binding{Scope: snapshot.Version, Targets: []resource.Target{r.Target}}
			break
		}
	}
	start := time.Now()
	evidence := resource.CodexQuotaRejection{
		Window:        "secondary",
		WindowSeconds: 604800,
		ObservedAtMS:  start.Add(-time.Second).UnixMilli(),
		ResetAtMS:     start.Add(120 * time.Hour).UnixMilli(),
	}
	for i := 0; i < 2; i++ {
		handled, err := c.ObserveCodexQuotaRejection(b, "synthetic", strings.Repeat("a", 64), start, evidence)
		if err != nil || !handled {
			t.Fatalf("ObserveCodexQuotaRejection() = (%t, %v), want (true, nil)", handled, err)
		}
	}
	if c.AdmitInference(&b, "gpt-6.2-astra") == nil {
		t.Fatal("weekly exhausted credential admitted without a Manager policy")
	}
	state, _ := c.GateState()
	if len(state.Gates) != 1 || state.Revision != 1 {
		t.Fatalf("duplicate pause: %d gates, revision %d", len(state.Gates), state.Revision)
	}
	if state.Gates[0].Owner != "core.codex-quota.v1/secondary/604800" || state.Gates[0].Reason != "quota_windows_exhausted" {
		t.Fatalf("unexpected pause owner/reason: %+v", state.Gates[0])
	}
}

func TestQuotaReadPausesCurrentCredentialWithoutPolicyAndRecovers(t *testing.T) {
	c, _, _, snapshot := publicationFixture(t)
	var b resource.Binding
	for _, r := range snapshot.Resources {
		if r.Kind == "credential" && r.ParentID == "" {
			b = resource.Binding{Scope: snapshot.Version, Targets: []resource.Target{r.Target}}
			break
		}
	}
	now := time.Now()
	o := resource.QuotaObservation{Binding: b, SourceVersion: strings.Repeat("a", 64), ProtocolVersion: 1, Protocol: "codex-oauth-wham", AccountProvenance: "selected_oauth_account", TimestampProvenance: "upstream_http_date", QueryStatus: "success", StandardOnlyNoCredits: true, Complete: true, ObservedAtMS: now.Add(-2 * time.Second).UnixMilli(), Windows: []resource.QuotaWindow{{Name: "primary", LimitWindowSeconds: 604800, ResetAt: now.Add(120 * time.Hour).Format(time.RFC3339), SourceStatus: "rate-limited", CodexUsage: resource.CodexWindowUsageAtLimit}}}
	for i := 0; i < 2; i++ {
		if _, err := c.RecheckCodexQuota("synthetic", now, o); err != nil {
			t.Fatal(err)
		}
	}
	if c.AdmitInference(&b, "gpt-6.2-astra") == nil {
		t.Fatal("exhausted weekly credential admitted after successful quota read")
	}
	state, _ := c.GateState()
	if len(state.Gates) != 1 || state.Revision != 1 {
		t.Fatalf("duplicate pause: %d gates, revision %d", len(state.Gates), state.Revision)
	}
	o.Windows[0].CodexUsage = resource.CodexWindowUsageBelowLimit
	o.Windows[0].SourceStatus = "allowed"
	o.ObservedAtMS = now.UnixMilli()
	if _, err := c.RecheckCodexQuota("synthetic", time.Now(), o); err != nil || c.AdmitInference(&b, "gpt-6.2-astra") != nil {
		t.Fatalf("fresh recovery failed: %v", err)
	}
}

func TestCodexProWeeklyQuotaRecoveryRequiresAuthoritativeInventory(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name, plan, window, status string
		inventoryComplete          bool
		duration                   int64
		recover                    bool
	}{
		{"verified_pro_weekly", "pro", "primary", "allowed", true, 604800, true},
		{"inventory_unverified", "pro", "primary", "allowed", false, 604800, false},
		{"unverified_plan", "plus", "primary", "allowed", true, 604800, false},
		{"wrong_window", "pro", "secondary", "allowed", true, 604800, false},
		{"wrong_duration", "pro", "primary", "allowed", true, 18000, false},
		{"still_limited", "pro", "primary", "rate-limited", true, 604800, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, _, snapshot := publicationFixture(t)
			var b resource.Binding
			for _, r := range snapshot.Resources {
				if r.Kind == "credential" && r.ParentID == "" {
					b = resource.Binding{Scope: snapshot.Version, Targets: []resource.Target{r.Target}}
					break
				}
			}
			version := strings.Repeat("a", 64)
			handled, err := c.ObserveCodexQuotaRejection(b, "synthetic", version, now, resource.CodexQuotaRejection{
				Window: "primary", WindowSeconds: 604800,
				ObservedAtMS: now.Add(-48 * time.Hour).UnixMilli(),
				ResetAtMS:    now.Add(-time.Hour).UnixMilli(),
			})
			if err != nil || !handled || c.AdmitInference(&b, "gpt-6.2-sol") == nil {
				t.Fatalf("setup did not publish the quota pause: handled=%v err=%v", handled, err)
			}
			obs := resource.QuotaObservation{
				Binding: b, SourceVersion: version, ProtocolVersion: 1, Protocol: "codex-oauth-wham",
				AccountProvenance: "selected_oauth_account", TimestampProvenance: "upstream_http_date", QueryStatus: "success",
				ObservedAtMS: now.UnixMilli(), PlanType: tc.plan, WindowInventoryComplete: tc.inventoryComplete,
				Windows: []resource.QuotaWindow{{
					Name: tc.window, LimitWindowSeconds: tc.duration, SourceStatus: tc.status,
					ResetAt: now.Add(144 * time.Hour).Format(time.RFC3339), CodexUsage: resource.CodexWindowUsageBelowLimit,
				}},
			}
			cleared, err := c.RecheckCodexQuota("synthetic", time.Now(), obs)
			if err != nil || (len(cleared) == 1) != tc.recover || (c.AdmitInference(&b, "gpt-6.2-sol") == nil) != tc.recover {
				t.Fatalf("recovery: cleared=%v err=%v, want admission %v", cleared, err, tc.recover)
			}
		})
	}
}
