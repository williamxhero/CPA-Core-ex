package credentialquota

import (
	"fmt"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
	"testing"
	"time"
)

func TestSingleWeeklyQuotaCorroboration(t *testing.T) {
	for _, plan := range []string{"prolite", "pro", "plus"} {
		t.Run(plan, func(t *testing.T) { testPersonalWeeklyQuota(t, plan) })
	}
}

func testPersonalWeeklyQuota(t *testing.T, plan string) {
	reset := time.Now().Add(121 * time.Hour).Unix()
	for _, tc := range []struct {
		name, additional, credits string
		depleted                  bool
	}{
		{"exhausted", `,"additional_rate_limits":null`, `"has_credits":false,"unlimited":false,"balance":"0"`, true},
		{"paid", `,"additional_rate_limits":null`, `"has_credits":true,"unlimited":false,"balance":"1","overage_limit_reached":false`, false},
		{"missing scope", "", `"has_credits":false,"unlimited":false,"balance":"0"`, false},
		{"missing wallet flags", `,"additional_rate_limits":null`, `"balance":"0"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := fmt.Sprintf(`{"plan_type":%q,"rate_limit":{"allowed":false,"limit_reached":true,"primary_window":{"used_percent":100,"limit_window_seconds":604800,"reset_at":%d},"secondary_window":null}%s,"credits":{%s}}`, plan, reset, tc.additional, tc.credits)
			obs := codexUsageWindows(resource.QuotaObservation{QueryStatus: "success", Protocol: "codex-oauth-wham", AccountProvenance: "selected_oauth_account"}, []byte(data))
			if obs.StandardOnlyNoCredits != tc.depleted || obs.Complete != (tc.additional != "") || obs.RecoveryEligible {
				t.Fatalf("complete=%v, depleted=%v", obs.Complete, obs.StandardOnlyNoCredits)
			}
		})
	}
}
