package api

// fork-requirement: CORE-04

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/pluginhost"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func qwenHTTPPluginConfigs(t *testing.T, f *inventoryHarness) map[string]map[string]any {
	t.Helper()
	var configs map[string]map[string]any
	if err := json.Unmarshal(f.request("config/plugins/configs", http.StatusOK), &configs); err != nil {
		t.Fatal(err)
	}
	return configs
}

// Inject only the external quota producer. Inventory, HTTP authorization,
// source selection and the cache receipt fence remain production code.
type qwenHTTPQuotaProducer struct {
	pluginapi.QuotaProvider
	response pluginapi.QuotaFetchResponse
	err      error
}

func (p *qwenHTTPQuotaProducer) Identifier() string { return "qwen" }
func (p *qwenHTTPQuotaProducer) FetchQuota(context.Context, pluginapi.QuotaFetchRequest) (pluginapi.QuotaFetchResponse, error) {
	return p.response, p.err
}

// qwenHTTPConfiguredSource enrolls the fixture's current Qwen generations and
// installs the synthetic producer. Everything else stays production code.
func qwenHTTPConfiguredSource(t *testing.T, f *inventoryHarness, cache string, producer *qwenHTTPQuotaProducer) resource.QuotaSource {
	t.Helper()
	configs := qwenHTTPPluginConfigs(t, f)
	qwen := configs["cpa-credential-qwen"]
	qwen["quota-source"] = "command"
	qwen["command"] = "synthetic-helper.exe"
	qwen["command-args"] = []string{"--source", "coding-plan", "--protocol", "qwen-coding-plan-v1", "--bl-path", "synthetic-bl.cmd", "--cache-file", cache}
	qwenHTTPPutPluginConfigs(t, f, configs)
	before := qwenHTTPSourceForIndex(t, f, "")
	var enrollments []map[string]any
	for _, target := range before.Targets {
		enrollments = append(enrollments, map[string]any{"resource-id": target.ResourceID, "identity-version": target.IdentityVersion, "credential-version": target.CredentialVersion, "config-version": target.ConfigVersion, "membership-version": target.MembershipVersion})
	}
	configs = qwenHTTPPluginConfigs(t, f)
	configs["cpa-credential-qwen"]["quota-resource-bindings"] = enrollments
	qwenHTTPPutPluginConfigs(t, f, configs)
	host := pluginhost.New()
	host.SetAuthManager(f.manager)
	t.Cleanup(host.ShutdownAll)
	host.RegisterPluginForTest("cpa-credential-qwen", pluginapi.Plugin{Capabilities: pluginapi.Capabilities{AuthProvider: identityHostProvider{family: "qwen"}, QuotaProvider: producer}})
	f.handler.SetPluginHost(host)
	return qwenHTTPSourceForIndex(t, f, before.AuthIndex)
}

// qwenHTTPWriteReceipt writes the public v1 attempt receipt verbatim.
func qwenHTTPWriteReceipt(t *testing.T, cache string, fields map[string]any) {
	t.Helper()
	body, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cache+".attempt.json", body, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestQwenCLIHTTPFailedAttemptDiagnosticsStayBound(t *testing.T) {
	f, _ := pluginInventoryFixture(t)
	producer := &qwenHTTPQuotaProducer{err: fmt.Errorf("quota command failed")}
	cache := filepath.Join(t.TempDir(), "quota.json")
	source := qwenHTTPConfiguredSource(t, f, cache, producer)
	now := time.Now().UTC()
	qwenHTTPWriteReceipt(t, cache, map[string]any{"version": 1, "state": "failed", "startedAt": now.Add(-30 * time.Second).Format(time.RFC3339Nano), "completedAt": now.Add(-20 * time.Second).Format(time.RFC3339Nano), "errorCode": "not_logged_in"})
	q := resource.QuotaQuery{Binding: source.Binding, AuthIndex: source.AuthIndex, SourceVersion: source.SourceVersion}
	obs := queryQuota(t, f, q, http.StatusOK)
	if obs.QueryStatus != "auth_error" || obs.ErrorCode != "not_logged_in" || len(obs.Windows) != 0 || obs.Complete || obs.RecoveryEligible || len(obs.ClearedQuotaWindows) != 0 {
		t.Fatalf("fresh failed receipt was not classified as login failure: %+v", obs)
	}
	qwenHTTPWriteReceipt(t, cache, map[string]any{"version": 1, "state": "failed", "startedAt": now.Add(-3 * time.Hour).Format(time.RFC3339Nano), "completedAt": now.Add(-3*time.Hour + time.Second).Format(time.RFC3339Nano), "errorCode": "not_logged_in"})
	if old := queryQuota(t, f, q, http.StatusOK); old.QueryStatus == "auth_error" || old.ErrorCode == "not_logged_in" {
		t.Fatalf("an old failed receipt spoofed login: %+v", old)
	}
	qwenHTTPWriteReceipt(t, cache, map[string]any{"version": 1, "state": "success", "observedAt": now.Format(time.RFC3339Nano), "cacheSHA256": strings.Repeat("0", 64), "errorCode": "not_logged_in"})
	if spoofed := queryQuota(t, f, q, http.StatusOK); spoofed.QueryStatus == "auth_error" || spoofed.ErrorCode == "not_logged_in" {
		t.Fatalf("a success hashed receipt spoofed login: %+v", spoofed)
	}
}

func TestQwenCLIHTTPClassifiesCurrentFailureAndRejectsSpoofing(t *testing.T) {
	for _, tc := range []struct {
		name       string
		errText    string
		receipt    map[string]any
		wantStatus string
		wantCode   string
	}{
		{name: "plugin_not_logged_in", errText: "not_logged_in: synthetic-login-secret", wantStatus: "auth_error", wantCode: "not_logged_in"},
		{name: "plugin_invalid_cache", errText: "invalid_cache: quota cache contains an invalid window", wantStatus: "parse_error", wantCode: "invalid_cache"},
		{name: "plugin_stale_cache", errText: "stale_cache: quota cache exceeds --max-age", wantStatus: "needs_configuration", wantCode: "stale_cache"},
		{name: "plugin_cache_missing", errText: "cache_missing", wantStatus: "needs_configuration", wantCode: "cache_missing"},
		{name: "plugin_invalid_quota", errText: "invalid_quota: coding_plan_helper_reading_incomplete", wantStatus: "parse_error", wantCode: "invalid_quota"},
		{name: "plugin_opaque_error", errText: "quota command failed: synthetic-login-secret", wantStatus: "network_error", wantCode: "qwen_cli_quota_failed"},
		{name: "receipt_timeout", errText: "quota command failed", receipt: map[string]any{"errorCode": "timeout"}, wantStatus: "network_error", wantCode: "timeout"},
		{name: "receipt_invalid_quota", errText: "quota command failed", receipt: map[string]any{"errorCode": "invalid_quota"}, wantStatus: "parse_error", wantCode: "invalid_quota"},
		{name: "receipt_not_in_enum", errText: "quota command failed", receipt: map[string]any{"errorCode": "injected_code"}, wantStatus: "network_error", wantCode: "qwen_cli_quota_failed"},
		{name: "receipt_reversed_order", errText: "quota command failed", receipt: map[string]any{"reversed": true, "errorCode": "not_logged_in"}, wantStatus: "network_error", wantCode: "qwen_cli_quota_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := pluginInventoryFixture(t)
			cache := filepath.Join(t.TempDir(), "quota.json")
			source := qwenHTTPConfiguredSource(t, f, cache, &qwenHTTPQuotaProducer{err: fmt.Errorf("%s", tc.errText)})
			now := time.Now().UTC()
			if tc.receipt != nil {
				started, completed := now.Add(-30*time.Second), now.Add(-20*time.Second)
				if reversed, _ := tc.receipt["reversed"].(bool); reversed {
					started, completed = completed, started
				}
				fields := map[string]any{"version": 1, "state": "failed", "startedAt": started.Format(time.RFC3339Nano), "completedAt": completed.Format(time.RFC3339Nano)}
				fields["errorCode"] = tc.receipt["errorCode"]
				qwenHTTPWriteReceipt(t, cache, fields)
			}
			obs := queryQuota(t, f, resource.QuotaQuery{Binding: source.Binding, AuthIndex: source.AuthIndex, SourceVersion: source.SourceVersion}, http.StatusOK)
			if obs.QueryStatus != tc.wantStatus || obs.ErrorCode != tc.wantCode || len(obs.Windows) != 0 || obs.Complete || obs.RecoveryEligible || len(obs.ClearedQuotaWindows) != 0 {
				t.Fatalf("failure diagnostics = %s/%s, want %s/%s: %+v", obs.QueryStatus, obs.ErrorCode, tc.wantStatus, tc.wantCode, obs)
			}
			if body := fmt.Sprintf("%+v", obs); strings.Contains(body, "synthetic-login-secret") {
				t.Fatalf("sanitized helper text leaked: %s", body)
			}
		})
	}
}

func TestQwenCLIHTTPStaleObservationsAreDistinguishableWithoutFabricatedSuccess(t *testing.T) {
	f, _ := pluginInventoryFixture(t)
	cache := filepath.Join(t.TempDir(), "quota.json")
	now := time.Now().UTC()
	observed := now.Add(-6 * time.Minute)
	reset := now.Add(time.Hour).Format(time.RFC3339Nano)
	body := []byte(fmt.Sprintf(`{"protocol":"qwen-coding-plan-v1","product":"coding-plan","queryStatus":"success","observedAt":%q,"windows":[{"window":"5h","used":"20","total":"100","resetTime":%q},{"window":"week","used":"30","total":"100","resetTime":%q},{"window":"billing_month","used":"40","total":"100","resetTime":%q}]}`, observed.Format(time.RFC3339Nano), reset, reset, reset))
	if err := os.WriteFile(cache, body, 0600); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(body)
	qwenHTTPWriteReceipt(t, cache, map[string]any{"version": 1, "state": "success", "observedAt": observed.Format(time.RFC3339Nano), "cacheSHA256": hex.EncodeToString(hash[:])})
	producer := &qwenHTTPQuotaProducer{response: pluginapi.QuotaFetchResponse{ObservedAtMS: observed.UnixMilli(), Protocol: "qwen-coding-plan-v1", AccountProvenance: "configured_cli_profile", TimestampProvenance: "local_cli_acquisition_time", Groups: []pluginapi.QuotaGroup{{Buckets: []pluginapi.QuotaBucket{{Window: "5h", RemainingFraction: .8, ResetTime: reset}, {Window: "week", RemainingFraction: .7, ResetTime: reset}, {Window: "billing_month", RemainingFraction: .6, ResetTime: reset}}}}}}
	source := qwenHTTPConfiguredSource(t, f, cache, producer)
	q := resource.QuotaQuery{Binding: source.Binding, AuthIndex: source.AuthIndex, SourceVersion: source.SourceVersion}
	if stale := queryQuota(t, f, q, http.StatusOK); stale.QueryStatus != "needs_configuration" || stale.ErrorCode != "stale_cache" || len(stale.Windows) != 0 || stale.Complete || stale.RecoveryEligible {
		t.Fatalf("stale three-window cache was not distinguishable: %+v", stale)
	}
	// The monthly-only reader keeps its wider 45m compatibility window.
	monthlyObserved := now.Add(-20 * time.Minute)
	monthly := []byte(fmt.Sprintf(`{"source":"bl","observedAt":%q,"windows":[{"window":"1month","usedPercent":10,"resetTime":%q}]}`, monthlyObserved.Format(time.RFC3339Nano), reset))
	if err := os.WriteFile(cache, monthly, 0600); err != nil {
		t.Fatal(err)
	}
	producer.response = pluginapi.QuotaFetchResponse{ObservedAtMS: monthlyObserved.UnixMilli(), Protocol: "qwen-coding-plan-v1", AccountProvenance: "configured_cli_profile", TimestampProvenance: "local_cli_acquisition_time", Groups: []pluginapi.QuotaGroup{{Buckets: []pluginapi.QuotaBucket{{Window: "billing_month", RemainingFraction: .9, ResetTime: reset}}}}}
	monthlyObs := queryQuota(t, f, q, http.StatusOK)
	if monthlyObs.QueryStatus != "success" || monthlyObs.Complete || monthlyObs.RecoveryEligible || len(monthlyObs.Windows) != 1 || monthlyObs.Windows[0].Name != "monthly" {
		t.Fatalf("monthly-only compatibility changed: %+v", monthlyObs)
	}
}

func TestQwenCLIHTTPRejectsPositiveRoundingOfExhaustedCache(t *testing.T) {
	f, _ := pluginInventoryFixture(t)
	host := pluginhost.New()
	producer := &qwenHTTPQuotaProducer{}
	host.SetAuthManager(f.manager)
	t.Cleanup(host.ShutdownAll)
	cache := filepath.Join(t.TempDir(), "quota.json")
	observed := time.Now().UTC().Add(-time.Second)
	reset := time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)
	cacheBody := []byte(fmt.Sprintf(`{"protocol":"qwen-coding-plan-v1","product":"coding-plan","queryStatus":"success","observedAt":%q,"windows":[{"window":"5h","used":"100","total":"100","resetTime":%q},{"window":"week","used":"30","total":"100","resetTime":%q},{"window":"billing_month","used":"40","total":"100","resetTime":%q}]}`, observed.Format(time.RFC3339Nano), reset, reset, reset))
	if err := os.WriteFile(cache, cacheBody, 0600); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(cacheBody)
	receipt, err := json.Marshal(map[string]any{"version": 1, "state": "success", "observedAt": observed.Format(time.RFC3339Nano), "cacheSHA256": hex.EncodeToString(hash[:])})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cache+".attempt.json", receipt, 0600); err != nil {
		t.Fatal(err)
	}
	producer.response = pluginapi.QuotaFetchResponse{ObservedAtMS: observed.UnixMilli(), Protocol: "qwen-coding-plan-v1", AccountProvenance: "configured_cli_profile", TimestampProvenance: "local_cli_acquisition_time", Groups: []pluginapi.QuotaGroup{{Buckets: []pluginapi.QuotaBucket{{Window: "5h", RemainingFraction: 0, ResetTime: reset}, {Window: "week", RemainingFraction: .7, ResetTime: reset}, {Window: "billing_month", RemainingFraction: .6, ResetTime: reset}}}}}
	configs := qwenHTTPPluginConfigs(t, f)
	qwen := configs["cpa-credential-qwen"]
	qwen["quota-source"] = "command"
	qwen["command"] = "synthetic-helper.exe"
	qwen["command-args"] = []string{"--source", "coding-plan", "--protocol", "qwen-coding-plan-v1", "--bl-path", "synthetic-bl.cmd", "--cache-file", cache}
	qwenHTTPPutPluginConfigs(t, f, configs)
	before := qwenHTTPSourceForIndex(t, f, "")
	var enrollments []map[string]any
	for _, target := range before.Targets {
		enrollments = append(enrollments, map[string]any{"resource-id": target.ResourceID, "identity-version": target.IdentityVersion, "credential-version": target.CredentialVersion, "config-version": target.ConfigVersion, "membership-version": target.MembershipVersion})
	}
	configs = qwenHTTPPluginConfigs(t, f)
	configs["cpa-credential-qwen"]["quota-resource-bindings"] = enrollments
	qwenHTTPPutPluginConfigs(t, f, configs)
	host.RegisterPluginForTest("cpa-credential-qwen", pluginapi.Plugin{Capabilities: pluginapi.Capabilities{AuthProvider: identityHostProvider{family: "qwen"}, QuotaProvider: producer}})
	f.handler.SetPluginHost(host)
	source := qwenHTTPSourceForIndex(t, f, before.AuthIndex)
	response, handled, fetchErr := host.FetchQuotaByPlugin(context.Background(), "cpa-credential-qwen", pluginapi.QuotaFetchRequest{AuthIndex: source.AuthIndex, Provider: "qwen"})
	if !handled || fetchErr != nil || response.Protocol != "qwen-coding-plan-v1" {
		t.Fatalf("synthetic quota producer was not invoked: handled=%v err=%v response=%+v", handled, fetchErr, response)
	}
	q := resource.QuotaQuery{Binding: source.Binding, AuthIndex: source.AuthIndex, SourceVersion: source.SourceVersion}
	obs := queryQuota(t, f, q, http.StatusOK)
	if obs.QueryStatus != "success" || obs.RecoveryEligible || len(obs.Windows) != 3 || obs.Windows[0].RemainingFraction != 0 {
		t.Fatalf("original exhausted cache was not preserved: %+v", obs)
	}
	producer.response.Groups[0].Buckets[0].RemainingFraction = 5e-16
	obs = queryQuota(t, f, q, http.StatusOK)
	if obs.QueryStatus == "success" || obs.RecoveryEligible || obs.Complete {
		t.Fatalf("rounded positive balance bypassed the exact exhausted cache: %+v", obs)
	}
}

func qwenHTTPPutPluginConfigs(t *testing.T, f *inventoryHarness, configs map[string]map[string]any) {
	t.Helper()
	body, err := json.Marshal(configs)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPut, "/v8/management/config/plugins/configs", strings.NewReader(string(body)))
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("Authorization", "Bearer test-password")
	rec := httptest.NewRecorder()
	f.server.engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("plugin config save returned %d: %s", rec.Code, rec.Body.String())
	}
	if err := f.handler.ReconcileResourceInventory(); err != nil {
		t.Fatal(err)
	}
	f.handler.SetConfig(resourceSaveConfig(t, f))
}

func qwenHTTPSourceForIndex(t *testing.T, f *inventoryHarness, authIndex string) resource.QuotaSource {
	t.Helper()
	var view struct {
		Sources []resource.QuotaSource `json:"sources"`
	}
	if err := json.Unmarshal(f.request("credential-quota/sources", http.StatusOK), &view); err != nil {
		t.Fatal(err)
	}
	for _, source := range view.Sources {
		if source.Protocol == "qwen-coding-plan-cli" && (authIndex == "" || source.AuthIndex == authIndex) {
			return source
		}
	}
	t.Fatal("configured Qwen resource missing from the source inventory")
	return resource.QuotaSource{}
}

func TestQwenCLIHTTPEnrollmentPreservesCurrentCredentialGenerations(t *testing.T) {
	f, _ := pluginInventoryFixture(t)
	configs := qwenHTTPPluginConfigs(t, f)
	qwen := configs["cpa-credential-qwen"]
	qwen["quota-source"] = "command"
	qwen["command"] = "synthetic-helper.exe"
	qwen["command-args"] = []string{"--source", "coding-plan", "--protocol", "qwen-coding-plan-v1", "--bl-path", "synthetic-bl.cmd", "--cache-file", "synthetic-cache.json"}
	qwenHTTPPutPluginConfigs(t, f, configs)
	before := qwenHTTPSourceForIndex(t, f, "")
	if before.State != "needs_configuration" || len(before.Targets) == 0 {
		t.Fatalf("unenrolled Qwen source must remain unavailable: %+v", before)
	}
	var enrollments []map[string]any
	for _, target := range before.Targets {
		enrollments = append(enrollments, map[string]any{
			"resource-id":        target.ResourceID,
			"identity-version":   target.IdentityVersion,
			"credential-version": target.CredentialVersion,
			"config-version":     target.ConfigVersion,
			"membership-version": target.MembershipVersion,
		})
	}
	configs = qwenHTTPPluginConfigs(t, f)
	configs["cpa-credential-qwen"]["quota-resource-bindings"] = enrollments
	qwenHTTPPutPluginConfigs(t, f, configs)
	after := qwenHTTPSourceForIndex(t, f, before.AuthIndex)
	if !reflect.DeepEqual(before.Targets, after.Targets) {
		t.Fatalf("enrollment invalidated the credential generations it enrolls: before=%+v after=%+v", before.Targets, after.Targets)
	}
	if after.State != "ready" || after.AccountProvenance != "configured_cli_profile" || before.SourceVersion == after.SourceVersion {
		t.Fatalf("exact enrollment did not produce a new configured source revision: %+v", after)
	}
	// The production file store adds disabled:false on the first successful
	// inference save. This default materialization must not revoke enrollment;
	// a real manual disable must still rotate the configuration generation.
	authPath := filepath.Join(f.authDir, after.SourceID)
	raw, err := os.ReadFile(authPath)
	if err != nil {
		t.Fatal(err)
	}
	var authFile map[string]any
	if err := json.Unmarshal(raw, &authFile); err != nil {
		t.Fatal(err)
	}
	if _, present := authFile["disabled"]; present {
		t.Fatal("fixture must start with the implicit enabled default")
	}
	for _, disabled := range []bool{false, true} {
		authFile["disabled"] = disabled
		body, err := json.Marshal(authFile)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(authPath, body, 0600); err != nil {
			t.Fatal(err)
		}
		if err := f.watcher.ReconcileResourceInventory(); err != nil {
			t.Fatal(err)
		}
		current := qwenHTTPSourceForIndex(t, f, after.AuthIndex)
		if !disabled {
			if !reflect.DeepEqual(after.Targets, current.Targets) || after.SourceVersion != current.SourceVersion || current.State != "ready" {
				t.Fatalf("materializing disabled:false revoked current enrollment: before=%+v after=%+v", after, current)
			}
		} else if reflect.DeepEqual(after.Targets, current.Targets) || current.State == "ready" {
			t.Fatalf("manual disable escaped target-generation fence: %+v", current)
		}
	}
}

// TestQwenCLIHTTPDerivativeCacheErrorDefersToFreshFailedReceipt keeps the
// deployed --cache-only reader honest. When the local snapshot is unusable the
// plugin can only report a derivative cache code, but the producer's own fresh
// failed receipt explains why no current data exists, so a login failure is not
// masked by an old/missing/stale cache. A receipt that is absent, old, running
// or malformed must still leave the real cache error in place, and a direct
// plugin transport/auth answer keeps priority over the receipt.
func TestQwenCLIHTTPDerivativeCacheErrorDefersToFreshFailedReceipt(t *testing.T) {
	fresh := func(now time.Time, state, code string, startedOffset, completedOffset time.Duration) map[string]any {
		return map[string]any{"version": 1, "state": state, "startedAt": now.Add(startedOffset).Format(time.RFC3339Nano), "completedAt": now.Add(completedOffset).Format(time.RFC3339Nano), "errorCode": code}
	}
	for _, tc := range []struct {
		name       string
		errText    string
		receipt    func(now time.Time) (map[string]any, string)
		wantStatus string
		wantCode   string
	}{
		{name: "invalid_cache_with_fresh_login_failure", errText: "invalid_cache: quota cache contains an invalid window", receipt: func(now time.Time) (map[string]any, string) {
			return fresh(now, "failed", "not_logged_in", -30*time.Second, -20*time.Second), ""
		}, wantStatus: "auth_error", wantCode: "not_logged_in"},
		{name: "stale_cache_with_fresh_login_failure", errText: "stale_cache: quota cache exceeds --max-age", receipt: func(now time.Time) (map[string]any, string) {
			return fresh(now, "failed", "not_logged_in", -30*time.Second, -20*time.Second), ""
		}, wantStatus: "auth_error", wantCode: "not_logged_in"},
		{name: "cache_missing_with_fresh_login_failure", errText: "cache_missing", receipt: func(now time.Time) (map[string]any, string) {
			return fresh(now, "failed", "not_logged_in", -30*time.Second, -20*time.Second), ""
		}, wantStatus: "auth_error", wantCode: "not_logged_in"},
		{name: "invalid_cache_with_fresh_timeout_receipt", errText: "invalid_cache: quota cache contains an invalid window", receipt: func(now time.Time) (map[string]any, string) {
			return fresh(now, "failed", "timeout", -30*time.Second, -20*time.Second), ""
		}, wantStatus: "network_error", wantCode: "timeout"},
		{name: "invalid_cache_without_receipt", errText: "invalid_cache: quota cache contains an invalid window", wantStatus: "parse_error", wantCode: "invalid_cache"},
		{name: "stale_cache_without_receipt", errText: "stale_cache: quota cache exceeds --max-age", wantStatus: "needs_configuration", wantCode: "stale_cache"},
		{name: "invalid_cache_with_old_login_receipt", errText: "invalid_cache: quota cache contains an invalid window", receipt: func(now time.Time) (map[string]any, string) {
			return fresh(now, "failed", "not_logged_in", -3*time.Hour, -3*time.Hour+time.Second), ""
		}, wantStatus: "parse_error", wantCode: "invalid_cache"},
		{name: "stale_cache_with_running_receipt", errText: "stale_cache: quota cache exceeds --max-age", receipt: func(now time.Time) (map[string]any, string) {
			return fresh(now, "running", "not_logged_in", -30*time.Second, -20*time.Second), ""
		}, wantStatus: "needs_configuration", wantCode: "stale_cache"},
		{name: "cache_missing_with_malformed_receipt", errText: "cache_missing", receipt: func(time.Time) (map[string]any, string) {
			return nil, "{not-json"
		}, wantStatus: "needs_configuration", wantCode: "cache_missing"},
		{name: "direct_plugin_auth_outranks_receipt", errText: "not_logged_in: synthetic-login-secret", receipt: func(now time.Time) (map[string]any, string) {
			return fresh(now, "failed", "timeout", -30*time.Second, -20*time.Second), ""
		}, wantStatus: "auth_error", wantCode: "not_logged_in"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := pluginInventoryFixture(t)
			cache := filepath.Join(t.TempDir(), "quota.json")
			source := qwenHTTPConfiguredSource(t, f, cache, &qwenHTTPQuotaProducer{err: fmt.Errorf("%s", tc.errText)})
			if tc.receipt != nil {
				fields, raw := tc.receipt(time.Now().UTC())
				if raw != "" {
					if err := os.WriteFile(cache+".attempt.json", []byte(raw), 0600); err != nil {
						t.Fatal(err)
					}
				} else {
					qwenHTTPWriteReceipt(t, cache, fields)
				}
			}
			obs := queryQuota(t, f, resource.QuotaQuery{Binding: source.Binding, AuthIndex: source.AuthIndex, SourceVersion: source.SourceVersion}, http.StatusOK)
			if obs.QueryStatus != tc.wantStatus || obs.ErrorCode != tc.wantCode || len(obs.Windows) != 0 || obs.Complete || obs.RecoveryEligible || len(obs.ClearedQuotaWindows) != 0 {
				t.Fatalf("derivative cache diagnostics = %s/%s, want %s/%s: %+v", obs.QueryStatus, obs.ErrorCode, tc.wantStatus, tc.wantCode, obs)
			}
			if body := fmt.Sprintf("%+v", obs); strings.Contains(body, "synthetic-login-secret") {
				t.Fatalf("sanitized helper text leaked: %s", body)
			}
		})
	}
}
