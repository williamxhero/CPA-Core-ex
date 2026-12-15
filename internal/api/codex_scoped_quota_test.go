package api

// fork-requirement: CORE-05

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/pluginhost"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	runtimeexecutor "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers/openai"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
)

type scopedQuotaTransport struct{ rt http.RoundTripper }

func (p scopedQuotaTransport) RoundTripperFor(*coreauth.Auth) http.RoundTripper { return p.rt }

func TestScopedCodexQuotaInferenceAndRecovery(t *testing.T) {
	testNativeQuotaInferenceAndRecovery(t, false, false, "")
}

func TestWholeCodexQuotaInferenceAndRecovery(t *testing.T) {
	for _, scheduling := range []string{"off", "enforce"} {
		t.Run(scheduling, func(t *testing.T) {
			testNativeQuotaInferenceAndRecovery(t, true, false, scheduling)
		})
	}
}

func TestManagerLegacyCodexQuotaObserverKeepsUnconfirmedCooldown(t *testing.T) {
	const model = "gpt-5.4"
	var observed atomic.Int32
	upstream, network := quotaTLS(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/backend-api/codex/responses" {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(500)
			return
		}
		date := time.Now().UTC().Truncate(time.Second)
		reset := date.Add(120 * time.Hour).Unix()
		w.Header().Set("Date", date.Format(http.TimeFormat))
		w.Header().Set("X-Codex-Active-Limit", "codex")
		w.Header().Set("X-Codex-Secondary-Used-Percent", "100")
		w.Header().Set("X-Codex-Secondary-Window-Minutes", "10080")
		w.Header().Set("X-Codex-Secondary-Reset-At", fmt.Sprint(reset))
		w.WriteHeader(429)
		fmt.Fprintf(w, `{"error":{"type":"usage_limit_reached","limit_window_minutes":10080,"resets_at":%d}}`, reset)
	}))
	f := quotaOAuthFixture(t, network)
	f.manager.SetConfig(f.server.cfg)
	f.manager.SetCodexQuotaRejectionObserver(func(context.Context, *coreauth.Auth, time.Time, resource.CodexQuotaRejection) bool {
		observed.Add(1)
		return false
	})
	f.manager.RegisterExecutor(runtimeexecutor.NewCodexExecutor(f.server.cfg))
	rt := upstream.Client().Transport.(*http.Transport).Clone()
	rt.Proxy, rt.DialContext = nil, network.DialContext
	t.Cleanup(rt.CloseIdleConnections)
	f.manager.SetRoundTripperProvider(scopedQuotaTransport{rt})
	a, ok := f.manager.GetByID("codex.json")
	if !ok || a.ResourceIdentity == nil {
		t.Fatal("no bound OAuth fixture")
	}
	a.Disabled, a.Status = false, coreauth.StatusActive
	if _, err := f.manager.Update(coreauth.WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(a.ID) })
	h := openai.NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&f.server.cfg.SDKConfig, f.manager))
	f.server.engine.POST("/v1/responses", h.Responses)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","input":[]}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	f.server.engine.ServeHTTP(w, req)
	if w.Code != 429 || observed.Load() != 1 {
		t.Fatalf("legacy observer calls=%d status=%d body=%s", observed.Load(), w.Code, w.Body.String())
	}
	updated, _ := f.manager.GetByID(a.ID)
	if updated.Quota.Reason != "credential_quota" || time.Until(updated.Quota.NextRecoverAt) < 100*time.Hour {
		t.Fatalf("legacy false lost its credential reset cooldown: %+v", updated.Quota)
	}
}

func TestScopedCodexQuotaRecoveryAfterNativeRenewal(t *testing.T) {
	testNativeQuotaInferenceAndRecovery(t, false, true, "")
}

func TestCodexWeeklyEarlyResetReleasesLegacyCooldown(t *testing.T) {
	const model = "gpt-6.3-astra"
	var sends, reads atomic.Int32
	upstream, network := quotaTLS(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		date := time.Now().UTC().Truncate(time.Second)
		switch r.URL.Path {
		case "/backend-api/wham/usage":
			if reads.Add(1) == 1 {
				w.WriteHeader(502)
				return
			}
			w.Header().Set("Date", date.Add(2*time.Second).Format(http.TimeFormat))
			fmt.Fprintf(w, `{"plan_type":"pro","rate_limit":{"allowed":true,"limit_reached":false,"primary_window":{"used_percent":0,"reset_at":%d,"limit_window_seconds":604800},"secondary_window":null},"additional_rate_limits":null}`, date.Add(168*time.Hour).Unix())
		case "/backend-api/codex/responses":
			if sends.Add(1) == 1 {
				reset := date.Add(110 * time.Hour).Unix()
				w.Header().Set("X-Codex-Active-Limit", "premium")
				w.Header().Set("X-Codex-Primary-Used-Percent", "100")
				w.Header().Set("X-Codex-Primary-Window-Minutes", "10080")
				w.Header().Set("X-Codex-Primary-Reset-At", fmt.Sprint(reset+1))
				w.WriteHeader(429)
				fmt.Fprintf(w, `{"error":{"type":"usage_limit_reached","plan_type":"pro","limit_window_minutes":10080,"resets_at":%d,"resets_in_seconds":396000}}`, reset)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"object\":\"response\",\"model\":%q,\"status\":\"completed\",\"output\":[]}}\n\n", model)
		default:
			t.Errorf("unexpected upstream path %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	f := quotaOAuthFixture(t, network)
	f.manager.SetConfig(f.server.cfg)
	f.manager.RegisterExecutor(runtimeexecutor.NewCodexExecutor(f.server.cfg))
	rt := upstream.Client().Transport.(*http.Transport).Clone()
	rt.Proxy, rt.DialContext = nil, network.DialContext
	t.Cleanup(rt.CloseIdleConnections)
	f.manager.SetRoundTripperProvider(scopedQuotaTransport{rt})
	a, _ := f.manager.GetByID("codex.json")
	a.Disabled, a.Status = false, coreauth.StatusActive
	if _, err := f.manager.Update(coreauth.WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: model}, {ID: "gpt-6.2-sol"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(a.ID) })
	h := openai.NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&f.server.cfg.SDKConfig, f.manager))
	f.server.engine.POST("/v1/responses", h.Responses)
	send := func() int {
		req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(fmt.Sprintf(`{"model":%q,"input":[]}`, model)))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		f.server.engine.ServeHTTP(w, req)
		return w.Code
	}
	if code := send(); code != 429 || sends.Load() != 1 {
		t.Fatalf("first request HTTP %d, sends %d", code, sends.Load())
	}
	paused, _ := f.manager.GetByID(a.ID)
	if !paused.Unavailable || paused.Quota.Reason != "credential_quota" || time.Until(paused.NextRetryAfter) < 100*time.Hour {
		t.Fatalf("missing long credential cooldown: %+v", paused.Quota)
	}
	var view struct {
		QuotaRechecks []struct {
			AuthIndex string `json:"auth_index"`
		} `json:"quotaRechecks"`
	}
	if err := json.Unmarshal(f.request("inference-gates", 200), &view); err != nil || len(view.QuotaRechecks) != 1 || view.QuotaRechecks[0].AuthIndex != paused.Index {
		t.Fatalf("missing runtime recheck: %+v %v", view, err)
	}
	s := quotaSourceFor(t, f, "codex-oauth-wham")
	q := resource.QuotaQuery{Binding: s.Binding, AuthIndex: s.AuthIndex, SourceVersion: s.SourceVersion}
	if failed := queryQuota(t, f, q, 200); failed.QueryStatus != "network_error" {
		t.Fatalf("failure status: %s", failed.QueryStatus)
	}
	if live, _ := f.manager.GetByID(a.ID); !live.Unavailable {
		t.Fatal("failed read released quota")
	}
	obs := queryQuota(t, f, q, 200)
	live, _ := f.manager.GetByID(a.ID)
	if !obs.RecoveryEligible || live.Unavailable || live.Quota.Exceeded || !live.NextRetryAfter.IsZero() || live.Status != coreauth.StatusActive {
		t.Fatalf("verified weekly reset did not release credential: eligible=%t status=%s quota=%+v", obs.RecoveryEligible, live.Status, live.Quota)
	}
	for key, state := range live.ModelStates {
		if state.Unavailable || state.Quota.Exceeded {
			t.Fatalf("model still restricted: %s", key)
		}
	}
	if code := send(); code != 200 || sends.Load() != 2 {
		t.Fatalf("post-recovery HTTP %d, sends %d", code, sends.Load())
	}
}

func testNativeQuotaInferenceAndRecovery(t *testing.T, whole, renew bool, scheduling string) {
	model, sibling, gateModel := "gpt-5.3-codex-spark", "gpt-5.4", "gpt-5.3-codex-spark"
	if whole {
		model, sibling, gateModel = "gpt-5.4", "gpt-5.4-mini", ""
	}
	var mode atomic.Int32
	var hangingReads atomic.Int32
	hungCanceled := make(chan struct{})
	incompleteServed := make(chan struct{})
	var exchanges atomic.Int32
	var delayConfirmed atomic.Bool
	var delayedRejectionMS atomic.Int64
	pinnedRead := make(chan struct{})
	noFallbackRead := make(chan struct{})
	confirmationStarted := make(chan struct{})
	releaseConfirmation := make(chan struct{})
	var mu sync.Mutex
	sends := map[string]int{}
	rejectionAt := time.Now().UTC().Truncate(time.Second)
	// Model a cached response whose timestamp cannot become fresh across a slow restart.
	staleWHAMAt := rejectionAt.Add(-time.Second)
	reset := rejectionAt.Add(135 * time.Hour).Unix()
	windowWithPercent := func(percent string, seconds int64) string {
		return fmt.Sprintf(`{"used_percent":%s,"reset_at":%d,"limit_window_seconds":%d}`, percent, reset, seconds)
	}
	weeklyWindow := func(percent int, seconds int64) string {
		return windowWithPercent(fmt.Sprint(percent), seconds)
	}
	upstream, quotaNetwork := quotaTLS(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Authorization")
		if renew && r.URL.Path == "/oauth/token" {
			call := exchanges.Add(1)
			grant := "quota-refresh-CANARY"
			if call == 2 {
				grant = "rotated-grant-1-CANARY"
			}
			if err := r.ParseForm(); err != nil || call > 2 || r.Form.Get("refresh_token") != grant {
				t.Error("unexpected OAuth renewal grant")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			fmt.Fprintf(w, `{"access_token":"rotated-A-%d-CANARY","refresh_token":"rotated-grant-%d-CANARY","expires_in":3600}`, call, call)
			return
		}
		if r.URL.Path == "/backend-api/wham/usage" {
			wantKey := "Bearer quota-A-CANARY"
			if count := exchanges.Load(); count > 0 {
				wantKey = fmt.Sprintf("Bearer rotated-A-%d-CANARY", count)
			}
			if key != wantKey || r.Header.Get("Chatgpt-Account-Id") != "acct-A-CANARY" {
				t.Error("query did not address the inference account")
			}
			if whole {
				switch mode.Load() {
				case 5:
					hangingReads.Add(1)
					<-r.Context().Done()
					close(hungCanceled)
				case 17:
					close(pinnedRead)
					<-r.Context().Done()
					return
				case 18:
					close(noFallbackRead)
					<-r.Context().Done()
					return
				case 16:
					// An exhausted standard window with no complete inventory is not proof.
					fmt.Fprintf(w, `{"rate_limit":{"allowed":false,"limit_reached":true,"secondary_window":%s},"additional_rate_limits":[],"credits":{"has_credits":false,"unlimited":false,"balance":"0"}}`, weeklyWindow(100, 604800))
					if mode.Load() == 16 {
						close(incompleteServed)
					}
				case 0, 6, 14, 15:
					if delayConfirmed.Load() {
						close(confirmationStarted)
						select {
						case <-releaseConfirmation:
						case <-r.Context().Done():
							return
						}
					}
					balance, credits := "0", false
					if mode.Load() == 6 {
						balance, credits = "1.25", true
					}
					used := "100"
					switch mode.Load() {
					case 14:
						used = "99.9999999999999999"
					case 15:
						used = "100.0000000000000001"
					}
					fmt.Fprintf(w, `{"rate_limit":{"allowed":false,"limit_reached":true,"primary_window":%s,"secondary_window":%s},"additional_rate_limits":[],"credits":{"has_credits":%t,"unlimited":false,"balance":%q}}`, weeklyWindow(25, 18000), windowWithPercent(used, 604800), credits, balance)
				case 13:
					w.Header().Set("Date", time.Now().Add(time.Second).UTC().Format(http.TimeFormat))
					fmt.Fprintf(w, `{"rate_limit":{"allowed":false,"limit_reached":true,"primary_window":%s,"secondary_window":%s},"Rate_Limit":{"allowed":true,"limit_reached":false,"primary_window":%s,"secondary_window":%s},"additional_rate_limits":[]}`, weeklyWindow(25, 18000), weeklyWindow(100, 604800), weeklyWindow(25, 18000), weeklyWindow(42, 604800))
				case 9, 10, 11, 12:
					w.Header().Set("Date", time.Now().Add(time.Second).UTC().Format(http.TimeFormat))
					plan, amount, overage := "plus", "0.0001", false
					switch mode.Load() {
					case 9:
						amount = "0.0000"
					case 10:
						overage = true
					case 11:
						plan = "business"
					}
					fmt.Fprintf(w, `{"plan_type":%q,"rate_limit":{"allowed":false,"limit_reached":true,"primary_window":%s,"secondary_window":%s},"additional_rate_limits":[],"credits":{"has_credits":true,"unlimited":false,"overage_limit_reached":%t,"balance":%q}}`, plan, weeklyWindow(25, 18000), weeklyWindow(100, 604800), overage, amount)
				case 1:
					w.Header().Set("Date", staleWHAMAt.Format(http.TimeFormat))
					fmt.Fprintf(w, `{"rate_limit":{"allowed":true,"limit_reached":false,"primary_window":%s,"secondary_window":%s},"additional_rate_limits":[]}`, weeklyWindow(25, 18000), weeklyWindow(42, 604800))
				case 2:
					fmt.Fprint(w, `{"unverified":"observation"}`)
				default:
					seconds := int64(604800)
					if mode.Load() == 3 {
						seconds = 86400
					}
					w.Header().Set("Date", time.Now().Add(time.Second).UTC().Format(http.TimeFormat))
					fmt.Fprintf(w, `{"rate_limit":{"allowed":true,"limit_reached":false,"primary_window":%s,"secondary_window":%s},"additional_rate_limits":[]}`, weeklyWindow(25, 18000), weeklyWindow(42, seconds))
				}
				return
			}
			clock := time.Now().Add(time.Second)
			if mode.Load() == 1 {
				clock = staleWHAMAt
			}
			w.Header().Set("Date", clock.UTC().Format(http.TimeFormat))
			base := fmt.Sprintf(`"rate_limit":{"allowed":true,"limit_reached":false,"primary_window":%s,"secondary_window":%s}`, weeklyWindow(12, 18000), weeklyWindow(25, 604800))
			additional := ""
			if mode.Load() != 2 {
				seconds := int64(604800)
				if mode.Load() == 3 {
					seconds = 86400
				}
				used := "25"
				switch mode.Load() {
				case 4:
					used = "99.9999999999999999"
					if renew {
						// Recovery must still work if the display fraction rounds to zero.
						used = "99." + strings.Repeat("9", 400)
					}
				case 14:
					used = "100.0000000000000000"
				case 15:
					used = "100.0000000000000001"
				}
				additional = fmt.Sprintf(`,"additional_rate_limits":[{"limit_name":"GPT-5.3-Codex-Spark","metered_feature":"codex_bengalfox","rate_limit":{"allowed":true,"limit_reached":false,"primary_window":%s,"secondary_window":%s}}]`, weeklyWindow(18, 18000), windowWithPercent(used, seconds))
			}
			fmt.Fprint(w, "{"+base+additional+"}")
			return
		}
		if r.URL.Path != "/backend-api/codex/responses" {
			t.Errorf("unexpected dispatch %s", r.URL.Path)
		}
		raw, _ := io.ReadAll(r.Body)
		var req struct{ Model string }
		_ = json.Unmarshal(raw, &req)
		mu.Lock()
		sends[key+"/"+req.Model]++
		mu.Unlock()
		if req.Model == model && ((key == "Bearer quota-A-CANARY" && (mode.Load() == 0 || mode.Load() >= 5)) ||
			(renew && key == "Bearer rotated-A-2-CANARY" && mode.Load() == 8)) {
			if delayConfirmed.Load() {
				date := time.Now().UTC().Truncate(time.Second)
				delayedRejectionMS.Store(date.UnixMilli())
				w.Header().Set("Date", date.Format(http.TimeFormat))
			} else if renew || mode.Load() == 0 {
				w.Header().Set("Date", rejectionAt.Format(http.TimeFormat))
			}
			limit, header := "codex_bengalfox", "X-Codex-Bengalfox"
			if whole {
				limit, header = "codex", "X-Codex"
			} else {
				w.Header().Set("X-Codex-Bengalfox-Limit-Name", "GPT-5.3-Codex-Spark")
			}
			w.Header().Set("X-Codex-Active-Limit", limit)
			w.Header().Set(header+"-Secondary-Used-Percent", "100")
			w.Header().Set(header+"-Secondary-Window-Minutes", "10080")
			w.Header().Set(header+"-Secondary-Reset-At", fmt.Sprint(reset))
			w.WriteHeader(429)
			if mode.Load() == 7 {
				fmt.Fprint(w, `{"error":{"type":"rate_limit_error"}}`)
			} else {
				fmt.Fprintf(w, `{"error":{"type":"usage_limit_reached","limit_window_minutes":10080,"resets_at":%d}}`, reset)
			}
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"object\":\"response\",\"model\":%q,\"status\":\"completed\",\"output\":[]}}\n\n", req.Model)
	}))
	if renew {
		tr := upstream.Client().Transport.(*http.Transport).Clone()
		tr.Proxy = nil
		tr.TLSClientConfig.ServerName = "chatgpt.com"
		tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address != "auth.openai.com:443" {
				return nil, fmt.Errorf("unexpected OAuth destination: %s", address)
			}
			return quotaNetwork.DialContext(ctx, network, address)
		}
		original := http.DefaultTransport
		http.DefaultTransport = tr
		t.Cleanup(func() { http.DefaultTransport = original; tr.CloseIdleConnections() })
	}
	dir := t.TempDir()
	authDir := filepath.Join(dir, "auth")
	if err := os.MkdirAll(authDir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"A", "B"} {
		extra := ""
		if renew && label == "A" {
			extra = `,"refresh_token":"quota-refresh-CANARY","priority":100`
		}
		if err := os.WriteFile(filepath.Join(authDir, "fixture-"+label+"-CANARY.json"), []byte(fmt.Sprintf(`{"type":"codex","access_token":"quota-%s-CANARY","account_id":"acct-%s-CANARY","disabled":false%s}`, label, label, extra)), 0600); err != nil {
			t.Fatal(err)
		}
	}
	routing := ""
	if scheduling != "" {
		routing = fmt.Sprintf("routing: {retry: {provider-transient-retries: 0}, provider-scheduling: {mode: %s}}\n", scheduling)
		if scheduling == "off" {
			// Funding belongs to enforced scheduling, not the legacy picker.
			routing = "routing: {retry: {provider-transient-retries: 0}, provider-scheduling: {mode: off, allowed-funding: [subscription]}}\n"
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(fmt.Sprintf("server: {port: 0}\nmanagement: {secret-key: test-password}\noauth: {auth-dir: %q}\nresource-catalog: {enabled: true}\n%s", filepath.ToSlash(authDir), routing)), 0600); err != nil {
		t.Fatal(err)
	}
	cooldowns := coreauth.NewFileCooldownStateStore(filepath.Join(dir, "cooldowns"))
	open := func() *inventoryHarness {
		f := newInventoryHarness(t, dir)
		f.handler.SetQuotaNetwork(quotaNetwork)
		f.manager.SetConfig(f.server.cfg)
		if scheduling == "off" {
			// Like the service builder, install a host even without an active scheduler.
			f.manager.SetPluginScheduler(pluginhost.New())
		}
		f.manager.SetRetryConfig(4, time.Second, 0)
		if whole && (mode.Load() == 5 || mode.Load() == 16) {
			f.manager.SetCooldownStateStore(cooldowns)
			if err := f.manager.RestoreCooldownStates(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		f.manager.RegisterExecutor(runtimeexecutor.NewCodexExecutor(f.server.cfg))
		rt := upstream.Client().Transport.(*http.Transport).Clone()
		rt.Proxy = nil
		rt.DialContext = quotaNetwork.DialContext
		f.manager.SetRoundTripperProvider(scopedQuotaTransport{rt})
		for _, a := range f.manager.List() {
			// Explicit priority ensures A is selected before B every time A is available.
			if !renew && a.Metadata["access_token"] == "quota-A-CANARY" {
				a.Attributes["priority"] = "100"
				if _, err := f.manager.Update(coreauth.WithSkipPersist(t.Context()), a); err != nil {
					t.Fatal(err)
				}
			}
			registry.GetGlobalRegistry().RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: model}, {ID: sibling}})
		}
		h := openai.NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&f.server.cfg.SDKConfig, f.manager))
		f.server.engine.POST("/v1/responses", h.Responses)
		if whole {
			manager := f.manager
			f.server.engine.POST("/fixture/pinned", func(c *gin.Context) {
				for _, a := range manager.List() {
					if a.Metadata["access_token"] != "quota-A-CANARY" {
						continue
					}
					ctx := handlers.WithPinnedAuthID(c.Request.Context(), a.ID)
					resp, _, failure := h.ExecuteWithAuthManager(ctx, h.HandlerType(), model, []byte(fmt.Sprintf(`{"model":%q,"input":[]}`, model)), "")
					if failure != nil {
						c.Status(failure.StatusCode)
					} else {
						c.Data(http.StatusOK, "application/json", resp)
					}
					return
				}
				c.Status(http.StatusInternalServerError)
			})
		}
		return f
	}
	infer := func(f *inventoryHarness, requested string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(fmt.Sprintf(`{"model":%q,"input":[]}`, requested)))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		f.server.engine.ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatalf("%s inference status=%d body=%s", requested, w.Code, w.Body.String())
		}
	}
	expect := func(a, b, other int) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if sends["Bearer quota-A-CANARY/"+model] != a || sends["Bearer quota-B-CANARY/"+model] != b || sends["Bearer quota-A-CANARY/"+sibling] != other {
			t.Fatalf("unexpected inference dispatches: %v", sends)
		}
	}
	var resetID string
	readGate := func(f *inventoryHarness, want int) resource.Gate {
		t.Helper()
		raw := f.request("inference-gates", 200)
		if strings.Contains(string(raw), "CANARY") {
			t.Fatal("quota status disclosed identity material")
		}
		var state struct {
			QuotaRechecks []struct {
				resource.Binding
				AuthIndex     string `json:"auth_index"`
				SourceID      string `json:"sourceId"`
				SubjectID     string `json:"subjectId"`
				SourceVersion string `json:"sourceVersion"`
				ObservedAtMS  int64  `json:"observedAtMs"`
				RecheckAtMS   int64  `json:"recheckAtMs"`
				ResetID       string `json:"resetId"`
			}
			Gates []struct {
				resource.Gate
				Quota resource.QuotaGateEvidence
			}
		}
		if err := json.Unmarshal(raw, &state); err != nil {
			t.Fatal(err)
		}
		if len(state.Gates) != want {
			t.Fatalf("quota status=%s; want %d gates", raw, want)
		}
		if len(state.QuotaRechecks) != want {
			t.Fatalf("reset rechecks=%+v; want %d", state.QuotaRechecks, want)
		}
		if want == 0 {
			return resource.Gate{}
		}
		hint := state.QuotaRechecks[0]
		var roster struct{ Sources []resource.QuotaSource }
		if err := json.Unmarshal(f.request("credential-quota/sources", 200), &roster); err != nil {
			t.Fatal(err)
		}
		var matched bool
		for _, source := range roster.Sources {
			if source.SubjectID == state.Gates[0].Targets[0].ResourceID &&
				hint.SubjectID == source.SubjectID && hint.SourceID == source.SourceID &&
				hint.AuthIndex == source.AuthIndex && hint.SourceVersion == source.SourceVersion &&
				reflect.DeepEqual(hint.Binding, source.Binding) {
				matched = true
				break
			}
		}
		wantObservedAt := rejectionAt.UnixMilli()
		if delayConfirmed.Load() {
			wantObservedAt = delayedRejectionMS.Load()
		}
		if !matched || hint.RecheckAtMS != reset*1000 || hint.ObservedAtMS != wantObservedAt ||
			hint.RecheckAtMS <= hint.ObservedAtMS || hint.ResetID == "" || (resetID != "" && resetID != hint.ResetID) {
			t.Fatalf("wrong native reset recheck: %+v", hint)
		}
		resetID = hint.ResetID
		row := state.Gates[0]
		if row.Model != gateModel || row.Reason != "quota_windows_exhausted" || row.Applicability != "current" || row.Quota.Window != "secondary" || row.Quota.WindowSeconds != 604800 || row.Quota.RecheckAtMS != reset*1000 {
			t.Fatalf("wrong model pause: %+v", row)
		}
		return row.Gate
	}
	f := open()
	t.Cleanup(func() {
		for _, a := range f.manager.List() {
			registry.GetGlobalRegistry().UnregisterClient(a.ID)
		}
	})
	infer(f, model)
	readGate(f, 1)
	infer(f, model)
	other := 1
	if whole {
		other = 0
	}
	infer(f, sibling)
	expect(1, 2, other)
	f.close()
	f = open()
	gate := readGate(f, 1)
	infer(f, model)
	expect(1, 3, other)
	quotaQuery := func() resource.QuotaQuery {
		t.Helper()
		var view struct{ Sources []resource.QuotaSource }
		if err := json.Unmarshal(f.request("credential-quota/sources", 200), &view); err != nil {
			t.Fatal(err)
		}
		for _, source := range view.Sources {
			if source.SubjectID == gate.Targets[0].ResourceID {
				return resource.QuotaQuery{Binding: source.Binding, AuthIndex: source.AuthIndex, SourceVersion: source.SourceVersion, SourceID: source.SourceID, SubjectID: source.SubjectID}
			}
		}
		t.Fatal("paused quota source unavailable")
		return resource.QuotaQuery{}
	}
	q := quotaQuery()
	if renew {
		rotate := func(wantExchanges int32) {
			t.Helper()
			req := httptest.NewRequest(http.MethodPost, "/v8/management/credentials/refresh", strings.NewReader(`{"name":"fixture-A-CANARY.json"}`))
			req.RemoteAddr = "127.0.0.1:1234"
			req.Header.Set("Authorization", "Bearer test-password")
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			f.server.engine.ServeHTTP(w, req)
			if w.Code != http.StatusOK || exchanges.Load() != wantExchanges {
				t.Fatalf("native OAuth rotation failed: status=%d exchanges=%d body=%s", w.Code, exchanges.Load(), w.Body)
			}
		}
		rotate(1)
		priorQuery := q
		q = quotaQuery()
		if q.Targets[0].CredentialVersion == priorQuery.Targets[0].CredentialVersion {
			t.Fatal("renewal did not rotate the credential version")
		}
		rotatedGate := readGate(f, 1)
		if rotatedGate.Targets[0].CredentialVersion != q.Targets[0].CredentialVersion {
			t.Fatal("certified refresh did not carry the native quota pause")
		}
		mode.Store(4)
		queryQuota(t, f, priorQuery, 409)
		infer(f, model)
		expect(1, 4, other)
		fresh := queryQuota(t, f, q, 200)
		if len(fresh.ClearedQuotaWindows) != 1 {
			t.Fatalf("fresh WHAM did not clear the certified rotation's pause: %+v", fresh)
		}
		readGate(f, 0)
		infer(f, model)
		expect(1, 4, other)
		rotate(2)
		mode.Store(8) // Replay the original rejection timestamp against the newest grant.
		infer(f, model)
		readGate(f, 0)
		mode.Store(4)
		infer(f, model)
		expect(1, 5, other)
		mu.Lock()
		defer mu.Unlock()
		if sends["Bearer rotated-A-1-CANARY/"+model] != 1 || sends["Bearer rotated-A-2-CANARY/"+model] != 2 {
			t.Fatalf("renewed A did not dispatch after recovery: %v", sends)
		}
		return
	}
	wrongVersion := q
	wrongVersion.SourceVersion = strings.Repeat("f", 64)
	queryQuota(t, f, wrongVersion, 409)
	wrongIdentity := q
	wrongIdentity.SubjectID = "unrelated-resource"
	queryQuota(t, f, wrongIdentity, 409)
	readGate(f, 1)
	for _, invalid := range []int32{1, 2, 3} {
		mode.Store(invalid)
		obs := queryQuota(t, f, q, 200)
		if invalid == 1 && (obs.TimestampProvenance != "upstream_http_date" || obs.ObservedAtMS != staleWHAMAt.UnixMilli() || len(obs.ClearedQuotaWindows) != 0) {
			t.Fatalf("cached WHAM reply was not recognized as older than the rejection: %+v", obs)
		}
		readGate(f, 1)
	}
	gateWrite := func(owner, action string, revision uint64, id string, want int) {
		t.Helper()
		op := resource.GateOperation{Version: 1, OpID: id, ExpectedRevision: revision, Binding: q.Binding, AuthIndex: q.AuthIndex, SourceVersion: q.SourceVersion, Subject: "credential", Owner: owner, Action: action, Reason: "manual_disabled", EvidenceID: "test-manual-observation"}
		raw, _ := json.Marshal(struct {
			resource.GateOperation
			ManualResume bool `json:"manualResume"`
		}{op, action == "clear"})
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v8/management/inference-gates/operations", strings.NewReader(string(raw)))
		req.RemoteAddr = "127.0.0.1:1234"
		req.Header.Set("Authorization", "Bearer test-password")
		f.server.engine.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("gate write status=%d: %s", w.Code, w.Body.String())
		}
	}
	gateWrite(gate.Owner, "clear", gate.Revision, "5e12bc2e-130c-416f-ac31-6a8defef8321", 422)
	if whole {
		gateWrite("test.manual", "pause", gate.Revision, "5e12bc2e-130c-416f-ac31-6a8defef8322", 200)
	}
	if whole {
		for _, rejected := range []int32{9, 10, 11, 12, 13} {
			mode.Store(rejected)
			queryQuota(t, f, q, 200)
			raw := f.request("inference-gates", 200)
			if !strings.Contains(string(raw), "quota_windows_exhausted") {
				t.Fatalf("wallet readings alone cleared the native quota pause: %s", raw)
			}
		}
		mode.Store(4) // Only fresh recovery of the quota window clears the pause.
	} else {
		for _, unproven := range []int32{14, 15} {
			mode.Store(unproven)
			if obs := queryQuota(t, f, q, 200); len(obs.ClearedQuotaWindows) != 0 {
				t.Fatalf("a fresh WHAM window at or above 100 must not clear the pause: %+v", obs)
			}
			readGate(f, 1)
		}
		mode.Store(4)
	}
	obs := queryQuota(t, f, q, 200)
	mode.Store(4)
	if obs.TimestampProvenance != "upstream_http_date" || obs.ObservedAtMS <= rejectionAt.UnixMilli() || len(obs.ClearedQuotaWindows) != 1 {
		t.Fatalf("missing fresh recovery acknowledgement: %+v", obs)
	}
	if whole {
		infer(f, model)
		expect(1, 4, other)
		gateWrite("test.manual", "clear", gate.Revision+2, "5e12bc2e-130c-416f-ac31-6a8defef8323", 200)
	}
	readGate(f, 0)
	infer(f, model)
	if whole {
		expect(2, 4, other)
		for _, negative := range []int32{5, 6, 7, 14, 15, 16} {
			f.close()
			mode.Store(negative)
			f = open()
			if negative == 5 || negative == 16 {
				var roster struct{ Sources []map[string]any }
				if err := json.Unmarshal(f.request("credential-quota/sources", 200), &roster); err != nil {
					t.Fatal(err)
				}
				var found bool
				for _, source := range roster.Sources {
					if source["subjectId"] == q.SubjectID {
						quotaStopPost(t, f, source, true, 1, http.StatusOK)
						found = true
					}
				}
				if !found {
					t.Fatal("missing policy source for unconfirmed quota control")
				}
			}
			started := time.Now()
			infer(f, model)
			if negative == 5 && (hangingReads.Load() != 1 || time.Since(started) > time.Second) {
				t.Fatalf("hung WHAM read delayed healthy fallback: reads=%d delay=%s", hangingReads.Load(), time.Since(started))
			}
			if negative == 5 {
				select {
				case <-hungCanceled:
					t.Fatal("WHAM ended before fallback returned")
				default:
				}
				// A second exhausted request must reuse the in-flight confirmation.
				infer(f, model)
				if got := hangingReads.Load(); got != 1 {
					t.Fatalf("pending WHAM confirmation was duplicated: %d reads", got)
				}
			}
			if negative == 16 {
				select {
				case <-incompleteServed:
				case <-time.After(time.Second):
					t.Fatal("missing incomplete WHAM response")
				}
			}
			readGate(f, 0)
			infer(f, sibling)
			if negative == 5 || negative == 16 {
				f.close()
				if negative == 5 {
					select {
					case <-hungCanceled:
					case <-time.After(time.Second):
						t.Fatal("catalog close did not cancel its WHAM read")
					}
				}
				f = open()
				readGate(f, 0)
				mode.Store(4)
				infer(f, model) // A must be selectable after restoring both persistent stores.
			}
		}
		expect(11, 11, 6)

		// A physically healthy B is not an alternate for a request hard-pinned
		// to A. Let WHAM reach its original deadline before reopening the stores.
		mode.Store(17)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := time.Now()
		finished := make(chan int, 1)
		pinned := f
		go func() {
			w := httptest.NewRecorder()
			pinned.server.engine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/fixture/pinned", nil).WithContext(ctx))
			finished <- w.Code
		}()
		select {
		case <-pinnedRead:
		case <-time.After(time.Second):
			t.Fatal("pinned request did not start the selected WHAM read")
		}
		select {
		case got := <-finished:
			if elapsed := time.Since(started); got != http.StatusTooManyRequests || elapsed < 3*time.Second {
				t.Fatalf("pinned request returned %d at %s, want 429 after the three-second query deadline", got, elapsed)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("pinned request did not return after confirmation")
		}
		readGate(f, 0)
		expect(12, 11, 6)

		// A valid reply that arrives after the healthy request still commits
		// the same durable evidence; it must not depend on a live request.
		mode.Store(0)
		delayConfirmed.Store(true)
		infer(f, model)
		select {
		case <-confirmationStarted:
		case <-time.After(time.Second):
			t.Fatal("WHAM confirmation did not start")
		}
		readGate(f, 0)
		resetID = ""
		close(releaseConfirmation)
		deadline := time.Now().Add(time.Second)
		for {
			if raw := f.request("inference-gates", 200); strings.Contains(string(raw), "quota_windows_exhausted") {
				readGate(f, 1)
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("valid delayed WHAM evidence did not publish")
			}
			<-time.After(10 * time.Millisecond)
		}
		expect(13, 12, 6)

		// With A admitted, a physically healthy B can still be ineligible.
		// The actual request must wait for A's read, not bypass the funding
		// rule. Let WHAM reach the same confirmation deadline as the pin.
		if scheduling == "enforce" {
			f.close()
			mode.Store(4)
			f = open()
			queryQuota(t, f, quotaQuery(), 200)
			readGate(f, 0)
			mode.Store(18)
			cfg := f.server.cfg.CloneForRuntime()
			policy := &cfg.Routing.ProviderScheduling
			policy.AllowedFunding = []string{"subscription"}
			policy.Resources = make(map[string]config.ProviderSchedulingResource)
			for _, a := range f.manager.List() {
				if a.ResourceIdentity == nil {
					t.Fatal("missing fixture route binding")
				}
				funding := "prepaid"
				if a.Metadata["access_token"] == "quota-A-CANARY" {
					funding = "subscription"
				}
				policy.Resources[a.ResourceIdentity.Targets[0].ResourceID] = config.ProviderSchedulingResource{Funding: funding}
			}
			f.manager.SetConfig(cfg)
			noFallback := f
			done := make(chan int, 1)
			started := time.Now()
			go func() {
				req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","input":[]}`)).WithContext(ctx)
				req.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				noFallback.server.engine.ServeHTTP(w, req)
				done <- w.Code
			}()
			select {
			case <-noFallbackRead:
			case <-time.After(time.Second):
				t.Fatal("ineligible fallback control never queried selected A")
			}
			select {
			case status := <-done:
				if elapsed := time.Since(started); status != http.StatusTooManyRequests || elapsed < 3*time.Second {
					t.Fatalf("funding-ineligible B: status=%d after %s, want 429 after confirmation deadline", status, elapsed)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("request did not return after confirmation")
			}
			readGate(f, 0)
			expect(14, 12, 6)
		}
	} else {
		expect(2, 3, other)
	}
}
