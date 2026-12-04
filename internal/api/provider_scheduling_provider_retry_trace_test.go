package api

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// n=2 is one sweep: the higher-priority provider is called 1+n times, then the
// request switches. The routing trace must show that frozen n, the sweep, the
// gate's per-provider counts, and a switch reason that is not an existing stop.
func TestProviderSchedulingTraceShowsProviderRetryExhaustion(t *testing.T) {
	const (
		bodyCanary     = "TRACE-BODY-SECRET-CANARY"
		upstreamCanary = "TRACE-UPSTREAM-SECRET-CANARY"
	)
	coreauth.SetTransientErrorCooldownSeconds(-1)
	t.Cleanup(func() { coreauth.SetTransientErrorCooldownSeconds(0) })

	f := newSchedulingHTTPFixtureConfigured(t, 2, func(w http.ResponseWriter, _ *http.Request, key string) {
		if key != "A" {
			schedulingReply(w, key)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Upstream-Private", upstreamCanary)
		w.WriteHeader(http.StatusBadGateway)
		fmt.Fprintf(w, `{"error":{"message":%q}}`, upstreamCanary)
	})
	if got := f.manager.ProviderTransientRetries(); got != 2 {
		t.Fatalf("configured n = %d, want 2", got)
	}
	f.manager.SetUpstreamErrorRetryLimit(0)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	payload := strings.Replace(simpleSchedulingChat, "synthetic", bodyCanary, 1)
	resp, err := f.requestModel(ctx, "open", payload)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			t.Error(errClose)
		}
	}()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"content":"C"`) {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	f.mu.Lock()
	calls := append([]string(nil), f.calls...)
	f.mu.Unlock()
	if fmt.Sprint(calls) != "[A A A C]" {
		t.Fatalf("upstream calls = %v, want three failures on A then C", calls)
	}

	trace := readSchedulingTraceForTest(t, f.inventoryHarness, resp.Header.Get("X-Request-ID"))
	if ojson.Get(trace, "provider_transient_retries").Int() != 2 {
		t.Fatalf("trace n = %s, want 2; trace %s", ojson.Get(trace, "provider_transient_retries").Raw, trace)
	}
	if ojson.Get(trace, "sweep").Int() != 1 {
		t.Fatalf("trace sweep = %s, want 1; trace %s", ojson.Get(trace, "sweep").Raw, trace)
	}
	rows := ojson.Get(trace, "provider_calls").Array()
	if len(rows) != 1 || ojson.Get(rows[0].Raw, "family").String() != "openai-compatible" || ojson.Get(rows[0].Raw, "calls").Int() != 3 {
		t.Fatalf("provider calls = %s, want one openai-compatible row with 3 calls; trace %s", ojson.Get(trace, "provider_calls").Raw, trace)
	}
	if reason := ojson.Get(trace, "provider_switch_reason").String(); reason != "provider_retries_exhausted" {
		t.Fatalf("switch reason = %q, want provider_retries_exhausted; trace %s", reason, trace)
	}
	if stop := ojson.Get(trace, "retry_stop_reason").String(); stop == "provider_retries_exhausted" {
		t.Fatalf("exhaustion reused retry_stop_reason: %s", trace)
	}
	stageFamilies := map[string]struct{}{}
	for _, stage := range ojson.Get(trace, "stages").Array() {
		for _, row := range ojson.Get(stage.Raw, "candidates").Array() {
			if family := ojson.Get(row.Raw, "family").String(); family != "" {
				stageFamilies[family] = struct{}{}
			}
		}
	}
	if _, ok := stageFamilies["openai-compatible"]; !ok {
		t.Fatalf("call family is not a stage family: %s", trace)
	}
	for _, auth := range f.auths {
		if len(auth.ID) < 8 {
			t.Fatalf("credential id %q is too short to assert redaction", auth.ID)
		}
		if strings.Contains(trace, auth.ID) {
			t.Fatalf("trace contains credential id %q: %s", auth.ID, trace)
		}
	}
	for _, secret := range []string{bodyCanary, upstreamCanary} {
		if strings.Contains(trace, secret) {
			t.Fatalf("trace contains %q: %s", secret, trace)
		}
	}
}
