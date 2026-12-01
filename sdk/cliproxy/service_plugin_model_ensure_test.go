package cliproxy

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// The Qwen plugin can only answer per-auth model discovery from its cached
// catalog. On a cold start that cache is empty, so a passive lookup used to
// answer "no models" and ordinary registration unregistered the credential
// until an operator manually refreshed it. A plugin that negotiated the
// selected-model-refresh capability is instead told, on ordinary registration,
// that the answer must be a complete catalog for this credential. These tests
// drive public Core registration: the startup/config pass and the read-only
// management GET.

func newEnsureTestAuth(t *testing.T, service *Service, id, provider string, attributes map[string]string) *coreauth.Auth {
	t.Helper()
	auth := &coreauth.Auth{
		ID:         id,
		FileName:   id,
		Provider:   provider,
		Status:     coreauth.StatusActive,
		Attributes: attributes,
	}
	if _, err := service.coreManager.Register(context.Background(), auth); err != nil {
		t.Fatalf("register auth: %v", err)
	}
	current, ok := service.coreManager.GetByID(id)
	if !ok {
		t.Fatalf("registered auth %q missing", id)
	}
	registry.GetGlobalRegistry().UnregisterClient(id)
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	return current
}

func TestPluginModelRegistrationEnsureDiscoversColdCatalogOnStartup(t *testing.T) {
	provider := "plugin-ensure-cold-startup"
	plugin := &selectedRefreshIntegrationPlugin{
		provider: provider,
		cold:     true,
		fresh:    []string{"qwen4-plus"},
	}
	h := newSelectedRefreshHarness(t, plugin, true)
	auth := newEnsureTestAuth(t, h.service, provider+"-auth", provider, nil)

	// The startup/config registration pass, not an operator refresh or a
	// management GET, must publish the cold catalog.
	h.service.refreshPluginModelRegistrations(context.Background())

	if got := registryIDs(auth.ID); len(got) != 1 || got[0] != "qwen4-plus" {
		t.Fatalf("startup registration = %v, want the catalog discovered on the cold lookup", got)
	}
	if len(plugin.requests) == 0 {
		t.Fatal("startup registration never consulted the plugin")
	}
	for i, req := range plugin.requests {
		if req.Refresh {
			t.Fatalf("startup request %d forced a selected-model refresh", i)
		}
		if !req.Ensure {
			t.Fatalf("startup request %d = %#v, want the ensure hint for a declared plugin", i, req)
		}
		if req.AuthID != auth.ID {
			t.Fatalf("startup request %d auth = %q, want %q", i, req.AuthID, auth.ID)
		}
	}

	// The read-only GET serves the published set without another discovery.
	calls := len(plugin.requests)
	rec := h.request(http.MethodGet, "/v0/management/auth-files/models?name="+auth.FileName, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "qwen4-plus") {
		t.Fatalf("GET status = %d body = %s, want the published catalog", rec.Code, rec.Body.String())
	}
	if len(plugin.requests) != calls {
		t.Fatalf("GET consulted the plugin %d extra times, want a registry read", len(plugin.requests)-calls)
	}
}

func TestPluginModelRegistrationEnsureFailureKeepsPublishedCatalog(t *testing.T) {
	provider := "plugin-ensure-cold-retain"
	plugin := &selectedRefreshIntegrationPlugin{
		provider: provider,
		cached:   []string{"qwen4-cached"},
		fresh:    []string{"qwen4-cold"},
	}
	h := newSelectedRefreshHarness(t, plugin, true)
	auth := h.registerTestAuth(t, provider+"-auth")
	if got := registryIDs(auth.ID); len(got) != 1 || got[0] != "qwen4-cached" {
		t.Fatalf("warm registration = %v, want the cached catalog", got)
	}

	// The plugin lost its catalog (process restart) and cannot reach the
	// provider. Ordinary re-registration must report the failure instead of
	// publishing a fictitious empty catalog for this same credential.
	plugin.cold = true
	plugin.ensureError = fmt.Errorf("upstream discovery unavailable")
	if !h.service.registerModelsForAuth(context.Background(), auth) {
		t.Fatal("ordinary registration was rejected instead of reporting the plugin failure")
	}
	if got := registryIDs(auth.ID); len(got) != 1 || got[0] != "qwen4-cached" {
		t.Fatalf("registration after a failed ensured lookup = %v, want the retained catalog", got)
	}
	last := plugin.requests[len(plugin.requests)-1]
	if !last.Ensure || last.Refresh {
		t.Fatalf("last registration request = %#v, want an ensured passive lookup", last)
	}
}

func TestPluginModelRegistrationEnsureOnlyForNegotiatedOrdinaryLookups(t *testing.T) {
	undeclaredProvider := "plugin-ensure-undeclared"
	undeclared := &selectedRefreshIntegrationPlugin{provider: undeclaredProvider, cached: []string{"plain-model"}}
	undeclaredHost := newSelectedRefreshHarness(t, undeclared, false)
	undeclaredHost.registerTestAuth(t, undeclaredProvider+"-auth")
	if len(undeclared.requests) == 0 {
		t.Fatal("undeclared plugin was never consulted")
	}
	for i, req := range undeclared.requests {
		if req.Ensure || req.Refresh {
			t.Fatalf("undeclared request %d = %#v, want an unchanged passive lookup", i, req)
		}
	}

	provider := "plugin-ensure-negotiated"
	declared := &selectedRefreshIntegrationPlugin{provider: provider, cached: []string{"qwen4-cached"}, fresh: []string{"qwen4-fresh"}}
	h := newSelectedRefreshHarness(t, declared, true)
	auth := h.registerTestAuth(t, provider+"-auth")
	if len(declared.requests) == 0 {
		t.Fatal("declared plugin was never consulted")
	}
	for i, req := range declared.requests {
		if !req.Ensure || req.Refresh {
			t.Fatalf("ordinary request %d = %#v, want exactly the ensure hint", i, req)
		}
	}

	// The operator refresh path keeps its own contract: forced refresh, no
	// ensure hint, because the caller already owns the re-publication.
	declared.requests = nil
	rec := h.request(http.MethodPost, "/v0/management/auth-files/models?name="+auth.FileName, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST status = %d body = %s", rec.Code, rec.Body.String())
	}
	if len(declared.requests) != 1 || !declared.requests[0].Refresh || declared.requests[0].Ensure {
		t.Fatalf("refresh requests = %#v, want exactly one forced refresh without ensure", declared.requests)
	}
}

func TestPluginModelRegistrationEnsurePublicationIsFenced(t *testing.T) {
	provider := "plugin-ensure-cold-fenced"
	plugin := &selectedRefreshIntegrationPlugin{
		provider: provider,
		cold:     true,
		fresh:    []string{"qwen4-stale"},
	}
	h := newSelectedRefreshHarness(t, plugin, true)
	auth := newEnsureTestAuth(t, h.service, provider+"-auth", provider, map[string]string{"priority": "1"})
	registry.GetGlobalRegistry().RegisterClient(auth.ID, provider, []*ModelInfo{{ID: "qwen4-previous"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })

	plugin.onEnsure = func() {
		// The credential is replaced while the ensured lookup is in flight.
		current, ok := h.service.coreManager.GetByID(auth.ID)
		if !ok {
			t.Error("credential disappeared during the ensured lookup")
			return
		}
		updated := current.Clone()
		updated.Attributes = map[string]string{"priority": "2"}
		if _, err := h.service.coreManager.Update(context.Background(), updated); err != nil {
			t.Errorf("replace credential: %v", err)
		}
	}
	if h.service.registerModelsForAuth(context.Background(), auth) {
		t.Fatal("registration published despite a credential change during the ensured lookup")
	}
	if got := registryIDs(auth.ID); len(got) != 1 || got[0] != "qwen4-previous" {
		t.Fatalf("registry = %v, want the same-binding catalog retained and no stale publication", got)
	}
}
