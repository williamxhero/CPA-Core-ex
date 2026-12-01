package cliproxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/api"
	management "github.com/router-for-me/CLIProxyAPI/v8/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/pluginhost"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

type selectedRefreshIntegrationPlugin struct {
	provider     string
	fresh        []string
	cached       []string
	requests     []pluginapi.AuthModelRequest
	onRefresh    func()
	refreshError error
	// cold models a credential whose catalog was never cached by this plugin
	// instance (the Qwen cold-start case): a passive lookup without the ensure
	// hint answers empty instead of discovering, while an ensured lookup
	// discovers the catalog under the credential supplied in the request.
	cold        bool
	ensureError error
	onEnsure    func()
}

func (p *selectedRefreshIntegrationPlugin) Identifier() string { return p.provider }

func (p *selectedRefreshIntegrationPlugin) ParseAuth(context.Context, pluginapi.AuthParseRequest) (pluginapi.AuthParseResponse, error) {
	return pluginapi.AuthParseResponse{}, nil
}

func (p *selectedRefreshIntegrationPlugin) StartLogin(context.Context, pluginapi.AuthLoginStartRequest) (pluginapi.AuthLoginStartResponse, error) {
	return pluginapi.AuthLoginStartResponse{}, nil
}

func (p *selectedRefreshIntegrationPlugin) PollLogin(context.Context, pluginapi.AuthLoginPollRequest) (pluginapi.AuthLoginPollResponse, error) {
	return pluginapi.AuthLoginPollResponse{}, nil
}

func (p *selectedRefreshIntegrationPlugin) RefreshAuth(context.Context, pluginapi.AuthRefreshRequest) (pluginapi.AuthRefreshResponse, error) {
	return pluginapi.AuthRefreshResponse{}, nil
}

func (p *selectedRefreshIntegrationPlugin) StaticModels(context.Context, pluginapi.StaticModelRequest) (pluginapi.ModelResponse, error) {
	return pluginapi.ModelResponse{}, nil
}

func (p *selectedRefreshIntegrationPlugin) ModelsForAuth(_ context.Context, req pluginapi.AuthModelRequest) (pluginapi.ModelResponse, error) {
	p.requests = append(p.requests, req)
	ids := p.cached
	switch {
	case req.Refresh:
		if p.refreshError != nil {
			return pluginapi.ModelResponse{}, p.refreshError
		}
		if p.onRefresh != nil {
			p.onRefresh()
		}
		ids = p.fresh
	case p.cold:
		if !req.Ensure {
			ids = nil
			break
		}
		if p.ensureError != nil {
			return pluginapi.ModelResponse{}, p.ensureError
		}
		if p.onEnsure != nil {
			p.onEnsure()
		}
		ids = p.fresh
	}
	models := make([]pluginapi.ModelInfo, 0, len(ids))
	for _, id := range ids {
		models = append(models, pluginapi.ModelInfo{ID: id, OwnedBy: p.provider})
	}
	return pluginapi.ModelResponse{Provider: p.provider, Models: models}, nil
}

type selectedRefreshHarness struct {
	service *Service
	server  *api.Server
	request func(method, path string, payload []byte) *httptest.ResponseRecorder
}

func newSelectedRefreshHarness(t *testing.T, plugin *selectedRefreshIntegrationPlugin, capability bool) *selectedRefreshHarness {
	t.Helper()
	t.Setenv("MANAGEMENT_PASSWORD", "")
	dir := t.TempDir()
	authDir := filepath.Join(dir, "auth")
	if err := os.Mkdir(authDir, 0700); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "config.yaml")
	configData := []byte(fmt.Sprintf(
		"server: {port: 0}\nmanagement: {secret-key: test-password}\noauth: {auth-dir: %q}\noauth-excluded-models: {%s: [%s-excluded]}\n",
		filepath.ToSlash(authDir), plugin.provider, plugin.provider))
	if err := os.WriteFile(configPath, configData, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := parseTestConfig(t, configData)
	if err != nil {
		t.Fatal(err)
	}
	host := pluginhost.New()
	svc, err := NewBuilder().WithConfig(cfg).WithConfigPath(configPath).WithLocalManagementPassword("test-password").WithPluginHost(host).Build()
	if err != nil {
		t.Fatal(err)
	}
	// ApplyConfig during Build() rebuilds the host snapshot, so the test
	// plugin is installed on the live host afterwards.
	host.RegisterPluginForTest("cpa-credential-"+plugin.provider, pluginapi.Plugin{
		Capabilities: pluginapi.Capabilities{
			AuthProvider:         plugin,
			ModelProvider:        plugin,
			SelectedModelRefresh: capability,
		},
	})
	server := api.NewServer(cfg, svc.coreManager, svc.accessManager, configPath, svc.serverOptions...)
	t.Cleanup(func() { _ = server.Stop(context.Background()) })
	h := &selectedRefreshHarness{service: svc, server: server}
	h.request = func(method, path string, payload []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewReader(payload))
		req.RemoteAddr = "127.0.0.1:1234"
		req.Header.Set("Authorization", "Bearer test-password")
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, req)
		return rec
	}
	return h
}

func parseTestConfig(t *testing.T, data []byte) (*config.Config, error) {
	t.Helper()
	return config.ParseConfigBytes(data)
}

func (h *selectedRefreshHarness) registerTestAuth(t *testing.T, id string) *coreauth.Auth {
	t.Helper()
	auth := &coreauth.Auth{ID: id, FileName: id, Provider: pluginProviderForAuth(id), Status: coreauth.StatusActive}
	if _, err := h.service.coreManager.Register(context.Background(), auth); err != nil {
		t.Fatalf("register auth: %v", err)
	}
	current, ok := h.service.coreManager.GetByID(id)
	if !ok {
		t.Fatalf("registered auth %q missing", id)
	}
	registry.GetGlobalRegistry().UnregisterClient(id)
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	if !h.service.registerModelsForAuth(context.Background(), current) {
		t.Fatalf("baseline registration was rejected for %q", id)
	}
	return current
}

func pluginProviderForAuth(id string) string {
	return strings.TrimSuffix(id, "-auth")
}

func registryIDs(clientID string) []string {
	models := registry.GetGlobalRegistry().GetModelsForClient(clientID)
	ids := make([]string, 0, len(models))
	for _, model := range models {
		if model != nil {
			ids = append(ids, model.ID)
		}
	}
	return ids
}

func TestSelectedModelRefreshPublishesFreshModelsForThatClientOnly(t *testing.T) {
	provider := "selected-refresh-integration"
	plugin := &selectedRefreshIntegrationPlugin{
		provider: provider,
		cached:   []string{"qwen-cached", provider + "-excluded"},
		fresh:    []string{"qwen-fresh", provider + "-excluded"},
	}
	h := newSelectedRefreshHarness(t, plugin, true)
	auth := h.registerTestAuth(t, provider+"-auth")
	other := h.registerTestAuth(t, "other-provider-auth")
	baselineOther := registryIDs(other.ID)
	if got := registryIDs(auth.ID); len(got) != 1 || got[0] != "qwen-cached" {
		t.Fatalf("baseline registration = %v, want the cached catalog minus exclusions", got)
	}
	if strings.Contains(strings.Join(registryIDs(auth.ID), ","), provider+"-excluded") {
		t.Fatal("baseline registration ignored config exclusions")
	}
	for i := range plugin.requests {
		if plugin.requests[i].Refresh {
			t.Fatalf("ordinary registration request %d carried a refresh hint", i)
		}
	}
	plugin.requests = nil

	rec := h.request(http.MethodPost, "/v0/management/auth-files/models?name="+auth.FileName, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST status = %d body = %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Refreshed bool `json:"refreshed"`
		Models    []struct {
			ID string `json:"id"`
		} `json:"models"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !resp.Refreshed || len(resp.Models) != 1 || resp.Models[0].ID != "qwen-fresh" {
		t.Fatalf("POST response = %s, want only the fresh, non-excluded model", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), auth.ID) || strings.Contains(rec.Body.String(), provider+"-excluded") {
		t.Fatalf("POST response leaked identity or an excluded model: %s", rec.Body.String())
	}
	if len(plugin.requests) != 1 || !plugin.requests[0].Refresh {
		t.Fatalf("refresh requests = %#v, want exactly one with the refresh hint", plugin.requests)
	}
	if got := registryIDs(auth.ID); len(got) != 1 || got[0] != "qwen-fresh" {
		t.Fatalf("published registry set = %v, want just the fresh model", got)
	}
	if got := registryIDs(other.ID); strings.Join(got, ",") != strings.Join(baselineOther, ",") {
		t.Fatalf("other client registry = %v, want untouched %v", got, baselineOther)
	}
	// The read-only GET now serves the freshly published set without another lookup.
	getRec := h.request(http.MethodGet, "/v0/management/auth-files/models?name="+auth.FileName, nil)
	if getRec.Code != http.StatusOK || !strings.Contains(getRec.Body.String(), "qwen-fresh") || len(plugin.requests) != 1 {
		t.Fatalf("GET after refresh status = %d body = %s calls=%d", getRec.Code, getRec.Body.String(), len(plugin.requests))
	}
}

func TestSelectedModelRefreshV8RoutePublishesAfterCapabilityNegotiation(t *testing.T) {
	provider := "selected-refresh-v8"
	plugin := &selectedRefreshIntegrationPlugin{provider: provider, cached: []string{"qwen-cached"}, fresh: []string{"qwen-v8-fresh"}}
	h := newSelectedRefreshHarness(t, plugin, true)
	auth := h.registerTestAuth(t, provider+"-auth")
	rec := h.request(http.MethodPost, "/v8/management/credentials/models?name="+auth.FileName, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "qwen-v8-fresh") {
		t.Fatalf("v8 POST status = %d body = %s", rec.Code, rec.Body.String())
	}
}

func TestSelectedModelRefreshRejectsRotatedCredentialWithoutPublishing(t *testing.T) {
	provider := "selected-refresh-rotated"
	plugin := &selectedRefreshIntegrationPlugin{provider: provider, cached: []string{"qwen-cached"}, fresh: []string{"qwen-stale-fresh"}}
	h := newSelectedRefreshHarness(t, plugin, true)
	auth := h.registerTestAuth(t, provider+"-auth")
	baseline := registryIDs(auth.ID)
	plugin.onRefresh = func() {
		// Simulate the credential being replaced while the upstream lookup runs.
		current, ok := h.service.coreManager.GetByID(auth.ID)
		if !ok {
			t.Error("auth disappeared during refresh")
			return
		}
		updated := current.Clone()
		if updated.Metadata == nil {
			updated.Metadata = map[string]any{}
		}
		updated.Metadata["access_token"] = "rotated-token"
		if _, err := h.service.coreManager.Update(context.Background(), updated); err != nil {
			t.Errorf("rotate credential: %v", err)
		}
	}
	rec := h.request(http.MethodPost, "/v0/management/auth-files/models?name="+auth.FileName, nil)
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "identity_changed") {
		t.Fatalf("status = %d body = %s, want identity_changed", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "qwen-stale-fresh") {
		t.Fatalf("rotated lookup leaked stale models: %s", rec.Body.String())
	}
	if got := registryIDs(auth.ID); strings.Join(got, ",") != strings.Join(baseline, ",") {
		t.Fatalf("registry = %v, want unchanged %v", got, baseline)
	}
}

func TestSelectedModelRefreshReportsUnsupportedCapability(t *testing.T) {
	provider := "selected-refresh-unsupported"
	plugin := &selectedRefreshIntegrationPlugin{provider: provider, cached: []string{"qwen-cached"}, fresh: []string{"qwen-fresh"}}
	h := newSelectedRefreshHarness(t, plugin, false)
	auth := h.registerTestAuth(t, provider+"-auth")
	plugin.requests = nil
	rec := h.request(http.MethodPost, "/v0/management/auth-files/models?name="+auth.FileName, nil)
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "selected_model_refresh_unsupported") {
		t.Fatalf("status = %d body = %s, want unsupported", rec.Code, rec.Body.String())
	}
	if len(plugin.requests) != 0 {
		t.Fatalf("unsupported refresh consulted the plugin %d times", len(plugin.requests))
	}
	if got := registryIDs(auth.ID); len(got) != 1 || got[0] != "qwen-cached" {
		t.Fatalf("registry = %v, want the cached baseline", got)
	}
}

func TestSelectedModelRefreshReportsUpstreamDiscoveryFailure(t *testing.T) {
	provider := "selected-refresh-failing"
	plugin := &selectedRefreshIntegrationPlugin{provider: provider, cached: []string{"qwen-cached"}, fresh: []string{"qwen-fresh"}, refreshError: fmt.Errorf("upstream discovery failed")}
	h := newSelectedRefreshHarness(t, plugin, true)
	auth := h.registerTestAuth(t, provider+"-auth")
	baseline := registryIDs(auth.ID)
	rec := h.request(http.MethodPost, "/v0/management/auth-files/models?name="+auth.FileName, nil)
	if rec.Code != http.StatusBadGateway || !strings.Contains(rec.Body.String(), "selected_model_refresh_failed") {
		t.Fatalf("status = %d body = %s, want selected_model_refresh_failed", rec.Code, rec.Body.String())
	}
	if got := registryIDs(auth.ID); strings.Join(got, ",") != strings.Join(baseline, ",") {
		t.Fatalf("registry = %v, want unchanged %v", got, baseline)
	}
}

func TestSelectedModelRefreshRequiresIdentityPin(t *testing.T) {
	provider := "selected-refresh-pinned"
	plugin := &selectedRefreshIntegrationPlugin{provider: provider, cached: []string{"qwen-cached"}, fresh: []string{"qwen-fresh"}}
	h := newSelectedRefreshHarness(t, plugin, true)
	auth := h.registerTestAuth(t, provider+"-auth")
	current, ok := h.service.coreManager.GetByID(auth.ID)
	if !ok {
		t.Fatal("auth missing")
	}
	rotated := current.Clone()
	if rotated.Metadata == nil {
		rotated.Metadata = map[string]any{}
	}
	rotated.Metadata["access_token"] = "rotated-token"
	if _, err := h.service.coreManager.Update(context.Background(), rotated); err != nil {
		t.Fatalf("rotate credential: %v", err)
	}
	if _, outcome := h.service.publishSelectedPluginModels(context.Background(), current); outcome == management.SelectedModelRefreshPublished {
		t.Fatal("publication accepted a pin captured before the credential rotation")
	}
}
