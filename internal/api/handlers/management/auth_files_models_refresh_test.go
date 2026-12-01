package management

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/pluginhost"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

type selectedRefreshProvider struct {
	requests []pluginapi.AuthModelRequest
}

func (selectedRefreshProvider) Identifier() string { return "qwen-refresh" }

func (selectedRefreshProvider) ParseAuth(context.Context, pluginapi.AuthParseRequest) (pluginapi.AuthParseResponse, error) {
	return pluginapi.AuthParseResponse{}, nil
}

func (selectedRefreshProvider) StartLogin(context.Context, pluginapi.AuthLoginStartRequest) (pluginapi.AuthLoginStartResponse, error) {
	return pluginapi.AuthLoginStartResponse{}, nil
}

func (selectedRefreshProvider) PollLogin(context.Context, pluginapi.AuthLoginPollRequest) (pluginapi.AuthLoginPollResponse, error) {
	return pluginapi.AuthLoginPollResponse{}, nil
}

func (selectedRefreshProvider) RefreshAuth(context.Context, pluginapi.AuthRefreshRequest) (pluginapi.AuthRefreshResponse, error) {
	return pluginapi.AuthRefreshResponse{}, nil
}

func (selectedRefreshProvider) StaticModels(context.Context, pluginapi.StaticModelRequest) (pluginapi.ModelResponse, error) {
	return pluginapi.ModelResponse{}, nil
}

func (p *selectedRefreshProvider) ModelsForAuth(_ context.Context, req pluginapi.AuthModelRequest) (pluginapi.ModelResponse, error) {
	p.requests = append(p.requests, req)
	return pluginapi.ModelResponse{Provider: "qwen-refresh", Models: []pluginapi.ModelInfo{{ID: "qwen3.7-plus"}}}, nil
}

func newSelectedRefreshTestHandler(t *testing.T, provider pluginapi.ModelProvider, capability bool) (*Handler, *coreauth.Auth) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	fileName := "qwen-refresh.json"
	manager := coreauth.NewManager(nil, nil, nil)
	auth := &coreauth.Auth{
		ID:       fileName,
		FileName: fileName,
		Provider: "qwen-refresh",
		Status:   coreauth.StatusActive,
	}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("register auth: %v", err)
	}
	registry.GetGlobalRegistry().UnregisterClient(auth.ID)
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })

	host := pluginhost.New()
	host.RegisterPluginForTest("cpa-credential-qwen-refresh", pluginapi.Plugin{
		Capabilities: pluginapi.Capabilities{
			AuthProvider:         selectedRefreshProvider{},
			ModelProvider:        provider,
			SelectedModelRefresh: capability,
		},
	})
	h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, manager)
	h.SetPluginHost(host)
	return h, auth
}

func serveSelectedRefresh(h *Handler, method, target, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(rec)
	ctx.Request = httptest.NewRequest(method, target, strings.NewReader(body))
	h.RefreshAuthFileModels(ctx)
	return rec
}

func TestRefreshAuthFileModelsRequiresDeclaredCapability(t *testing.T) {
	provider := &selectedRefreshProvider{}
	h, _ := newSelectedRefreshTestHandler(t, provider, false)
	refreshed := 0
	h.SetSelectedModelRefresher(func(context.Context, *coreauth.Auth) ([]*registry.ModelInfo, SelectedModelRefreshOutcome) {
		refreshed++
		return nil, SelectedModelRefreshPublished
	})
	rec := serveSelectedRefresh(h, http.MethodPost, "/v0/management/auth-files/models?name=qwen-refresh.json", "")
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "selected_model_refresh_unsupported") {
		t.Fatalf("status = %d body = %s, want an explicit unsupported error", rec.Code, rec.Body.String())
	}
	if refreshed != 0 {
		t.Fatalf("refresher ran %d times for an undeclared capability", refreshed)
	}
}

func TestRefreshAuthFileModelsReturnsFreshModelsAndKeepsGetReadOnly(t *testing.T) {
	provider := &selectedRefreshProvider{}
	h, auth := newSelectedRefreshTestHandler(t, provider, true)
	var gotAuth *coreauth.Auth
	h.SetSelectedModelRefresher(func(_ context.Context, selected *coreauth.Auth) ([]*registry.ModelInfo, SelectedModelRefreshOutcome) {
		gotAuth = selected
		return []*registry.ModelInfo{{ID: "qwen4-fresh", OwnedBy: "qwen", CatalogSource: "provider_catalog"}}, SelectedModelRefreshPublished
	})
	rec := serveSelectedRefresh(h, http.MethodPost, "/v0/management/auth-files/models?name=qwen-refresh.json", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	if gotAuth == nil || gotAuth.ID != auth.ID {
		t.Fatalf("refresher selected %#v, want auth %q", gotAuth, auth.ID)
	}
	var resp struct {
		Refreshed bool `json:"refreshed"`
		Models    []struct {
			ID            string `json:"id"`
			OwnedBy       string `json:"owned_by"`
			CatalogSource string `json:"catalog_source"`
		} `json:"models"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !resp.Refreshed || len(resp.Models) != 1 || resp.Models[0].ID != "qwen4-fresh" ||
		resp.Models[0].OwnedBy != "qwen" || resp.Models[0].CatalogSource != "provider_catalog" {
		t.Fatalf("response = %s, want the fresh model list", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), auth.ID) {
		t.Fatalf("response leaked the auth id: %s", rec.Body.String())
	}
	// GET keeps its read-only contract: it never reaches the refresh seam and
	// never asks the plugin for a fresh lookup.
	if len(provider.requests) != 0 {
		t.Fatalf("POST consulted the plugin directly %d times; publication belongs to the refresher", len(provider.requests))
	}
	getRec := httptest.NewRecorder()
	getCtx, _ := gin.CreateTestContext(getRec)
	getCtx.Request = httptest.NewRequest(http.MethodGet, "/v0/management/auth-files/models?name=qwen-refresh.json", nil)
	h.GetAuthFileModels(getCtx)
	if getRec.Code != http.StatusOK || !strings.Contains(getRec.Body.String(), "qwen3.7-plus") {
		t.Fatalf("GET status = %d body = %s", getRec.Code, getRec.Body.String())
	}
	if len(provider.requests) != 1 || provider.requests[0].Refresh {
		t.Fatalf("GET requests = %#v, want one cached lookup with no refresh hint", provider.requests)
	}
}

func TestRefreshAuthFileModelsRejectsUnavailableSelections(t *testing.T) {
	provider := &selectedRefreshProvider{}
	h, _ := newSelectedRefreshTestHandler(t, provider, true)
	refreshed := 0
	h.SetSelectedModelRefresher(func(context.Context, *coreauth.Auth) ([]*registry.ModelInfo, SelectedModelRefreshOutcome) {
		refreshed++
		return nil, SelectedModelRefreshIdentityChanged
	})
	for _, tc := range []struct {
		name       string
		method     string
		target     string
		body       string
		wantStatus int
		wantError  string
		wantCalls  int
	}{
		{name: "missing name", method: http.MethodPost, target: "/v0/management/auth-files/models", wantStatus: http.StatusBadRequest, wantError: "name is required"},
		{name: "unknown name", method: http.MethodPost, target: "/v0/management/auth-files/models?name=absent.json", wantStatus: http.StatusNotFound, wantError: "auth_not_found"},
		{name: "unknown body field", method: http.MethodPost, target: "/v0/management/auth-files/models", body: `{"name":"qwen-refresh.json","force":true}`, wantStatus: http.StatusBadRequest, wantError: "name is required"},
		{name: "identity changed", method: http.MethodPost, target: "/v0/management/auth-files/models", body: `{"name":"qwen-refresh.json"}`, wantStatus: http.StatusConflict, wantError: "identity_changed", wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := refreshed
			rec := serveSelectedRefresh(h, tc.method, tc.target, tc.body)
			if rec.Code != tc.wantStatus || !strings.Contains(rec.Body.String(), tc.wantError) {
				t.Fatalf("status = %d body = %s, want %d %q", rec.Code, rec.Body.String(), tc.wantStatus, tc.wantError)
			}
			if diff := refreshed - before; diff != tc.wantCalls {
				t.Fatalf("refresher calls = %d, want %d", diff, tc.wantCalls)
			}
		})
	}
	if provider.requests != nil {
		t.Fatalf("rejected selections reached the plugin %d times", len(provider.requests))
	}
}

func TestRefreshAuthFileModelsRejectsDisabledCredential(t *testing.T) {
	provider := &selectedRefreshProvider{}
	h, auth := newSelectedRefreshTestHandler(t, provider, true)
	disabled := auth.Clone()
	disabled.Disabled = true
	disabled.Status = coreauth.StatusDisabled
	if _, err := h.authManager.Update(context.Background(), disabled); err != nil {
		t.Fatalf("disable auth: %v", err)
	}
	refreshed := 0
	h.SetSelectedModelRefresher(func(context.Context, *coreauth.Auth) ([]*registry.ModelInfo, SelectedModelRefreshOutcome) {
		refreshed++
		return nil, SelectedModelRefreshPublished
	})
	rec := serveSelectedRefresh(h, http.MethodPost, "/v0/management/auth-files/models?name=qwen-refresh.json", "")
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "credential_disabled") {
		t.Fatalf("status = %d body = %s, want credential_disabled", rec.Code, rec.Body.String())
	}
	if refreshed != 0 {
		t.Fatalf("refresher ran for a disabled credential")
	}
}

func TestRefreshAuthFileModelsReportsPluginFailure(t *testing.T) {
	provider := &selectedRefreshProvider{}
	h, _ := newSelectedRefreshTestHandler(t, provider, true)
	h.SetSelectedModelRefresher(func(context.Context, *coreauth.Auth) ([]*registry.ModelInfo, SelectedModelRefreshOutcome) {
		return nil, SelectedModelRefreshPluginFailed
	})
	rec := serveSelectedRefresh(h, http.MethodPost, "/v0/management/auth-files/models?name=qwen-refresh.json", "")
	if rec.Code != http.StatusBadGateway || !strings.Contains(rec.Body.String(), "selected_model_refresh_failed") {
		t.Fatalf("status = %d body = %s, want an honest upstream failure", rec.Code, rec.Body.String())
	}
}

func TestRefreshAuthFileModelsReportsUnavailableSeam(t *testing.T) {
	provider := &selectedRefreshProvider{}
	h, _ := newSelectedRefreshTestHandler(t, provider, true)
	rec := serveSelectedRefresh(h, http.MethodPost, "/v0/management/auth-files/models?name=qwen-refresh.json", "")
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "selected_model_refresh_unavailable") {
		t.Fatalf("status = %d body = %s, want unavailable", rec.Code, rec.Body.String())
	}
}
