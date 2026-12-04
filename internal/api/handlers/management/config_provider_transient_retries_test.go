package management

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestProviderTransientRetriesManagementRoundTrip(t *testing.T) {
	gin.SetMode(gin.TestMode)
	path := filepath.Join(t.TempDir(), "config.yaml")
	raw := "config-version: 8\nserver: {port: 8317}\nrouting:\n  retry:\n    request-retry: 3\n"
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.SetConfig(cfg)
	if got := manager.ProviderTransientRetries(); got != 6 {
		t.Fatalf("missing key reader = %d, want 6", got)
	}

	h := &Handler{cfg: cfg, configFilePath: path}
	reloads := make(chan *config.Config, 8)
	h.SetConfigReloadHook(func(_ context.Context, next *config.Config) {
		manager.SetConfig(next)
		reloads <- next
	})
	router := gin.New()
	router.GET("/v8/management/config", h.ConfigV8)
	router.PUT("/v8/management/config", h.ConfigV8)
	router.PATCH("/v8/management/config", h.ConfigV8)
	router.GET("/v8/management/config/*path", h.ConfigV8)
	router.PUT("/v8/management/config/*path", h.ConfigV8)
	router.PATCH("/v8/management/config/*path", h.ConfigV8)
	router.DELETE("/v8/management/config/*path", h.ConfigV8)
	router.GET("/v0/management/config", h.GetConfig)
	router.GET("/v0/management/config.yaml", h.GetConfigYAML)
	router.PUT("/v0/management/config.yaml", h.PutConfigYAML)

	const keyPath = "/v8/management/config/routing/retry/provider-transient-retries"
	request := func(method, url, body string, status int) string {
		t.Helper()
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(method, url, strings.NewReader(body)))
		if recorder.Code != status {
			t.Fatalf("%s %s: status=%d body=%s", method, url, recorder.Code, recorder.Body.String())
		}
		return recorder.Body.String()
	}
	waitReload := func(want int) {
		t.Helper()
		select {
		case next := <-reloads:
			if next.ProviderTransientRetries != want || manager.ProviderTransientRetries() != want {
				t.Fatalf("reload = config %d reader %d, want %d", next.ProviderTransientRetries, manager.ProviderTransientRetries(), want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("missing config reload")
		}
	}
	snapshot := func() string {
		t.Helper()
		data, errRead := os.ReadFile(path)
		if errRead != nil {
			t.Fatal(errRead)
		}
		return string(data)
	}

	started := manager.ProviderTransientRetries()
	for _, value := range []string{"0", "20", "4"} {
		before := snapshot()
		request(http.MethodPut, keyPath, value, http.StatusOK)
		waitReload(atoi(t, value))
		if got := request(http.MethodGet, keyPath, "", http.StatusOK); strings.TrimSpace(got) != value {
			t.Fatalf("GET = %s, want %s", got, value)
		}
		if started != 6 {
			t.Fatalf("value captured before the write changed to %d", started)
		}
		_ = before
	}
	tree := request(http.MethodGet, "/v8/management/config", "", http.StatusOK)
	if !strings.Contains(tree, `"provider-transient-retries":4`) {
		t.Fatalf("tree GET = %s", tree)
	}

	kept := snapshot()
	for _, body := range []string{"-1", "21", "1.5", "true", `"no"`} {
		request(http.MethodPut, keyPath, body, http.StatusUnprocessableEntity)
		if snapshot() != kept {
			t.Fatalf("rejected %s changed the file:\n%s", body, snapshot())
		}
		if manager.ProviderTransientRetries() != 4 {
			t.Fatalf("rejected %s changed the reader to %d", body, manager.ProviderTransientRetries())
		}
	}

	request(http.MethodPatch, "/v8/management/config", `{"routing":{"retry":{"provider-transient-retries":8}}}`, http.StatusOK)
	waitReload(8)
	if got := request(http.MethodGet, keyPath, "", http.StatusOK); strings.TrimSpace(got) != "8" {
		t.Fatalf("patched GET = %s, want 8", got)
	}
	kept = snapshot()
	request(http.MethodPatch, "/v8/management/config", `{"routing":{"retry":{"provider-transient-retries":21}}}`, http.StatusUnprocessableEntity)
	if snapshot() != kept || manager.ProviderTransientRetries() != 8 {
		t.Fatal("rejected patch changed config or reader")
	}

	request(http.MethodDelete, keyPath, "", http.StatusOK)
	waitReload(6)
	request(http.MethodGet, keyPath, "", http.StatusNotFound)
	loaded, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.ProviderTransientRetries != 6 {
		t.Fatalf("deleted key loads as %d, want 6", loaded.ProviderTransientRetries)
	}
	if !strings.Contains(request(http.MethodGet, "/v0/management/config", "", http.StatusOK), `"provider-transient-retries":6`) {
		t.Fatal("v0 config omitted the default")
	}

	legacyPath := filepath.Join(t.TempDir(), "legacy.yaml")
	legacy := "port: 8317\nprovider-transient-retries: 5\n"
	if err = os.WriteFile(legacyPath, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	legacyCfg, err := config.LoadConfig(legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	legacyHandler := &Handler{cfg: legacyCfg, configFilePath: legacyPath}
	legacyRouter := gin.New()
	legacyRouter.GET("/v8/management/config/*path", legacyHandler.ConfigV8)
	legacyRouter.GET("/v0/management/config.yaml", legacyHandler.GetConfigYAML)
	legacyRouter.PUT("/v0/management/config.yaml", legacyHandler.PutConfigYAML)
	legacyRequest := func(method, url, body string, status int) string {
		t.Helper()
		recorder := httptest.NewRecorder()
		legacyRouter.ServeHTTP(recorder, httptest.NewRequest(method, url, strings.NewReader(body)))
		if recorder.Code != status {
			t.Fatalf("%s %s: status=%d body=%s", method, url, recorder.Code, recorder.Body.String())
		}
		return recorder.Body.String()
	}
	if got := legacyRequest(http.MethodGet, keyPath, "", http.StatusOK); strings.TrimSpace(got) != "5" {
		t.Fatalf("legacy GET = %s, want 5", got)
	}
	if !strings.Contains(legacyRequest(http.MethodGet, "/v0/management/config.yaml", "", http.StatusOK), "provider-transient-retries: 5") {
		t.Fatal("v0 yaml lost the legacy key")
	}
	legacyBefore, err := os.ReadFile(legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	legacyRequest(http.MethodPut, "/v0/management/config.yaml", "port: 8317\nprovider-transient-retries: 21\n", http.StatusBadRequest)
	legacyAfter, err := os.ReadFile(legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(legacyAfter) != string(legacyBefore) || legacyHandler.cfg.ProviderTransientRetries != 5 {
		t.Fatal("rejected v0 yaml write was stored")
	}
	legacyRequest(http.MethodPut, "/v0/management/config.yaml", "port: 8317\nprovider-transient-retries: 7\n", http.StatusOK)
	if legacyHandler.cfg.ProviderTransientRetries != 7 {
		t.Fatalf("v0 yaml stored %d, want 7", legacyHandler.cfg.ProviderTransientRetries)
	}
	reloaded, err := config.LoadConfig(legacyPath)
	if err != nil || reloaded.ProviderTransientRetries != 7 {
		t.Fatalf("v0 yaml reloads as %v, %v", reloaded, err)
	}
}

func atoi(t *testing.T, raw string) int {
	t.Helper()
	switch raw {
	case "0":
		return 0
	case "4":
		return 4
	case "20":
		return 20
	default:
		t.Fatalf("unexpected test value %s", raw)
		return 0
	}
}
