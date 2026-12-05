package management

// fork-requirement: CORE-20

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v8/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestUploadAuthFile_CodexPreservesReadyQuotaSource(t *testing.T) {
	t.Run("token_rotation", func(t *testing.T) { testCodexUploadQuotaSource(t, true, false) })
	t.Run("remove_legacy_exclusion", func(t *testing.T) { testCodexUploadQuotaSource(t, false, false) })
	t.Run("remove_legacy_exclusion_without_disabled", func(t *testing.T) { testCodexUploadQuotaSource(t, false, true) })
}

func testCodexUploadQuotaSource(t *testing.T, rotate, omitDisabled bool) {
	t.Setenv("MANAGEMENT_PASSWORD", "")
	dir := t.TempDir()
	authDir := filepath.Join(dir, "auth")
	if err := os.Mkdir(authDir, 0700); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "config.yaml")
	body := fmt.Sprintf("oauth: {auth-dir: %q}\nresource-catalog: {enabled: true}\n", filepath.ToSlash(authDir))
	if err := os.WriteFile(configPath, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.ParseConfigBytes([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	store := sdkAuth.NewFileTokenStore()
	store.SetBaseDir(authDir)
	manager := coreauth.NewManager(store, nil, nil)
	h := NewHandler(cfg, configPath, manager)
	h.tokenStore = store
	t.Cleanup(func() { _ = h.CloseResourceCatalog() })
	if h.resourceCatalog == nil {
		t.Fatal("catalog unavailable")
	}

	ctx := context.Background()
	const name = "codex-local.json"
	path := filepath.Join(authDir, name)
	initial := `{"type":"codex","email":"user@example.test","account_id":"fixture-account","plan_type":"plus","id_token":"fixture-id","access_token":"fixture-old","refresh_token":"fixture-refresh-old","disabled":false,"label":"Keep this alias","priority":7,"excluded_models":["gpt-6-luna","another-model"]}`
	if omitDisabled {
		initial = strings.Replace(initial, `"disabled":false,`, "", 1)
	}
	if err := os.WriteFile(path, []byte(initial), 0600); err != nil {
		t.Fatal(err)
	}
	auth, err := h.buildAuthFromFileData(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.upsertAuthRecord(coreauth.WithSkipPersist(ctx), auth); err != nil {
		t.Fatal(err)
	}
	source := func(stage, selectedResourceID string) *coreauth.Auth {
		t.Helper()
		// Run the normal host inventory reconciliation/runtime binding, not an upload-specific binding.
		if err := h.ReconcileResourceInventory(); err != nil {
			t.Fatalf("%s: reconcile: %v", stage, err)
		}
		runtimeAuth, _ := manager.GetByID(name)
		if runtimeAuth == nil {
			t.Fatalf("%s: missing runtime auth", stage)
		}
		view, ok := h.quotaSourceBindingsView(ctx)
		if !ok {
			t.Fatalf("%s: quota source inventory unavailable", stage)
		}
		for _, binding := range view.Sources {
			if binding.AuthIndex == runtimeAuth.Index && binding.State == "ready" && binding.Protocol == "codex-oauth-wham" {
				if current := h.currentRuntimeSource(runtimeAuth); current != nil && (selectedResourceID == "" || current.ResourceIdentity.Targets[0].ResourceID == selectedResourceID) {
					return current
				}
			}
		}
		t.Fatalf("%s: expected selected Codex quota source %q to be ready after reconciliation; got %+v", stage, selectedResourceID, view.Sources)
		return nil
	}
	old := source("before upload", "").ResourceIdentity.Targets[0]

	// Model a Manager round trip by editing the enrolled file and compacting it.
	// The config-only cases change exactly one exclusion, retaining the marker,
	// credentials and all other settings (including an omitted disabled field).
	enrolled, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, enrolled); err != nil {
		t.Fatal(err)
	}
	before := compact.String()
	const excluded = `"excluded_models":["gpt-6-luna","another-model"]`
	if !strings.Contains(before, excluded) || !strings.Contains(before, fmt.Sprintf(`"resource_id":%q`, old.ResourceID)) || strings.Contains(before, `"disabled":`) == omitDisabled {
		t.Fatal("enrolled fixture lost its legacy exclusion, marker or expected disabled field presence")
	}
	upload := strings.Replace(before, excluded, `"excluded_models":["another-model"]`, 1)
	if rotate {
		// Retain the original compact, non-canonical Manager payload regression.
		upload = fmt.Sprintf(`{"type":"codex","email":"user@example.test","account_id":"fixture-account","plan_type":"pro","access_token":"fixture-new","refresh_token":"fixture-refresh-new","disabled":false,"excluded_models":["excluded-model"],"resource_id":%q}`, old.ResourceID)
	}
	var payload bytes.Buffer
	form := multipart.NewWriter(&payload)
	part, err := form.CreateFormFile("file", name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(part, upload); err != nil {
		t.Fatal(err)
	}
	if err := form.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v0/management/auth-files", &payload)
	req.Header.Set("Content-Type", form.FormDataContentType())
	rec := httptest.NewRecorder()
	router := gin.New()
	router.POST("/v0/management/auth-files", h.UploadAuthFile)
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("upload: HTTP %d: %s", rec.Code, rec.Body.String())
	}
	t.Logf("legacy multipart upload returned HTTP %d", rec.Code)
	disk, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("upload retained submitted bytes: %t", string(disk) == upload)
	current := source("after HTTP 200", old.ResourceID).ResourceIdentity.Targets[0]
	if rotate {
		if current.ResourceID != old.ResourceID || current.CredentialVersion <= old.CredentialVersion || current.Incarnation == old.Incarnation {
			t.Fatalf("upload changed local slot or failed to fence old generation: before=%+v after=%+v", old, current)
		}
	} else {
		want := old
		want.ConfigVersion++
		if current != want {
			t.Fatalf("config-only upload must advance only config version: got=%+v want=%+v", current, want)
		}
	}
	if string(disk) != upload {
		t.Fatal("legacy upload must retain the uploaded bytes")
	}
}
