package management

// fork-requirement: CORE-05

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/resourcecatalog"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v8/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
)

func newCodexQuotaLifecycleFixture(t *testing.T) (*Handler, *coreauth.Auth) {
	t.Helper()
	t.Setenv("MANAGEMENT_PASSWORD", "")
	dir := t.TempDir()
	authDir := filepath.Join(dir, "auth")
	if err := os.Mkdir(authDir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(authDir, "fixture-codex.json")
	if err := os.WriteFile(path, []byte(`{"type":"codex","access_token":"fixture-grant","account_id":"fixture-account","disabled":false}`), 0600); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "config.yaml")
	yaml := fmt.Appendf(nil, "oauth: {auth-dir: %q}\nresource-catalog: {enabled: true}\n", filepath.ToSlash(authDir))
	if err := os.WriteFile(configPath, yaml, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.ParseConfigBytes(yaml)
	if err != nil {
		t.Fatal(err)
	}
	store := sdkAuth.NewFileTokenStore()
	store.SetBaseDir(authDir)
	manager := coreauth.NewManager(store, nil, nil)
	// Initialize the real catalog without the unrelated IP cleanup ticker.
	h := &Handler{cfg: cfg, configFilePath: configPath, authManager: manager, tokenStore: store}
	h.initializeResourceCatalog()
	t.Cleanup(func() {
		if err := h.CloseResourceCatalog(); err != nil {
			t.Error(err)
		}
	})
	if h.resourceCatalog == nil {
		t.Fatalf("catalog unavailable: %s", h.resourceCatalogReason)
	}
	a, err := h.buildAuthFromFileData(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.upsertAuthRecord(coreauth.WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	if err := h.ReconcileResourceInventory(); err != nil {
		t.Fatal(err)
	}
	a, _ = manager.GetByID(a.ID)
	if a == nil || a.ResourceIdentity == nil {
		t.Fatal("no bound runtime credential")
	}
	return h, a
}

func TestCodexQuotaPublicationRejectsStaleRuntimeRegistration(t *testing.T) {
	for _, mutation := range []string{"update", "remove"} {
		t.Run(mutation, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, dispatched := newCodexQuotaLifecycleFixture(t)
				now := time.Now()
				evidence := resource.CodexQuotaRejection{
					Model: resource.CodexSparkModel, Window: "secondary", WindowSeconds: 604800,
					ObservedAtMS: now.UnixMilli(), ResetAtMS: now.Add(135 * time.Hour).UnixMilli(),
				}
				if mutation == "update" {
					updated := dispatched.Clone()
					updated.Metadata["access_token"] = "replacement-runtime-only"
					if _, err := h.authManager.Update(coreauth.WithSkipPersist(t.Context()), updated); err != nil {
						t.Fatal(err)
					}
					h.observeCodexQuotaRejection(t.Context(), dispatched, now, evidence)
				} else {
					entered, release, removed := make(chan struct{}), make(chan struct{}), make(chan bool, 1)
					go func() {
						removed <- h.authManager.RemoveIf(t.Context(), dispatched.ID, func(*coreauth.Auth) bool {
							close(entered)
							<-release
							return true
						})
					}()
					<-entered
					finished := make(chan struct{})
					go func() {
						defer close(finished)
						h.observeCodexQuotaRejection(t.Context(), dispatched, now, evidence)
					}()
					synctest.Wait()
					close(release)
					<-finished
					if !<-removed {
						t.Fatal("runtime-only removal failed")
					}
				}
				if mutation == "update" {
					live, ok := h.authManager.GetByID(dispatched.ID)
					if !ok || live.CredentialVersion == dispatched.CredentialVersion || live.Metadata["access_token"] != "replacement-runtime-only" {
						t.Fatal("runtime-only rotation was not committed")
					}
				}
				// No file update took place, so the catalog binding alone is still current.
				if !h.resourceCatalog.BindingCurrent(dispatched.ResourceIdentity) {
					t.Fatal("fixture unexpectedly invalidated the source binding")
				}
				if err := h.resourceCatalog.AdmitInference(dispatched.ResourceIdentity, resource.CodexSparkModel); err != nil {
					t.Fatalf("stale dispatch published over runtime %s: %v", mutation, err)
				}
			})
		})
	}
}

func TestCloseResourceCatalogJoinsConcurrentCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _ := newCodexQuotaLifecycleFixture(t)
		// Represent an enrolled confirmation that is still unwinding after cancel.
		h.codexQuotaWG.Add(1)
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- h.CloseResourceCatalog() }()
		<-h.codexQuotaContext.Done()
		go func() { second <- h.CloseResourceCatalog() }()
		synctest.Wait()
		select {
		case err := <-second:
			t.Errorf("second close returned %v before the confirmation joined", err)
			second <- err
		default:
		}
		h.codexQuotaWG.Done()
		for i, result := range []chan error{first, second} {
			if err := <-result; err != nil {
				t.Fatalf("close %d: %v", i+1, err)
			}
		}
		catalog, err := resourcecatalog.Open(h.configFilePath, h.cfg.AuthDir, h.cfg.ResourceCatalog.StateDir)
		if err != nil {
			t.Fatalf("catalog lock still held after close: %v", err)
		}
		if err := catalog.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
