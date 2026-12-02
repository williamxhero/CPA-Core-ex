package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MoeForge/moego/json"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
)

type testRoundTripper func(*http.Request) (*http.Response, error)

func (f testRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPaidAccessDenialDoesNotPublishGate(t *testing.T) {
	dir := t.TempDir()
	cfg := fmt.Sprintf(`server: {port: 0}
management: {secret-key: test-password}
oauth: {auth-dir: %q}
resource-catalog: {enabled: true}
api-keys:
  openai-compatibility:
    - name: fixture
      base-url: https://example.invalid/v1
      models: [{name: fixture-model}]
      keys: [{api-key: fixture-key}]
`, filepath.ToSlash(filepath.Join(dir, "auth")))
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	f := newInventoryHarness(t, dir)
	auths := f.manager.List()
	if len(auths) != 1 || auths[0].ResourceIdentity == nil {
		t.Fatalf("expected one catalog-bound credential, got %d", len(auths))
	}
	f.manager.MarkResult(context.Background(), coreauth.Result{
		AuthID: auths[0].ID, Provider: auths[0].Provider, Model: "fixture-model",
		Error: &coreauth.Error{HTTPStatus: 402, Message: `{"error":{"code":"insufficient_balance"}}`},
	})
	var state resource.GateState
	if err := json.Unmarshal(f.request("inference-gates", 200), &state); err != nil {
		t.Fatal(err)
	}
	if !state.Ready || len(state.Gates) != 0 {
		t.Fatalf("paid rejection changed durable gate state: %+v", state)
	}
}

func TestPaidAccessRoutesRetired(t *testing.T) {
	f := newInventoryHarness(t, t.TempDir())
	for _, path := range []string{
		"inference-gates/upstream-balance/resume",
		"inference-gates/upstream-balance/observe",
		"inference-gates/providers/key-match",
		"inference-gates/providers/funding",
	} {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v8/management/"+path, strings.NewReader("{}"))
			req.RemoteAddr = "127.0.0.1:1234"
			req.Header.Set("Authorization", "Bearer test-password")
			w := httptest.NewRecorder()
			f.server.engine.ServeHTTP(w, req)
			if w.Code != http.StatusNotFound {
				t.Fatalf("status=%d want=404 body=%s", w.Code, w.Body.String())
			}
		})
	}
}
