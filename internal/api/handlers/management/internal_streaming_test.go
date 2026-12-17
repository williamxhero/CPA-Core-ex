package management

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/internalstream"
)

func TestInternalStreamingManagement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	input := []byte("config-version: 8\nrequests:\n  nonstream-chat-keepalive-interval: 30\n  internal-streaming:\n    mode: auto\n    providers:\n      demo:\n        mode: off\n        exclude-models: [foo]\n")
	input = append(input, []byte(`plugins:
  configs:
    cpa-credential-opencode:
      aggregate-chat-models: [manual-model]
    cpa-credential-qwen:
      aggregate-chat-models: []
`)...)
	if err := os.WriteFile(path, input, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.InternalStreaming.Providers["demo"].Mode != "off" {
		t.Fatal("missing override")
	}
	cfg.AuthDir = dir
	h := &Handler{cfg: cfg, configFilePath: path}
	call := func(method, q, body string, want int) []byte {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Set(ConfigV8ContextKey, true)
		c.Request = httptest.NewRequest(method, "/internal-streaming"+q, strings.NewReader(body))
		switch method {
		case http.MethodGet:
			h.GetInternalStreaming(c)
		case http.MethodPut:
			h.PutInternalStreaming(c)
		case http.MethodDelete:
			h.ClearInternalStreaming(c)
		}
		if w.Code != want {
			t.Fatalf("unexpected %d on %s: %s", w.Code, method, w.Body)
		}
		return w.Body.Bytes()
	}
	b := call("GET", "", "", 200)
	if ojson.GetBytesNoCopy(b, "policy.idle-timeout").String() != "" {
		t.Fatal("overrides inherited plugin timeout")
	}
	if ojson.GetBytesNoCopy(b, "policy.compatibility-cache-ttl").String() != "24h" {
		t.Fatal("missing defaults")
	}
	for _, bad := range []string{`{}`, `{"mode":"always"}`, `{"mode":"off","idle-timeout":"0s"}`, `{"mode":"auto","unknown":true}`, `{"mode":"off"}{}`} {
		call("PUT", "", bad, 400)
	}
	call("PUT", "", `{"mode":"auto","idle-timeout":"12s","providers":{"qwen":{"mode":"auto","exclude-models":["custom"]}}}`, 200)
	reload, err := config.LoadConfig(path)
	if err != nil || reload.NonStreamChatKeepAliveInterval != 30 || reload.InternalStreaming.IdleTimeout != "12s" || len(reload.InternalStreaming.Providers) != 1 || len(reload.InternalStreaming.Providers["qwen"].ExcludeModels) != 1 {
		t.Fatalf("round trip failed %v", err)
	}
	call("PUT", "", `{"mode":"off","providers":{}}`, 200)
	reload, err = config.LoadConfig(path)
	if err != nil || len(reload.InternalStreaming.Providers) != 0 || reload.InternalStreaming.Mode != "off" {
		t.Fatal("deleted exclusions returned")
	}
	h.cfg = reload
	h.cfg.AuthDir = dir
	b = call("GET", "", "", 200)
	if ojson.GetBytesNoCopy(b, "legacy.opencode-go.0").String() != "manual-model" || ojson.GetBytesNoCopy(b, "legacy.qwen").Raw != "[]" || ojson.GetBytesNoCopy(b, "policy.idle-timeout").String() != "" {
		t.Fatal("legacy restrictions or inherited timeout lost after save and reload")
	}
	ctx := internalstream.WithPolicy(t.Context(), internalstream.Policy{}, dir)
	ctx = internalstream.WithAttempt(ctx, false)
	d := internalstream.Decide(ctx, internalstream.Route{Provider: "qwen", Protocol: "chat-completions", Model: "m", Identity: "dont-disclose", Endpoint: "https://private.invalid", Compatible: true})
	d.Reject(400, []byte(`{"error":{"code":"unsupported_parameter","param":"stream"}}`))
	internalstream.Finish(ctx, true, 1)
	internalstream.CommitRejection(ctx)
	b = call("GET", "", "", 200)
	id := ojson.GetBytesNoCopy(b, "entries.0.id").String()
	if id == "" || strings.Contains(string(b), "private.invalid") || strings.Contains(string(b), "dont-disclose") {
		t.Fatal("unsafe or missing diagnostics")
	}
	call("DELETE", "", "", 400)
	call("DELETE", "?all=true&id="+id, "", 400)
	call("DELETE", "?id="+id, "", 200)
	if ojson.GetBytesNoCopy(call("GET", "", "", 200), "entries.0").Exists() {
		t.Fatal("not cleared")
	}
	call("DELETE", "?all=true", "", 200)
}
