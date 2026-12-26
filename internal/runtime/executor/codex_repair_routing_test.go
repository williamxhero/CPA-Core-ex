package executor

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	ex "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestCodexRepairRoutingEndToEnd(t *testing.T) {
	for _, mode := range []string{"default", "enforce", "persistent"} {
		t.Run(mode, func(t *testing.T) { testRepairRouting(t, mode) })
	}
}
func testRepairRouting(t *testing.T, mode string) {
	var mu sync.Mutex
	var routes []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		routes = append(routes, r.Header.Get("Authorization"))
		if ojson.GetBytes(body, "input.0.encrypted_content").Exists() != (len(routes) == 1) || ojson.GetBytes(body, "input.0.summary.0.text").String() != "keep" {
			t.Errorf("wrong reasoning on send %d", len(routes))
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if len(routes) <= 2 {
			_, _ = io.WriteString(w, "data: "+`{"type":"response.created","response":{"id":"rejected"}}`+"\n\ndata: "+`{"type":"response.failed","response":{"error":{"code":"invalid_encrypted_content","message":"The encrypted content could not be verified. Retry without the invalid encrypted items."}}}`+"\n\n")
			return
		}
		_, _ = io.WriteString(w, "data: "+`{"type":"response.output_text.delta","delta":"ok"}`+"\n\ndata: "+`{"type":"response.completed","response":{"id":"success","status":"completed","output":[]}}`+"\n\n")
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(auth.WithSkipPersist(t.Context()), 10*time.Second)
	defer cancel()
	ctx = auth.WithRequestBudget(ctx)
	m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
	cfg := &config.Config{}
	if mode != "default" {
		cfg.Routing.ProviderScheduling.Mode = "enforce"
	}
	if mode == "persistent" {
		cfg.Routing.ProviderScheduling.PersistentRetryModels = []string{"gpt-5.4"}
	}
	m.SetConfig(cfg)
	m.RegisterExecutor(NewCodexExecutor(cfg))
	for _, id := range []string{"repair-first", "repair-second"} {
		if _, err := m.Register(ctx, &auth.Auth{ID: id, Provider: "codex", Status: auth.StatusActive, Attributes: map[string]string{"api_key": id, "base_url": server.URL}}); err != nil {
			t.Fatal(err)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "gpt-5.4"}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
	req := ex.Request{Model: "gpt-5.4", Payload: []byte(`{"model":"gpt-5.4","stream":true,"input":[{"type":"reasoning","summary":[{"type":"summary_text","text":"keep"}],"encrypted_content":"` + validCodexReasoningEncryptedContentForTestSeed(9) + `"},{"role":"user","content":"hi"}]}`)}
	result, err := m.ExecuteStream(ctx, []string{"codex"}, req, ex.Options{Stream: true, Metadata: map[string]any{ex.RequestPathMetadataKey: "/v1/responses"}, SourceFormat: translator.FormatOpenAIResponse})
	if err != nil {
		t.Fatal(err)
	}
	var output strings.Builder
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
		output.Write(chunk.Payload)
	}
	if mode != "default" {
		if snapshot, _ := auth.RequestBudgetSnapshotFromContext(ctx); snapshot.Attempts != 3 {
			t.Errorf("accounted sends %d", snapshot.Attempts)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(routes) != 3 || routes[0] != routes[1] || routes[1] == routes[2] || strings.Contains(output.String(), "rejected") || !strings.Contains(output.String(), "success") {
		t.Fatalf("routes %v, result %q", routes, output.String())
	}
}
