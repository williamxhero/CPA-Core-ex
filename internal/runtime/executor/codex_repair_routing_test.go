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
		t.Run(mode, func(t *testing.T) { testRepairRouting(t, mode, 0) })
	}
}
func TestContextRepairRouting(t *testing.T) {
	for _, tc := range []struct {
		name    string
		rejects int
	}{{"same_route", 1}, {"rotate", 2}, {"exhausted", 3}} {
		t.Run(tc.name, func(t *testing.T) { testRepairRouting(t, "persistent", tc.rejects) })
	}
}
func testRepairRouting(t *testing.T, mode string, rejects int) {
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
		if rejects > 0 {
			want := 0
			if len(routes) == 1 {
				want = 97
			}
			if n := strings.Count(string(body), `"encrypted_content":`); n != want {
				t.Errorf("got %d encrypted fields, want %d", n, want)
			}
			if len(routes) <= rejects || rejects == 3 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, "data: "+contextRejection+"\n\n")
				return
			}
		} else if len(routes) <= 2 {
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
	if rejects > 0 {
		m.SetRetryConfig(-1, 0, 0)
		item := ojson.GetBytes(req.Payload, "input.0").Raw
		req.Payload = []byte(strings.Replace(string(req.Payload), item, strings.Repeat(item+",", 96)+item, 1))
	}
	traceID := m.StartStreamRoutingTrace(ctx, "gpt-5.4", "gpt-5.4")
	result, err := m.ExecuteStream(ctx, []string{"codex"}, req, ex.Options{Stream: true, Metadata: map[string]any{ex.RequestPathMetadataKey: "/v1/responses"}, SourceFormat: translator.FormatOpenAIResponse})
	if rejects > 0 {
		trace, _ := m.RoutingTrace(traceID)
		if trace.RepairReason != "context_validation_failed" || trace.RepairRemoved != 97 || trace.RepairRejectedRoutes != rejects-1 {
			t.Fatalf("repair=%s removed=%d rejected=%d err=%v", trace.RepairReason, trace.RepairRemoved, trace.RepairRejectedRoutes, err)
		}
		if rejects == 3 {
			if err == nil || ctx.Err() != nil || len(routes) != 3 {
				t.Fatalf("routes=%v err=%v", routes, err)
			}
			return
		}
	}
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
	if rejects == 1 {
		if len(routes) != 2 || routes[0] != routes[1] || !strings.Contains(output.String(), "success") {
			t.Fatalf("routes=%v output=%s", routes, output.String())
		}
		return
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
