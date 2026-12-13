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
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestMidstreamTextContinuePayloadRulesApplyAfterRewrite(t *testing.T) {
	cliproxyauth.SetTransientErrorCooldownSeconds(-1)
	t.Cleanup(func() { cliproxyauth.SetTransientErrorCooldownSeconds(0) })

	const (
		model    = "midstream-payload-rule-model"
		provider = "midstream-payload-compat"
		secret   = "secret-canary"
	)
	cfg := &config.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = config.ProviderSchedulingEnforce
	cfg.Payload.Filter = []config.PayloadFilterRule{{
		Models: []config.PayloadModelRule{{Name: model}},
		Params: []string{"user"},
	}}
	cfg.Payload.Override = []config.PayloadRule{{
		Models: []config.PayloadModelRule{{Name: model}},
		Params: map[string]any{"temperature": 0.2},
	}}

	var mu sync.Mutex
	var bodies [][]byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read upstream body: %v", err)
			http.Error(w, "read", http.StatusBadGateway)
			return
		}
		mu.Lock()
		bodies = append(bodies, append([]byte(nil), raw...))
		attempt := len(bodies)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		if attempt == 1 {
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Hello par\"}}]}\n\n")
			_, _ = io.WriteString(w, "data: {\"error\":{\"message\":\"bad gateway\",\"type\":\"server_error\"}}\n\n")
			return
		}
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tial\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer server.Close()

	manager := cliproxyauth.NewManager(nil, &cliproxyauth.FillFirstSelector{}, nil)
	manager.SetConfig(cfg)
	manager.SetRetryConfig(-1, time.Hour, 0)
	manager.RegisterExecutor(NewOpenAICompatExecutor(provider, cfg))
	for _, id := range []string{"midstream-payload-a", "midstream-payload-b"} {
		registry.GetGlobalRegistry().RegisterClient(id, provider, []*registry.ModelInfo{{ID: model}})
		authID := id
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })
		if _, err := manager.Register(context.Background(), &cliproxyauth.Auth{
			ID:       id,
			Provider: provider,
			Status:   cliproxyauth.StatusActive,
			Attributes: map[string]string{
				"api_key":  "test-key",
				"base_url": server.URL + "/v1",
			},
		}); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}

	payload := []byte(`{"model":"midstream-payload-rule-model","stream":true,"user":"secret-canary","temperature":0.9,"messages":[{"role":"user","content":"hello"}]}`)
	evaluations := helps.PayloadConfigEvaluationCount()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stream, err := manager.ExecuteStream(ctx, []string{provider}, cliproxyexecutor.Request{
		Model:   model,
		Payload: payload,
	}, cliproxyexecutor.Options{
		Stream:          true,
		SourceFormat:    sdktranslator.FormatOpenAI,
		OriginalRequest: payload,
	})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	for chunk := range stream.Chunks {
		if chunk.Err != nil {
			t.Fatalf("stream error: %v", chunk.Err)
		}
	}
	mu.Lock()
	got := append([][]byte(nil), bodies...)
	mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("upstream sends = %d, want 2", len(got))
	}
	if delta := helps.PayloadConfigEvaluationCount() - evaluations; delta != int64(len(got)) {
		t.Fatalf("payload rule evaluations = %d, want %d", delta, len(got))
	}
	for i, body := range got {
		if strings.Contains(string(body), secret) {
			t.Fatalf("send %d restored filtered user field: %s", i+1, body)
		}
		if ojson.GetBytesNoCopy(body, "temperature").Float() != 0.2 {
			t.Fatalf("send %d temperature = %s, want 0.2", i+1, body)
		}
	}
	if strings.Contains(string(got[0]), "Continue from where you stopped") {
		t.Fatalf("first send already contained the continue rewrite: %s", got[0])
	}
	if !strings.Contains(string(got[1]), "Continue from where you stopped") || !strings.Contains(string(got[1]), "Hello par") {
		t.Fatalf("recovery send missing text_continue rewrite: %s", got[1])
	}
}
