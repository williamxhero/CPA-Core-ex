package auth

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

const midstreamTextContinuePrompt = `{"model":"midstream-text-continue-model","messages":[{"role":"user","content":"hello"}]}`

func TestExecuteStream_MidstreamTextContinueChatCompletions(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-text-continue-model"
		authID = "midstream-text-continue-a"
	)
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	manager.SetConfig(cfg)
	manager.SetUpstreamErrorRetryLimit(-1)
	registerProviderRetryAuth(t, manager, &Auth{ID: authID, Provider: "openai", Status: StatusActive}, model)

	var mu sync.Mutex
	var upstreamBodies []string
	firstHalf := `data: {"choices":[{"delta":{"content":"Hello par"}}]}` + "\n\n"

	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "openai",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			upstreamBodies = append(upstreamBodies, string(opts.OriginalRequest))
			attempt := len(upstreamBodies)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			switch attempt {
			case 1:
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(firstHalf)}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			case 2:
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"Hello par"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"tial"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	stream, err := manager.ExecuteStream(context.Background(), []string{"openai"}, cliproxyexecutor.Request{
		Model:   model,
		Payload: []byte(midstreamTextContinuePrompt),
	}, cliproxyexecutor.Options{
		Stream:          true,
		SourceFormat:    sdktranslator.FormatOpenAI,
		OriginalRequest: []byte(midstreamTextContinuePrompt),
	})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("recovery leaked terminal error: %v payload=%q", streamErr, payload)
	}
	if got := extractMidstreamTestPlainText(payload); got != "Hello partial" {
		t.Fatalf("client text = %q, want %q", got, "Hello partial")
	}
	mu.Lock()
	bodies := append([]string(nil), upstreamBodies...)
	mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("upstream sends = %d, want 2", len(bodies))
	}
	if bodies[0] != midstreamTextContinuePrompt {
		t.Fatalf("first send = %q, want original", bodies[0])
	}
	if !strings.Contains(bodies[1], midstreamContinueUserText) {
		t.Fatalf("second send missing continue user text: %s", bodies[1])
	}
	if !strings.Contains(bodies[1], "Hello par") {
		t.Fatalf("second send missing assistant half: %s", bodies[1])
	}
}

func TestExecuteStream_MidstreamTextContinueResponses(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-text-resp-model"
		authID = "midstream-text-resp-a"
	)
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	manager.SetConfig(cfg)
	manager.SetUpstreamErrorRetryLimit(-1)
	registerProviderRetryAuth(t, manager, &Auth{ID: authID, Provider: "openai", Status: StatusActive}, model)

	original := `{"model":"midstream-text-resp-model","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}]}`
	var mu sync.Mutex
	var upstreamBodies []string

	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "openai",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			upstreamBodies = append(upstreamBodies, string(opts.OriginalRequest))
			attempt := len(upstreamBodies)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			switch attempt {
			case 1:
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.output_text.delta","delta":"Part"}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			case 2:
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.output_text.delta","delta":"Part"}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.output_text.delta","delta":"ial"}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.completed","response":{"id":"ok","status":"completed"}}` + "\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	stream, err := manager.ExecuteStream(context.Background(), []string{"openai"}, cliproxyexecutor.Request{
		Model:   model,
		Payload: []byte(original),
	}, cliproxyexecutor.Options{
		Stream:          true,
		SourceFormat:    sdktranslator.FormatOpenAIResponse,
		OriginalRequest: []byte(original),
	})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("recovery leaked terminal error: %v", streamErr)
	}
	if got := extractMidstreamTestPlainText(payload); got != "Partial" {
		t.Fatalf("client text = %q, want Partial", got)
	}
	mu.Lock()
	bodies := append([]string(nil), upstreamBodies...)
	mu.Unlock()
	if len(bodies) != 2 || !strings.Contains(bodies[1], midstreamContinueUserText) {
		t.Fatalf("continue upstream bodies = %v", bodies)
	}
}

func TestExecuteStream_MidstreamTextContinueUnderEnforce(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-text-enforce-model"
		authID = "midstream-text-enforce-a"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	manager.SetConfig(cfg)
	manager.SetUpstreamErrorRetryLimit(-1)
	manager.SetRetryConfig(0, time.Hour, 0)
	if _, err := manager.Register(context.Background(), &Auth{ID: authID, Provider: "codex", Status: StatusActive}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(authID, "codex", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })

	var sendCount atomic.Int32
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			attempt := int(sendCount.Add(1))
			chunks := make(chan cliproxyexecutor.StreamChunk, 3)
			if attempt == 1 {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"x"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			} else {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"yz"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n")}
			}
			close(chunks)
			_ = opts
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	original := `{"model":"midstream-text-enforce-model","messages":[{"role":"user","content":"hi"}]}`
	stream, err := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{
		Model: model, Payload: []byte(original),
	}, cliproxyexecutor.Options{Stream: true, SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: []byte(original)})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	_, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("enforce text_continue leaked error: %v", streamErr)
	}
	if sendCount.Load() != 2 {
		t.Fatalf("upstream sends = %d, want 2", sendCount.Load())
	}
}

func extractMidstreamTestPlainText(payload string) string {
	class, snap := ClassifyMidstreamForwarded([]byte(payload))
	if class == MidstreamRecoveryNone && snap.AssistantPlainText == "" {
		return strings.TrimSpace(payload)
	}
	return snap.AssistantPlainText
}
