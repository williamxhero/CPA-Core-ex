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

const midstreamOriginalPrompt = `{"model":"midstream-original-model","messages":[{"role":"user","content":"hello"}]}`

func TestExecuteStream_MidstreamOriginalResendAfterIncompleteTool(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model = "midstream-original-model"
		authA = "midstream-original-a"
		authB = "midstream-original-b"
	)
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	manager.SetUpstreamErrorRetryLimit(-1)
	auth := &Auth{ID: authA, Provider: "openai", Status: StatusActive}
	authBObj := &Auth{ID: authB, Provider: "openai", Status: StatusActive, Attributes: map[string]string{"priority": "1"}}
	registerProviderRetryAuth(t, manager, auth, model)
	registerProviderRetryAuth(t, manager, authBObj, model)

	var mu sync.Mutex
	var upstreamBodies []string
	incompleteTool := `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_x","type":"function","function":{"name":"foo","arguments":"{\"a\":"}}]}}]}` + "\n\n"

	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "openai",
		streamFn: func(_ context.Context, picked *Auth, _ cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			upstreamBodies = append(upstreamBodies, string(opts.OriginalRequest))
			attempt := len(upstreamBodies)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			if attempt == 1 {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(incompleteTool)}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			} else {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"recovered\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}]}}\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	stream, err := manager.ExecuteStream(context.Background(), []string{"openai"}, cliproxyexecutor.Request{
		Model:   model,
		Payload: []byte(midstreamOriginalPrompt),
	}, cliproxyexecutor.Options{
		Stream:          true,
		SourceFormat:    sdktranslator.FormatOpenAI,
		OriginalRequest: []byte(midstreamOriginalPrompt),
	})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("recovery leaked terminal error: %v payload=%q", streamErr, payload)
	}
	if !strings.Contains(payload, "ok") {
		t.Fatalf("payload = %q, want recovered output", payload)
	}
	mu.Lock()
	bodies := append([]string(nil), upstreamBodies...)
	mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("upstream sends = %d, want 2", len(bodies))
	}
	for i, body := range bodies {
		if body != midstreamOriginalPrompt {
			t.Fatalf("send %d body = %q, want original prompt", i+1, body)
		}
		if strings.Contains(body, midstreamContinueUserText) {
			t.Fatalf("send %d included continue user text", i+1)
		}
	}
}

func TestExecuteStream_MidstreamOriginalResendUnderEnforce(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-enforce-model"
		authID = "midstream-enforce-a"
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

	var mu sync.Mutex
	var upstreamBodies []string
	incompleteTool := `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"type":"function","function":{"name":"search","arguments":"{\"q\":"}}]}}]}` + "\n\n"

	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			upstreamBodies = append(upstreamBodies, string(opts.OriginalRequest))
			attempt := len(upstreamBodies)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			if attempt == 1 {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(incompleteTool)}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			} else {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"ok\",\"status\":\"completed\"}}\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	original := `{"model":"midstream-enforce-model","input":"hello"}`
	stream, err := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{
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
	_, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("enforce recovery leaked error: %v", streamErr)
	}
	mu.Lock()
	bodies := append([]string(nil), upstreamBodies...)
	mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("upstream sends = %d, want 2; bodies=%v", len(bodies), bodies)
	}
	for i, body := range bodies {
		if body != original {
			t.Fatalf("send %d body = %q, want %q", i+1, body, original)
		}
	}
}

func TestExecuteStream_MidstreamOriginalResendAfterReasoningOnly(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-reasoning-model"
		authID = "midstream-reasoning-a"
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

	var mu sync.Mutex
	var upstreamBodies []string
	reasoning := `data: {"type":"response.reasoning_text.delta","delta":"private reasoning"}` + "\n\n"
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			upstreamBodies = append(upstreamBodies, string(opts.OriginalRequest))
			attempt := len(upstreamBodies)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			if attempt == 1 {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(reasoning)}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			} else {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"ok\",\"status\":\"completed\"}}\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	original := `{"model":"midstream-reasoning-model","input":"hello"}`
	stream, err := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{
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
	if _, streamErr := drainProviderRetryStream(t, stream); streamErr != nil {
		t.Fatalf("reasoning-only recovery leaked error: %v", streamErr)
	}
	mu.Lock()
	bodies := append([]string(nil), upstreamBodies...)
	mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("upstream sends = %d, want 2; bodies=%v", len(bodies), bodies)
	}
	for i, body := range bodies {
		if body != original {
			t.Fatalf("send %d body = %q, want original", i+1, body)
		}
		if strings.Contains(body, midstreamContinueUserText) {
			t.Fatalf("send %d included a continue user message", i+1)
		}
	}
}

func TestExecuteStream_MidstreamOriginalResendCancelNoSecondSend(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-cancel-model"
		authID = "midstream-cancel-a"
	)
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	registerProviderRetryAuth(t, manager, &Auth{ID: authID, Provider: "openai", Status: StatusActive}, model)

	started := make(chan struct{}, 1)
	var sends atomic.Int32
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "openai",
		streamFn: func(ctx context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			if sends.Add(1) == 1 {
				close(started)
			}
			chunks := make(chan cliproxyexecutor.StreamChunk, 2)
			chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"type":"function","function":{"name":"x","arguments":"{"}}]}}]}` + "\n\n")}
			go func() {
				<-ctx.Done()
				close(chunks)
			}()
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	stream, err := manager.ExecuteStream(ctx, []string{"openai"}, cliproxyexecutor.Request{
		Model: model,
	}, cliproxyexecutor.Options{Stream: true, OriginalRequest: []byte(`{"messages":[{"role":"user","content":"hi"}]}`)})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	<-started
	cancel()
	for range stream.Chunks {
	}
	if sends.Load() != 1 {
		t.Fatalf("upstream sends = %d, want 1 after cancel", sends.Load())
	}
}
