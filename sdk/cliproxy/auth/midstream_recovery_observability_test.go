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
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func midstreamObservabilityEnforceManager(t *testing.T, model, authID string) (*Manager, context.Context, string) {
	t.Helper()
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	manager.SetConfig(cfg)
	manager.SetUpstreamErrorRetryLimit(-1)
	manager.SetRetryConfig(0, time.Hour, 0)
	registerProviderRetryAuth(t, manager, &Auth{ID: authID, Provider: "openai", Status: StatusActive}, model)
	ctx := WithRequestBudget(WithProviderSchedulingCaller(context.Background(), "fixture", t.Name()))
	traceID := manager.StartRoutingTrace(ctx, model, model)
	if traceID == "" {
		t.Fatal("routing trace was not started")
	}
	return manager, ctx, traceID
}

func TestMidstreamRecoveryObservedInRoutingTrace_TextContinue(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-observe-text-model"
		authID = "midstream-observe-text-a"
		prompt = `{"model":"midstream-observe-text-model","messages":[{"role":"user","content":"hello"}]}`
	)
	manager, ctx, traceID := midstreamObservabilityEnforceManager(t, model, authID)

	var sends atomic.Int32
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "openai",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			if sends.Add(1) == 1 {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"Hello par"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			} else {
				if !strings.Contains(string(opts.OriginalRequest), midstreamContinueUserText) {
					t.Fatalf("continue attempt missing synthetic user text: %s", opts.OriginalRequest)
				}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"tial done"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	stream, err := manager.ExecuteStream(ctx, []string{"openai"}, cliproxyexecutor.Request{
		Model: model, Payload: []byte(prompt),
	}, cliproxyexecutor.Options{
		Stream: true, SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: []byte(prompt),
	})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	if _, streamErr := drainProviderRetryStream(t, stream); streamErr != nil {
		t.Fatalf("recovery leaked terminal error: %v", streamErr)
	}
	trace, ok := manager.RoutingTrace(traceID)
	if !ok {
		t.Fatal("routing trace missing")
	}
	if trace.MidstreamRecoveryMode != "text_continue" {
		t.Fatalf("trace midstream_recovery_mode = %q, want text_continue", trace.MidstreamRecoveryMode)
	}
}

func TestMidstreamRecoveryObservedInRoutingTrace_ToolResend(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-observe-tool-model"
		authID = "midstream-observe-tool-a"
		prompt = `{"model":"midstream-observe-tool-model","messages":[{"role":"user","content":"hello"}]}`
	)
	manager, ctx, traceID := midstreamObservabilityEnforceManager(t, model, authID)

	incompleteTool := `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_x","type":"function","function":{"name":"foo","arguments":"{\"a\":"}}]}}]}` + "\n\n"
	var sends atomic.Int32
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "openai",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			if sends.Add(1) == 1 {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(incompleteTool)}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			} else {
				if string(opts.OriginalRequest) != prompt || strings.Contains(string(opts.OriginalRequest), midstreamContinueUserText) {
					t.Fatalf("tool resend body changed: %s", opts.OriginalRequest)
				}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.completed"}` + "\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	stream, err := manager.ExecuteStream(ctx, []string{"openai"}, cliproxyexecutor.Request{
		Model: model, Payload: []byte(prompt),
	}, cliproxyexecutor.Options{
		Stream: true, SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: []byte(prompt),
	})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	if _, streamErr := drainProviderRetryStream(t, stream); streamErr != nil {
		t.Fatalf("recovery leaked error: %v", streamErr)
	}
	trace, ok := manager.RoutingTrace(traceID)
	if !ok {
		t.Fatal("routing trace missing")
	}
	if trace.MidstreamRecoveryMode != "tool_resend" {
		t.Fatalf("trace midstream_recovery_mode = %q, want tool_resend", trace.MidstreamRecoveryMode)
	}
}

func TestMidstreamRecoveryObservedInRoutingTrace_OriginalResend(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-observe-none-model"
		authID = "midstream-observe-none-a"
		prompt = `{"model":"midstream-observe-none-model","messages":[{"role":"user","content":"hello"}]}`
	)
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	manager.SetUpstreamErrorRetryLimit(-1)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingShadow
	manager.SetConfig(cfg)
	registerProviderRetryAuth(t, manager, &Auth{ID: authID, Provider: "openai", Status: StatusActive}, model)
	ctx := WithRequestBudget(WithProviderSchedulingCaller(context.Background(), "fixture", t.Name()))
	traceID := manager.StartRoutingTrace(ctx, model, model)
	if traceID == "" {
		t.Fatal("routing trace was not started")
	}

	var sends atomic.Int32
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "openai",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			if sends.Add(1) == 1 {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.created","response":{"id":"pre","status":"in_progress"}}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			} else {
				if string(opts.OriginalRequest) != prompt {
					t.Fatalf("original resend body changed: %s", opts.OriginalRequest)
				}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.completed","response":{"id":"ok","status":"completed"}}` + "\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	stream, err := manager.ExecuteStream(ctx, []string{"openai"}, cliproxyexecutor.Request{
		Model: model, Payload: []byte(prompt),
	}, cliproxyexecutor.Options{
		Stream: true, SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: []byte(prompt),
	})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	if _, streamErr := drainProviderRetryStream(t, stream); streamErr != nil {
		t.Fatalf("recovery leaked error: %v", streamErr)
	}
	trace, ok := manager.RoutingTrace(traceID)
	if !ok {
		t.Fatal("routing trace missing")
	}
	if trace.MidstreamRecoveryMode != "original_resend" {
		t.Fatalf("trace midstream_recovery_mode = %q, want original_resend", trace.MidstreamRecoveryMode)
	}
}

func TestMidstreamRecoveryHostedToolsDoNotRecordMode(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-observe-hosted-model"
		authID = "midstream-observe-hosted-a"
	)
	manager, ctx, traceID := midstreamObservabilityEnforceManager(t, model, authID)
	hostedPrompt := `{"model":"midstream-observe-hosted-model","messages":[{"role":"user","content":"hello"}],"tools":[{"type":"web_search"}]}`

	var mu sync.Mutex
	sends := 0
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "openai",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			sends++
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 3)
			chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"visible"}}]}` + "\n\n")}
			chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	stream, err := manager.ExecuteStream(ctx, []string{"openai"}, cliproxyexecutor.Request{
		Model: model, Payload: []byte(hostedPrompt),
	}, cliproxyexecutor.Options{
		Stream: true, SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: []byte(hostedPrompt),
	})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	if _, streamErr := drainProviderRetryStream(t, stream); streamErr == nil {
		t.Fatal("expected terminal failure for replay-unsafe hosted tools")
	}
	mu.Lock()
	defer mu.Unlock()
	if sends != 1 {
		t.Fatalf("hosted tools retried after committed output: sends=%d", sends)
	}
	trace, ok := manager.RoutingTrace(traceID)
	if !ok {
		t.Fatal("routing trace missing")
	}
	if trace.MidstreamRecoveryMode != "none" {
		t.Fatalf("replay-unsafe request midstream mode = %q, want none", trace.MidstreamRecoveryMode)
	}
}

func TestMidstreamRecoveryAbsentRecordsNone(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "midstream-observe-absent-model"
		authID = "midstream-observe-absent-a"
		prompt = `{"model":"midstream-observe-absent-model","messages":[{"role":"user","content":"hello"}]}`
	)
	manager, ctx, traceID := midstreamObservabilityEnforceManager(t, model, authID)
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "openai",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			chunks := make(chan cliproxyexecutor.StreamChunk, 2)
			chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}` + "\n\n")}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})
	stream, err := manager.ExecuteStream(ctx, []string{"openai"}, cliproxyexecutor.Request{
		Model: model, Payload: []byte(prompt),
	}, cliproxyexecutor.Options{
		Stream: true, SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: []byte(prompt),
	})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	if _, streamErr := drainProviderRetryStream(t, stream); streamErr != nil {
		t.Fatalf("clean stream returned %v", streamErr)
	}
	trace, ok := manager.RoutingTrace(traceID)
	if !ok {
		t.Fatal("routing trace missing")
	}
	if trace.MidstreamRecoveryMode != "none" {
		t.Fatalf("trace midstream_recovery_mode = %q, want none", trace.MidstreamRecoveryMode)
	}
}
