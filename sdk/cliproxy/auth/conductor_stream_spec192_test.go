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

func TestSpec192_EnforceNearEmptyCloseWithoutIncompleteRetries(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "spec192-near-empty-model"
		authID = "spec192-near-empty-a"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	manager.SetConfig(cfg)
	manager.SetRetryConfig(-1, time.Hour, 0)
	if _, err := manager.Register(context.Background(), &Auth{ID: authID, Provider: "codex", Status: StatusActive}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(authID, "codex", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })

	var sendCount atomic.Int32
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			attempt := int(sendCount.Add(1))
			chunks := make(chan cliproxyexecutor.StreamChunk, 3)
			if attempt == 1 {
				// One near-empty visible token, then clean close without completed / incomplete flags.
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"."}}]}` + "\n\n")}
				close(chunks)
			} else {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"ok"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n")}
				close(chunks)
			}
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	original := `{"model":"spec192-near-empty-model","messages":[{"role":"user","content":"hi"}]}`
	stream, err := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{
		Model: model, Payload: []byte(original),
	}, cliproxyexecutor.Options{Stream: true, SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: []byte(original)})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("near-empty close leaked error: %v", streamErr)
	}
	if sendCount.Load() < 2 {
		t.Fatalf("upstream sends = %d, want >= 2", sendCount.Load())
	}
	if !strings.Contains(payload, "ok") {
		t.Fatalf("payload missing recovered text: %q", payload)
	}
}

func TestSpec192_TextContinueFailureKeepsRetryingUnderEnforce(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "spec192-text-retry-model"
		authA  = "spec192-text-retry-a"
		authB  = "spec192-text-retry-b"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	manager.SetConfig(cfg)
	manager.SetRetryConfig(-1, time.Hour, 0)
	for _, id := range []string{authA, authB} {
		if _, err := manager.Register(context.Background(), &Auth{ID: id, Provider: "codex", Status: StatusActive}); err != nil {
			t.Fatalf("Register(%s): %v", id, err)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}

	var sendCount atomic.Int32
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, _ *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			attempt := int(sendCount.Add(1))
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			body := string(opts.OriginalRequest)
			if body == "" {
				body = string(req.Payload)
			}
			switch attempt {
			case 1:
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"Hello"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			case 2:
				if !strings.Contains(body, "Hello") {
					t.Errorf("attempt 2 body missing continue prefix, got %s", body)
				}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway again", Retryable: true}}
			default:
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":" world"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	original := `{"model":"spec192-text-retry-model","messages":[{"role":"user","content":"hi"}]}`
	stream, err := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{
		Model: model, Payload: []byte(original),
	}, cliproxyexecutor.Options{Stream: true, SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: []byte(original)})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("text continue retry leaked error: %v", streamErr)
	}
	if sendCount.Load() < 3 {
		t.Fatalf("upstream sends = %d, want >= 3", sendCount.Load())
	}
	if !strings.Contains(payload, "world") {
		t.Fatalf("payload missing recovered suffix: %q", payload)
	}
}

func TestCPA198_MidstreamFailKeepsTryingOtherCredentialsWithoutClientErr(t *testing.T) {
	// Reproduce the production failure mode: after a midstream upstream drop,
	// the next credential's ExecuteStream returns an immediate error. CPA must
	// keep sending on remaining credentials instead of send(Err) to the client
	// while request-retry budget remains (CPA#198).
	disableTransientCooldown(t)
	const (
		model = "cpa198-midstream-keep-trying-model"
		authA = "cpa198-keep-a"
		authB = "cpa198-keep-b"
		authC = "cpa198-keep-c"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	manager.SetConfig(cfg)
	manager.SetRetryConfig(-1, time.Hour, 0)
	for _, id := range []string{authA, authB, authC} {
		if _, err := manager.Register(context.Background(), &Auth{ID: id, Provider: "codex", Status: StatusActive}); err != nil {
			t.Fatalf("Register(%s): %v", id, err)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}

	var sendCount atomic.Int32
	seenAuth := make(map[string]int)
	var seenMu sync.Mutex
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			attempt := int(sendCount.Add(1))
			authID := ""
			if auth != nil {
				authID = auth.ID
			}
			seenMu.Lock()
			seenAuth[authID]++
			seenMu.Unlock()
			switch attempt {
			case 1:
				chunks := make(chan cliproxyexecutor.StreamChunk, 3)
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"Hello"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "upstream dropped", Retryable: true}}
				close(chunks)
				return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
			case 2:
				// Immediate ExecuteStream failure on the next credential — this
				// used to abort the client while auth C was still eligible.
				return nil, &Error{HTTPStatus: http.StatusBadGateway, Message: "credential b unavailable", Retryable: true}
			default:
				chunks := make(chan cliproxyexecutor.StreamChunk, 3)
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":" world"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n")}
				close(chunks)
				return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
			}
		},
	})

	original := `{"model":"cpa198-midstream-keep-trying-model","messages":[{"role":"user","content":"hi"}]}`
	stream, err := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{
		Model: model, Payload: []byte(original),
	}, cliproxyexecutor.Options{
		Stream:          true,
		SourceFormat:    sdktranslator.FormatOpenAI,
		OriginalRequest: []byte(original),
		Metadata:        map[string]any{cliproxyexecutor.RequestPathMetadataKey: "/v1/chat/completions"},
	})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("client saw error while credentials remained: %v (sends=%d auth=%v payload=%q)", streamErr, sendCount.Load(), seenAuth, payload)
	}
	if sendCount.Load() < 3 {
		t.Fatalf("upstream sends = %d, want >= 3 (must try the third credential)", sendCount.Load())
	}
	if !strings.Contains(payload, "world") {
		t.Fatalf("payload missing recovered text: %q", payload)
	}
}

func TestSpec192_PingOnlyFirstPayloadStallRetries(t *testing.T) {
	disableTransientCooldown(t)
	const (
		model  = "spec192-ping-stall-model"
		authID = "spec192-ping-stall-a"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	cfg.Codex.StreamBootstrapTimeout = "5m"
	manager.SetConfig(cfg)
	manager.SetRetryConfig(-1, time.Hour, 0)
	manager.setStreamFirstPayloadStallForTest(40 * time.Millisecond)
	if _, err := manager.Register(context.Background(), &Auth{ID: authID, Provider: "codex", Status: StatusActive}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	registry.GetGlobalRegistry().RegisterClient(authID, "codex", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })

	var sendCount atomic.Int32
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(ctx context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			attempt := int(sendCount.Add(1))
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			if attempt == 1 {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(": PING\n\n")}
				go func() {
					defer close(chunks)
					<-ctx.Done()
				}()
			} else {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{"content":"done"}}]}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n")}
				close(chunks)
			}
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	original := `{"model":"spec192-ping-stall-model","messages":[{"role":"user","content":"hi"}]}`
	stream, err := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{
		Model: model, Payload: []byte(original),
	}, cliproxyexecutor.Options{Stream: true, SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: []byte(original)})
	if err != nil {
		t.Fatalf("ExecuteStream(): %v", err)
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("ping stall leaked error: %v", streamErr)
	}
	if sendCount.Load() < 2 {
		t.Fatalf("upstream sends = %d, want >= 2", sendCount.Load())
	}
	if !strings.Contains(payload, "done") {
		t.Fatalf("payload missing recovered text: %q", payload)
	}
}
