package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func codexAlwaysFailStreamMock(mu *sync.Mutex, attempts *[]string) func(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	return func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
		mu.Lock()
		*attempts = append(*attempts, auth.ID)
		mu.Unlock()
		chunks := make(chan cliproxyexecutor.StreamChunk, 2)
		chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.created\",\"response\":{\"id\":\"codex-hold\"}}\n\n")}
		chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusServiceUnavailable, Message: "server_is_overloaded", Retryable: true}}
		close(chunks)
		return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
	}
}

func TestExecuteStreamBufferedRecoveryAfterPartialOutputSameProvider(t *testing.T) {
	const (
		model = "stream-buffered-recovery-model"
		authA = "stream-buffered-recovery-a"
		authB = "stream-buffered-recovery-b"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetUpstreamErrorRetryLimit(-1)
	for _, id := range []string{authA, authB} {
		if _, errRegister := manager.Register(context.Background(), &Auth{ID: id, Provider: "codex", Status: StatusActive}); errRegister != nil {
			t.Fatalf("Register(%s): %v", id, errRegister)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}

	var mu sync.Mutex
	var attempts []string
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			attempts = append(attempts, auth.ID)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			if auth.ID == authA {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.created\",\"response\":{\"id\":\"partial-attempt\"}}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial-should-discard\"}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusServiceUnavailable, Message: `{"error":{"code":"server_is_overloaded","message":"Our servers are currently overloaded."}}`, Retryable: true}}
			} else {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.created\",\"response\":{\"id\":\"recovered\"}}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"final-answer\"}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	stream, errExecute := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if errExecute != nil {
		t.Fatalf("ExecuteStream(): %v", errExecute)
	}
	var payload strings.Builder
	var streamErr error
	for chunk := range stream.Chunks {
		payload.Write(chunk.Payload)
		if chunk.Err != nil {
			streamErr = chunk.Err
		}
	}
	if streamErr != nil {
		t.Fatalf("buffered recovery leaked terminal error: %v", streamErr)
	}
	got := payload.String()
	if strings.Contains(got, "partial-should-discard") || strings.Contains(got, "partial-attempt") {
		t.Fatalf("partial buffered attempt leaked to client: %q", got)
	}
	if !strings.Contains(got, "final-answer") || !strings.Contains(got, "recovered") {
		t.Fatalf("recovered payload missing: %q", got)
	}
	mu.Lock()
	gotAttempts := append([]string(nil), attempts...)
	mu.Unlock()
	if len(gotAttempts) != 2 || gotAttempts[0] != authA || gotAttempts[1] != authB {
		t.Fatalf("attempts = %v, want [%s %s]", gotAttempts, authA, authB)
	}
}

func TestExecuteStreamBufferedRecoveryCrossProviderFallback(t *testing.T) {
	const (
		model     = "stream-cross-provider-model"
		codexAuth = "stream-cross-codex"
		openAuth  = "stream-cross-openai"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetUpstreamErrorRetryLimit(-1)
	manager.runtimeConfig.Store(&internalconfig.Config{Codex: internalconfig.CodexConfig{StreamBootstrapTimeout: "0"}})
	for _, item := range []struct {
		id       string
		provider string
	}{{codexAuth, "codex"}, {openAuth, "openai"}} {
		if _, errRegister := manager.Register(context.Background(), &Auth{ID: item.id, Provider: item.provider, Status: StatusActive}); errRegister != nil {
			t.Fatalf("Register(%s): %v", item.id, errRegister)
		}
		registry.GetGlobalRegistry().RegisterClient(item.id, item.provider, []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(item.id) })
	}

	var mu sync.Mutex
	var attempts []string
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			attempts = append(attempts, auth.ID)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 1)
			chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusServiceUnavailable, Message: "server_is_overloaded", Retryable: true}}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "openai",
		streamFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			attempts = append(attempts, auth.ID)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 1)
			chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"openai-final\"}]}]}}\n\n")}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	stream, errExecute := manager.ExecuteStream(context.Background(), []string{"codex", "openai"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if errExecute != nil {
		t.Fatalf("ExecuteStream(): %v", errExecute)
	}
	var payload strings.Builder
	var streamErr error
	for chunk := range stream.Chunks {
		payload.Write(chunk.Payload)
		if chunk.Err != nil {
			streamErr = chunk.Err
		}
	}
	if streamErr != nil {
		t.Fatalf("cross-provider recovery leaked error: %v", streamErr)
	}
	got := payload.String()
	if strings.Contains(got, "codex-partial") || !strings.Contains(got, "openai-final") {
		t.Fatalf("payload = %q", got)
	}
	mu.Lock()
	gotAttempts := append([]string(nil), attempts...)
	mu.Unlock()
	if len(gotAttempts) < 2 || gotAttempts[len(gotAttempts)-1] != openAuth {
		t.Fatalf("attempts = %v", gotAttempts)
	}
}

func TestExecuteStreamBufferLimitStaysUnbufferedAcrossFailover(t *testing.T) {
	const (
		model = "stream-buffer-limit-sticky-model"
		authA = "stream-buffer-limit-sticky-a"
		authB = "stream-buffer-limit-sticky-b"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetUpstreamErrorRetryLimit(-1)
	for _, id := range []string{authA, authB} {
		if _, errRegister := manager.Register(context.Background(), &Auth{ID: id, Provider: "codex", Status: StatusActive}); errRegister != nil {
			t.Fatalf("Register(%s): %v", id, errRegister)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}

	var mu sync.Mutex
	var attempts []string
	oversized := strings.Repeat("x", (1<<20)/3)
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(ctx context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			attempts = append(attempts, auth.ID)
			n := len(attempts)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 8)
			switch {
			case n == 1 && auth.ID == authA:
				// Hold-until-complete accumulates past 1MiB → buffer_limit.
				for i := 0; i < 4; i++ {
					chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.output_text.delta","delta":"` + oversized + `"}\n\n`)}
				}
				go func() {
					<-ctx.Done()
					close(chunks)
				}()
			default:
				// Failover auth recovers. Sticky forceUnbuffered keeps this
				// attempt from holding again (covered with ladder unit test).
				_ = n
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.created\",\"response\":{\"id\":\"after-limit\"}}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"sticky-unbuffered\"}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")}
				close(chunks)
			}
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	stream, errExecute := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if errExecute != nil {
		t.Fatalf("ExecuteStream(): %v", errExecute)
	}
	var payload strings.Builder
	var streamErr error
	for chunk := range stream.Chunks {
		payload.Write(chunk.Payload)
		if chunk.Err != nil {
			streamErr = chunk.Err
		}
	}
	if streamErr != nil {
		t.Fatalf("sticky unbuffered recovery leaked terminal error: %v", streamErr)
	}
	got := payload.String()
	if !strings.Contains(got, "sticky-unbuffered") {
		t.Fatalf("expected recovered unbuffered payload, got %q", got)
	}
	mu.Lock()
	gotAttempts := append([]string(nil), attempts...)
	mu.Unlock()
	if len(gotAttempts) < 2 {
		t.Fatalf("attempts = %v, want same-auth unbuffered retry after buffer limit", gotAttempts)
	}
	if gotAttempts[0] != authA || gotAttempts[1] != authA {
		t.Fatalf("attempts = %v, want %s then same-auth unbuffered retry (must not cool/hop away)", gotAttempts, authA)
	}
	// Issue #48: hold overflow is an internal recovery signal. Recording it as an
	// upstream fault would cool the healthy auth and force a hop onto gated peers.
	authState, okAuth := manager.GetByID(authA)
	if !okAuth || authState == nil {
		t.Fatal("authA missing after recovery")
	}
	if authState.Unavailable || !authState.NextRetryAfter.IsZero() {
		t.Fatalf("buffer_limit cooled authA: unavailable=%v next_retry=%v", authState.Unavailable, authState.NextRetryAfter)
	}
}

func TestExecuteStreamBufferLimitThenGatedAdmissionFailsClosed(t *testing.T) {
	const (
		model = "stream-buffer-limit-gated-model"
		authA = "stream-buffer-limit-gated-a"
		authB = "stream-buffer-limit-gated-b"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetUpstreamErrorRetryLimit(-1)
	for _, id := range []string{authA, authB} {
		if _, errRegister := manager.Register(context.Background(), &Auth{ID: id, Provider: "codex", Status: StatusActive}); errRegister != nil {
			t.Fatalf("Register(%s): %v", id, errRegister)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}

	var mu sync.Mutex
	var attempts []string
	oversized := strings.Repeat("x", (1<<20)/3)
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(ctx context.Context, auth *Auth, _ cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			attempts = append(attempts, auth.ID)
			n := len(attempts)
			mu.Unlock()
			if opts.Metadata == nil {
				opts.Metadata = map[string]any{}
			}
			opts.Metadata[cliproxyexecutor.SelectedAuthMetadataKey] = auth.ID
			if auth.ID == authB {
				return nil, &cliproxyexecutor.InferenceAdmissionError{}
			}
			chunks := make(chan cliproxyexecutor.StreamChunk, 8)
			switch {
			case n == 1 && auth.ID == authA:
				for i := 0; i < 4; i++ {
					chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.output_text.delta","delta":"` + oversized + `"}\n\n`)}
				}
				go func() {
					<-ctx.Done()
					close(chunks)
				}()
				return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
			case auth.ID == authA:
				// Same-auth unbuffered retry after buffer_limit; fail so recovery
				// can move to the gated credential and then fail closed.
				chunks <- cliproxyexecutor.StreamChunk{Err: errors.New("stream disconnected before completion: stream closed before response.completed")}
				close(chunks)
				return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
			default:
				t.Errorf("unexpected auth %s attempt %d", auth.ID, n)
				close(chunks)
				return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
			}
		},
	})

	meta := map[string]any{}
	stream, errExecute := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{
		Stream:   true,
		Metadata: meta,
	})
	if errExecute != nil {
		// Fail-closed may surface before a stream handle is returned.
		if !cliproxyexecutor.IsInferenceAdmissionError(errExecute) &&
			!strings.Contains(strings.ToLower(errExecute.Error()), "admission") &&
			!strings.Contains(strings.ToLower(errExecute.Error()), "auth") {
			t.Fatalf("ExecuteStream(): %v", errExecute)
		}
	} else {
		var streamErr error
		for chunk := range stream.Chunks {
			if chunk.Err != nil {
				streamErr = chunk.Err
			}
		}
		if streamErr == nil {
			t.Fatal("expected terminal failure after buffer limit + gated admission")
		}
		if !strings.Contains(strings.ToLower(streamErr.Error()), "admission") &&
			!strings.Contains(strings.ToLower(streamErr.Error()), "auth") &&
			!strings.Contains(strings.ToLower(streamErr.Error()), "stream_recovery_buffer_limit") &&
			!strings.Contains(strings.ToLower(streamErr.Error()), "stream disconnected") {
			t.Fatalf("terminal error = %v, want admission/auth/buffer-limit failure", streamErr)
		}
	}
	mu.Lock()
	gotAttempts := append([]string(nil), attempts...)
	mu.Unlock()
	authACount := 0
	for _, id := range gotAttempts {
		if id == authA {
			authACount++
		}
	}
	if authACount < 2 {
		t.Fatalf("authA attempts = %d in %v, want buffered then unbuffered same-auth retry", authACount, gotAttempts)
	}
	if len(gotAttempts) < 3 || gotAttempts[0] != authA {
		t.Fatalf("attempts = %v, want authA (buffered), authA (unbuffered), then gated failover", gotAttempts)
	}
	state := streamReplayStateFromMetadata(meta)
	if state == nil || !state.forceUnbuffered.Load() {
		t.Fatal("metadata must retain sticky forceUnbuffered after buffer limit")
	}
}

func TestExecuteStreamReusesStickyStateAcrossBootstrapRetry(t *testing.T) {
	const (
		model = "stream-bootstrap-sticky-model"
		authA = "stream-bootstrap-sticky-a"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetUpstreamErrorRetryLimit(-1)
	if _, errRegister := manager.Register(context.Background(), &Auth{ID: authA, Provider: "codex", Status: StatusActive}); errRegister != nil {
		t.Fatalf("Register: %v", errRegister)
	}
	registry.GetGlobalRegistry().RegisterClient(authA, "codex", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authA) })

	var mu sync.Mutex
	var attempts []string
	oversized := strings.Repeat("x", (1<<20)/3)
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(ctx context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			attempts = append(attempts, auth.ID)
			n := len(attempts)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 8)
			switch {
			case n == 1:
				// First top-level call: overflow the hold buffer.
				for i := 0; i < 4; i++ {
					chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.output_text.delta","delta":"` + oversized + `"}\n\n`)}
				}
				go func() {
					<-ctx.Done()
					close(chunks)
				}()
			case n == 2:
				// Same-call unbuffered recovery after buffer_limit.
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.created\",\"response\":{\"id\":\"first-ok\"}}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"first-ok\"}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")}
				close(chunks)
			default:
				// Second top-level ExecuteStream (HTTP bootstrap retry) must start
				// unbuffered via Metadata. Oversized deltas would re-trigger
				// buffer_limit if hold-until-complete were wrongly restored.
				for i := 0; i < 4; i++ {
					chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.output_text.delta","delta":"` + oversized + `"}\n\n`)}
				}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")}
				close(chunks)
			}
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	meta := map[string]any{}
	stream, errExecute := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{
		Stream:   true,
		Metadata: meta,
	})
	if errExecute != nil {
		t.Fatalf("first ExecuteStream(): %v", errExecute)
	}
	var firstPayload strings.Builder
	var firstErr error
	for chunk := range stream.Chunks {
		firstPayload.Write(chunk.Payload)
		if chunk.Err != nil {
			firstErr = chunk.Err
		}
	}
	if firstErr != nil {
		t.Fatalf("first ExecuteStream leaked error: %v", firstErr)
	}
	if !strings.Contains(firstPayload.String(), "first-ok") {
		t.Fatalf("first ExecuteStream payload = %q", firstPayload.String())
	}
	if state := streamReplayStateFromMetadata(meta); state == nil || !state.forceUnbuffered.Load() {
		t.Fatal("first ExecuteStream must persist forceUnbuffered on Metadata")
	}

	stream, errExecute = manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{
		Stream:   true,
		Metadata: meta,
	})
	if errExecute != nil {
		t.Fatalf("bootstrap ExecuteStream(): %v", errExecute)
	}
	var secondErr error
	for chunk := range stream.Chunks {
		if chunk.Err != nil {
			secondErr = chunk.Err
		}
	}
	if secondErr != nil {
		t.Fatalf("bootstrap reuse must stay unbuffered; got %v", secondErr)
	}
	mu.Lock()
	gotAttempts := append([]string(nil), attempts...)
	mu.Unlock()
	if len(gotAttempts) < 3 {
		t.Fatalf("attempts = %v, want first overflow, same-call recovery, then bootstrap reuse", gotAttempts)
	}
}

func TestExecuteStreamBufferedRecoveryCancelsAndReleases(t *testing.T) {
	const (
		model = "stream-cancel-recovery-model"
		authA = "stream-cancel-recovery-a"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetUpstreamErrorRetryLimit(-1)
	if _, errRegister := manager.Register(context.Background(), &Auth{ID: authA, Provider: "codex", Status: StatusActive}); errRegister != nil {
		t.Fatalf("Register: %v", errRegister)
	}
	registry.GetGlobalRegistry().RegisterClient(authA, "codex", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authA) })

	started := make(chan struct{})
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(ctx context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			chunks := make(chan cliproxyexecutor.StreamChunk, 1)
			chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"hold-me\"}\n\n")}
			close(started)
			go func() {
				<-ctx.Done()
				close(chunks)
			}()
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	stream, errExecute := manager.ExecuteStream(ctx, []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if errExecute != nil {
		t.Fatalf("ExecuteStream(): %v", errExecute)
	}
	<-started
	cancel()
	var sawPayload bool
	for chunk := range stream.Chunks {
		if len(chunk.Payload) > 0 {
			sawPayload = true
		}
	}
	if sawPayload {
		t.Fatalf("canceled buffered stream released payload to client")
	}
}

func TestExecuteStreamDisableStreamReplaySkipsRecovery(t *testing.T) {
	const (
		model = "stream-disable-replay-model"
		authA = "stream-disable-replay-a"
		authB = "stream-disable-replay-b"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetUpstreamErrorRetryLimit(-1)
	for _, id := range []string{authA, authB} {
		if _, errRegister := manager.Register(context.Background(), &Auth{ID: id, Provider: "codex", Status: StatusActive}); errRegister != nil {
			t.Fatalf("Register(%s): %v", id, errRegister)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
	var mu sync.Mutex
	var attempts []string
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			attempts = append(attempts, auth.ID)
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 2)
			chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"tool-side-effect\"}\n\n")}
			chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusServiceUnavailable, Message: "server_is_overloaded", Retryable: true}}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})
	stream, errExecute := manager.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{
		Stream:   true,
		Metadata: map[string]any{"disable_stream_replay": true},
	})
	if errExecute != nil {
		t.Fatalf("ExecuteStream(): %v", errExecute)
	}
	var streamErr error
	for chunk := range stream.Chunks {
		if chunk.Err != nil {
			streamErr = chunk.Err
		}
	}
	if streamErr == nil {
		t.Fatal("expected terminal overload when stream replay is disabled")
	}
	mu.Lock()
	gotAttempts := append([]string(nil), attempts...)
	mu.Unlock()
	if len(gotAttempts) != 1 || gotAttempts[0] != authA {
		t.Fatalf("attempts = %v, want only %s", gotAttempts, authA)
	}
}

// TestUnboundedStreamRecoveryStopsWhenRemainingAuthsUnselectable covers CPA#199:
// request-retry=-1 must not spin stream recovery keepalives forever when the
// failed auth is excluded and every other registered auth is unselectable
// (disabled). That path never reaches the provider, so continuing would be the
// forbidden dry-wait third state from CPA#120.
func TestUnboundedStreamRecoveryStopsWhenRemainingAuthsUnselectable(t *testing.T) {
	const (
		model = "stream-zombie-recovery-model"
		authA = "stream-zombie-recovery-a"
		authB = "stream-zombie-recovery-b"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetRetryConfig(-1, 0, 0)
	manager.runtimeConfig.Store(&internalconfig.Config{Codex: internalconfig.CodexConfig{StreamBootstrapTimeout: "0"}})
	if _, errRegister := manager.Register(context.Background(), &Auth{ID: authA, Provider: "codex", Status: StatusActive}); errRegister != nil {
		t.Fatalf("Register(%s): %v", authA, errRegister)
	}
	if _, errRegister := manager.Register(context.Background(), &Auth{ID: authB, Provider: "codex", Status: StatusDisabled, Disabled: true}); errRegister != nil {
		t.Fatalf("Register(%s): %v", authB, errRegister)
	}
	for _, id := range []string{authA, authB} {
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}

	var mu sync.Mutex
	var attempts []string
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			attempts = append(attempts, auth.ID)
			n := len(attempts)
			mu.Unlock()
			if auth.ID != authA || n > 8 {
				return nil, &Error{HTTPStatus: http.StatusBadRequest, Message: "unexpected recovery send"}
			}
			chunks := make(chan cliproxyexecutor.StreamChunk, 3)
			chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.created\",\"response\":{\"id\":\"zombie-attempt\"}}\n\n")}
			chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n")}
			chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "upstream_unavailable", Retryable: true}}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, errExecute := manager.ExecuteStream(ctx, []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if errExecute != nil {
		t.Fatalf("ExecuteStream(): %v", errExecute)
	}
	var streamErr error
	for chunk := range stream.Chunks {
		if chunk.Err != nil {
			streamErr = chunk.Err
		}
	}
	if ctx.Err() == context.DeadlineExceeded {
		t.Fatal("CPA#199: unbounded recovery dry-waited until test deadline instead of returning")
	}
	if streamErr == nil {
		t.Fatal("expected terminal error after unselectable remaining auths")
	}
	mu.Lock()
	gotAttempts := append([]string(nil), attempts...)
	mu.Unlock()
	if len(gotAttempts) == 0 {
		t.Fatal("expected at least one upstream attempt before stop")
	}
	if len(gotAttempts) > 8 {
		t.Fatalf("attempts = %v, want a short finite ladder before selection-stop", gotAttempts)
	}
	for _, id := range gotAttempts {
		if id != authA {
			t.Fatalf("attempted unselectable auth %q: %v", id, gotAttempts)
		}
	}
}

func TestExecuteStreamAllExcludedReturnsCredentialSelectionFailure(t *testing.T) {
	const (
		model = "all-excluded-model"
		authA = "all-excluded-a"
		authB = "all-excluded-b"
	)
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetUpstreamErrorRetryLimit(-1)
	for _, id := range []string{authA, authB} {
		_, _ = manager.Register(context.Background(), &Auth{ID: id, Provider: "codex", Status: StatusActive})
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			t.Fatal("stream should not start when all auths are excluded")
			return nil, nil
		},
	})
	ctx := withStreamReplayDisabled(withStreamReplayExcludedAuthIDs(context.Background(), []string{authA, authB}))
	_, err := manager.ExecuteStream(ctx, []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if err == nil {
		t.Fatal("expected error")
	}
	if !isCredentialSelectionFailure(err) {
		t.Fatalf("err=%v credSelection=%v", err, isCredentialSelectionFailure(err))
	}
	var authErr *Error
	if errors.As(err, &authErr) {
		t.Logf("code=%q", authErr.Code)
	}
}
