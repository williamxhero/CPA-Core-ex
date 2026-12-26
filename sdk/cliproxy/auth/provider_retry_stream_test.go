package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// providerRetryStreamExecutor is the stream seam for same-provider retry.
// A positive failRemaining returns 502 before any chunk. stream, when set,
// decides the result instead.
type providerRetryStreamExecutor struct {
	providerRetryScriptExecutor
	stream func(authID string, call int) (*cliproxyexecutor.StreamResult, error)
}

type providerRetryBudgetStreamExecutor struct {
	providerRetryStreamExecutor
}

func (e *providerRetryBudgetStreamExecutor) ExecuteStream(ctx context.Context, auth *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	cliproxyexecutor.MarkUpstreamAttempt(ctx)
	if err := cliproxyexecutor.MarkBusinessUpstreamAttempt(ctx); err != nil {
		return nil, err
	}
	return e.providerRetryStreamExecutor.ExecuteStream(ctx, auth, req, opts)
}

func (e *providerRetryStreamExecutor) ExecuteStream(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	e.mu.Lock()
	if e.calls == nil {
		e.calls = make(map[string]int)
	}
	e.calls[auth.ID]++
	call := e.calls[auth.ID]
	remaining := e.failRemaining[auth.ID]
	if remaining > 0 {
		e.failRemaining[auth.ID]--
	}
	stream := e.stream
	e.mu.Unlock()
	if e.log != nil {
		e.log.add(auth.ID)
	}
	if stream != nil {
		return stream(auth.ID, call)
	}
	if remaining > 0 {
		return nil, &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
	}
	return providerRetryCompletedStream(auth.ID), nil
}

func providerRetryCompletedStream(id string) *cliproxyexecutor.StreamResult {
	chunks := make(chan cliproxyexecutor.StreamChunk, 1)
	payload := "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"" + id + "\",\"status\":\"completed\"}}\n\n"
	chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(payload)}
	close(chunks)
	return &cliproxyexecutor.StreamResult{Chunks: chunks}
}

func drainProviderRetryStream(t *testing.T, stream *cliproxyexecutor.StreamResult) (string, error) {
	t.Helper()
	if stream == nil || stream.Chunks == nil {
		t.Fatal("missing stream")
	}
	var payload strings.Builder
	var streamErr error
	for chunk := range stream.Chunks {
		payload.Write(chunk.Payload)
		if chunk.Err != nil && streamErr == nil {
			streamErr = chunk.Err
		}
	}
	return payload.String(), streamErr
}

func TestExecuteStreamHTTP2PeerProtocolError(t *testing.T) {
	const model = "gpt-6.3-astra"
	reset := errors.New(`Post "https://example.test/v1/responses": stream error: stream ID 1; PROTOCOL_ERROR; received from peer`)
	for _, tc := range []struct {
		name     string
		failures int
		want     []string
	}{
		{"recover", 1, []string{"a", "a"}},
		{"switch", 7, []string{"a", "a", "a", "a", "a", "a", "a", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := NewManager(nil, &FillFirstSelector{}, nil)
			cfg := &internalconfig.Config{ProviderTransientRetries: 6, MinRetryInterval: 3}
			cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
			m.SetConfig(cfg)
			m.SetRetryConfig(0, time.Hour, 0)
			m.SetMinRetryInterval(3 * time.Second)
			clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Now())}
			m.SetContinuityClockForTest(clock)
			for id, priority := range map[string]string{"a": "100", "b": "10"} {
				registerProviderRetryAuth(t, m, &Auth{ID: id, Provider: "codex", Status: StatusActive, Attributes: map[string]string{"priority": priority}}, model)
			}
			log := &providerRetryLog{}
			m.RegisterExecutor(&providerRetryBudgetStreamExecutor{providerRetryStreamExecutor: providerRetryStreamExecutor{
				providerRetryScriptExecutor: providerRetryScriptExecutor{provider: "codex", log: log},
				stream: func(id string, call int) (*cliproxyexecutor.StreamResult, error) {
					if id == "a" && call <= tc.failures {
						return nil, reset
					}
					return providerRetryCompletedStream(id), nil
				},
			}})
			ctx := WithFreshRequestBudget(t.Context())
			stream, err := m.ExecuteStream(ctx, []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{
				Stream: true, SourceFormat: sdktranslator.FormatOpenAIResponse,
				Metadata: map[string]any{cliproxyexecutor.RequestPathMetadataKey: "/v1/responses"},
			})
			if err != nil {
				t.Fatalf("%v, calls %v", err, log.snapshot())
			}
			if payload, err := drainProviderRetryStream(t, stream); err != nil || strings.Count(payload, "response.completed") != 1 {
				t.Fatalf("payload %q, err %v", payload, err)
			}
			requireCallOrder(t, log.snapshot(), tc.want)
			waits := make([]time.Duration, min(tc.failures, 6))
			for i := range waits {
				waits[i] = 3 * time.Second
			}
			requireNearWaits(t, clock.waits(), waits...)
			if b, ok := RequestBudgetSnapshotFromContext(ctx); !ok || b.Attempts != len(tc.want) || b.SameCredentialWait != time.Duration(len(waits))*3*time.Second {
				t.Fatalf("unexpected retry accounting: %+v", b)
			}
		})
	}
}

func TestHTTP2PeerProtocolErrorImageOutcomeUnknown(t *testing.T) {
	disableTransientCooldown(t)
	for _, streaming := range []bool{false, true} {
		name := "nonstream"
		if streaming {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			const model = "image-peer-reset"
			m := newProviderRetryManager(6, 0, 0, time.Hour)
			registerProviderRetryAuth(t, m, &Auth{ID: "img", Provider: "codex", Status: StatusActive}, model)
			exec := &transportThenSuccessExecutor{identifier: "codex", fail: errors.New("stream error: stream ID 1; PROTOCOL_ERROR; received from peer")}
			m.RegisterExecutor(exec)
			req := cliproxyexecutor.Request{Model: model, Payload: []byte(`{"tools":[{"type":"image_generation"}]}`)}
			opts := cliproxyexecutor.Options{Stream: streaming, OriginalRequest: req.Payload}
			var err error
			if streaming {
				var stream *cliproxyexecutor.StreamResult
				stream, err = m.ExecuteStream(t.Context(), []string{"codex"}, req, opts)
				if err == nil {
					_, err = drainProviderRetryStream(t, stream)
				}
			} else {
				_, err = m.Execute(t.Context(), []string{"codex"}, req, opts)
			}
			if err == nil || exec.callCount() != 1 {
				t.Fatalf("expected one failed send, got %d, err %v", exec.callCount(), err)
			}
		})
	}
}

func TestExecuteStream_FirstChunkFailureN2CallsProviderThreeTimesThenSwitches(t *testing.T) {
	disableTransientCooldown(t)
	const model = "stream-provider-retry-n2-switch"
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	providerA := "stream-retry-n2-a"
	providerB := "stream-retry-n2-b"
	authA := &Auth{ID: "stream-n2-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "stream-n2-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerA, log: log, failRemaining: map[string]int{authA.ID: 9}},
	})
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerB, log: log},
	})

	stream, err := manager.ExecuteStream(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, calls %v", err, log.snapshot())
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("stream error = %v, payload %q, calls %v", streamErr, payload, log.snapshot())
	}
	if !strings.Contains(payload, authB.ID) {
		t.Fatalf("payload = %q, want %s, calls %v", payload, authB.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID, authA.ID, authB.ID})
}

func TestPersistentRetrySoleCredentialUsesSameCredentialCooldown(t *testing.T) {
	setTransientCooldownSeconds(t, 0)
	const model, authID = persistentRetryPilotModel, "persistent-sole-cooldown-auth"
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 0, MinRetryInterval: 3}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	cfg.Routing.ProviderScheduling.PersistentRetryModels = []string{model}
	manager.SetConfig(cfg)
	manager.SetRetryConfig(-1, time.Hour, 0)
	manager.SetMinRetryInterval(3 * time.Second)
	clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Now())}
	manager.SetContinuityClockForTest(clock)
	auth := &Auth{ID: authID, Provider: "codex", Status: StatusActive}
	registerProviderRetryAuth(t, manager, auth, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryBudgetStreamExecutor{
		providerRetryStreamExecutor: providerRetryStreamExecutor{
			providerRetryScriptExecutor: providerRetryScriptExecutor{provider: "codex", log: log, failRemaining: map[string]int{authID: 1}},
		},
	})

	ctx := WithFreshRequestBudget(t.Context())
	stream, err := manager.ExecuteStream(ctx, []string{"codex"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{
		Stream:       true,
		SourceFormat: sdktranslator.FormatOpenAIResponse,
		Metadata:     map[string]any{cliproxyexecutor.RequestPathMetadataKey: "/v1/responses"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := drainProviderRetryStream(t, stream); err != nil {
		t.Fatal(err)
	}
	requireCallOrder(t, log.snapshot(), []string{authID, authID})
	requireNearWaits(t, clock.waits(), 3*time.Second)
}

func TestExecuteStream_N0SwitchesProviderImmediately(t *testing.T) {
	disableTransientCooldown(t)
	const model = "stream-provider-retry-n0-switch"
	manager := newProviderRetryManager(0, 0, 0, time.Hour)
	providerA := "stream-retry-n0-a"
	providerB := "stream-retry-n0-b"
	authA := &Auth{ID: "stream-n0-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "stream-n0-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerA, log: log, failRemaining: map[string]int{authA.ID: 9}},
	})
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerB, log: log},
	})

	stream, err := manager.ExecuteStream(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, calls %v", err, log.snapshot())
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("stream error = %v, payload %q, calls %v", streamErr, payload, log.snapshot())
	}
	if !strings.Contains(payload, authB.ID) {
		t.Fatalf("payload = %q, want %s, calls %v", payload, authB.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authB.ID})
}

func TestExecuteStream_ReplayUnsafeDoesNotStayOnProvider(t *testing.T) {
	disableTransientCooldown(t)
	const model = "stream-provider-retry-unsafe"
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	providerA := "stream-retry-unsafe-a"
	providerB := "stream-retry-unsafe-b"
	authA := &Auth{ID: "stream-unsafe-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "stream-unsafe-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerA, log: log, failRemaining: map[string]int{authA.ID: 9}},
	})
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerB, log: log},
	})
	req := cliproxyexecutor.Request{Model: model, Payload: []byte(`{"previous_response_id":"resp_kept"}`)}

	stream, err := manager.ExecuteStream(context.Background(), []string{providerA, providerB}, req, cliproxyexecutor.Options{Stream: true})
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, calls %v", err, log.snapshot())
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("stream error = %v, payload %q, calls %v", streamErr, payload, log.snapshot())
	}
	if !strings.Contains(payload, authB.ID) {
		t.Fatalf("payload = %q, want %s, calls %v", payload, authB.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authB.ID})
}

func TestExecuteStream_ImageGenerationTransientRetriesSameProvider(t *testing.T) {
	disableTransientCooldown(t)
	const model = "stream-provider-retry-image-generation"
	manager := newProviderRetryManager(1, 0, 0, time.Hour)
	provider := "stream-retry-image-generation"
	auth := &Auth{ID: "stream-image-generation-auth", Provider: provider, Status: StatusActive}
	registerProviderRetryAuth(t, manager, auth, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{
			provider:      provider,
			log:           log,
			failRemaining: map[string]int{auth.ID: 1},
		},
	})

	stream, err := manager.ExecuteStream(context.Background(), []string{provider}, cliproxyexecutor.Request{
		Model:   model,
		Payload: []byte(`{"tools":[{"type":"image_generation"}]}`),
	}, cliproxyexecutor.Options{Stream: true})
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, calls %v", err, log.snapshot())
	}
	if _, err := drainProviderRetryStream(t, stream); err != nil {
		t.Fatalf("stream error = %v, calls %v", err, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{auth.ID, auth.ID})
}

func TestExecuteStream_CommittedTextUsesMidstreamContinue(t *testing.T) {
	disableTransientCooldown(t)
	const model = "stream-provider-retry-committed"
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	manager.SetUpstreamErrorRetryLimit(-1)
	providerA := "stream-retry-committed-a"
	providerB := "stream-retry-committed-b"
	authA := &Auth{ID: "stream-committed-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "stream-committed-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerA, log: log},
		stream: func(authID string, call int) (*cliproxyexecutor.StreamResult, error) {
			chunks := make(chan cliproxyexecutor.StreamChunk, 3)
			if call == 1 {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"visible\"}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway", Retryable: true}}
			} else {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\"visible\"}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.output_text.delta\",\"delta\":\" again\"}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"ok\",\"status\":\"completed\"}}\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerB, log: log},
	})

	original := []byte(`{"model":"stream-provider-retry-committed","input":"hello"}`)
	stream, err := manager.ExecuteStream(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model, Payload: original}, cliproxyexecutor.Options{
		Stream:          true,
		SourceFormat:    sdktranslator.FormatOpenAIResponse,
		OriginalRequest: original,
	})
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, calls %v", err, log.snapshot())
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("expected mid-stream text_continue recovery, stream error = %v, calls %v", streamErr, log.snapshot())
	}
	class, snap := ClassifyMidstreamForwarded([]byte(payload))
	if class != MidstreamRecoveryTextContinue || snap.AssistantPlainText != "visible again" {
		t.Fatalf("payload text = %q, calls %v", snap.AssistantPlainText, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID})
}

func TestExecuteStream_EnforceMatchesLegacySameProviderRetry(t *testing.T) {
	disableTransientCooldown(t)
	const model = "stream-provider-retry-enforce"
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	manager.SetConfig(cfg)
	manager.SetUpstreamErrorRetryLimit(0)
	manager.SetRetryConfig(0, time.Hour, 0)
	providerA := "stream-retry-enforce-a"
	providerB := "stream-retry-enforce-b"
	authA := &Auth{ID: "stream-enforce-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "stream-enforce-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerA, log: log, failRemaining: map[string]int{authA.ID: 2}},
	})
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerB, log: log},
	})

	stream, err := manager.ExecuteStream(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, calls %v", err, log.snapshot())
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("stream error = %v, payload %q, calls %v", streamErr, payload, log.snapshot())
	}
	if !strings.Contains(payload, authA.ID) {
		t.Fatalf("payload = %q, want %s, calls %v", payload, authA.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID, authA.ID})
}

func TestExecuteStream_RebindOnNeverStaysOnProvider(t *testing.T) {
	disableTransientCooldown(t)
	const model = "stream-provider-retry-rebind-never"
	manager := NewManager(nil, nil, nil)
	manager.SetConfig(&internalconfig.Config{ProviderTransientRetries: 2})
	manager.SetUpstreamErrorRetryLimit(0)
	manager.SetRetryConfig(0, time.Hour, 0)
	affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &FillFirstSelector{},
		TTL:      time.Hour,
		RebindOn: SessionAffinityRebindOnNever,
	})
	t.Cleanup(affinity.Stop)
	manager.SetSelector(affinity)
	providerA := "stream-retry-rebind-a"
	providerB := "stream-retry-rebind-b"
	authA := &Auth{ID: "stream-rebind-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "stream-rebind-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	var armed bool
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerA, log: log},
		stream: func(authID string, _ int) (*cliproxyexecutor.StreamResult, error) {
			if armed {
				return nil, &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
			}
			return providerRetryCompletedStream(authID), nil
		},
	})
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerB, log: log},
	})
	opts := cliproxyexecutor.Options{Stream: true, Headers: http.Header{"Session-Id": []string{"stream-rebind-never"}}}
	stream, err := manager.ExecuteStream(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, opts)
	if err != nil {
		t.Fatalf("bind ExecuteStream() error = %v, calls %v", err, log.snapshot())
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil || !strings.Contains(payload, authA.ID) {
		t.Fatalf("bind payload %q err %v calls %v", payload, streamErr, log.snapshot())
	}
	armed = true
	log.mu.Lock()
	log.order = nil
	log.mu.Unlock()
	_, err = manager.ExecuteStream(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, opts)
	if err == nil {
		t.Fatal("expected terminal error")
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID, authA.ID})
}

func TestExecuteStream_ReplayLadderSharesProviderCap(t *testing.T) {
	disableTransientCooldown(t)
	const model = "stream-provider-retry-ladder"
	manager := newProviderRetryManager(2, -1, 0, time.Hour)
	providerA := "stream-retry-ladder-a"
	providerB := "stream-retry-ladder-b"
	authA := &Auth{ID: "stream-ladder-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "stream-ladder-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerA, log: log},
		stream: func(authID string, call int) (*cliproxyexecutor.StreamResult, error) {
			if call == 1 {
				chunks := make(chan cliproxyexecutor.StreamChunk, 2)
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("data: {\"type\":\"response.created\",\"response\":{\"id\":\"hold\"}}\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}}
				close(chunks)
				return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
			}
			return nil, &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
		},
	})
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerB, log: log},
	})

	stream, err := manager.ExecuteStream(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, calls %v", err, log.snapshot())
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("stream error = %v, payload %q, calls %v", streamErr, payload, log.snapshot())
	}
	if !strings.Contains(payload, authB.ID) {
		t.Fatalf("payload = %q, want %s, calls %v", payload, authB.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID, authA.ID, authB.ID})
}

func TestExecuteStream_ConfiguredPilotModelStaysForProviderRetries(t *testing.T) {
	// persistent-retry-models used to suppress same-provider stays. The shared
	// n=2 budget now applies to gpt-6.2-sol the same way it applies to any model.
	disableTransientCooldown(t)
	const model = "gpt-6.2-sol"
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	cfg.Routing.ProviderScheduling.PersistentRetryModels = []string{model}
	manager.SetConfig(cfg)
	manager.SetUpstreamErrorRetryLimit(0)
	manager.SetRetryConfig(0, time.Hour, 0)
	providerA := "pilot-gate-a"
	providerB := "pilot-gate-b"
	authA := &Auth{ID: "pilot-gate-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "pilot-gate-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerA, log: log, failRemaining: map[string]int{authA.ID: 9}},
	})
	manager.RegisterExecutor(&providerRetryStreamExecutor{
		providerRetryScriptExecutor: providerRetryScriptExecutor{provider: providerB, log: log},
	})
	opts := cliproxyexecutor.Options{
		Stream:       true,
		SourceFormat: sdktranslator.FormatOpenAI,
		Metadata:     map[string]any{cliproxyexecutor.RequestPathMetadataKey: "/v1/chat/completions"},
	}

	stream, err := manager.ExecuteStream(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, opts)
	if err != nil {
		t.Fatalf("ExecuteStream() error = %v, calls %v", err, log.snapshot())
	}
	payload, streamErr := drainProviderRetryStream(t, stream)
	if streamErr != nil {
		t.Fatalf("stream error = %v, payload %q, calls %v", streamErr, payload, log.snapshot())
	}
	if !strings.Contains(payload, authB.ID) {
		t.Fatalf("payload = %q, want %s, calls %v", payload, authB.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID, authA.ID, authB.ID})
}

func TestExecuteStream_AliasPoolStopsAtOnePlusN(t *testing.T) {
	disableTransientCooldown(t)
	const alias = "stream-alias-budget"
	upstreamErr := &Error{HTTPStatus: http.StatusBadGateway, Message: "bootstrap failed", Retryable: true}
	executor := &openAICompatPoolExecutor{
		id: openAICompatPoolProviderKey,
		streamFirstErrors: map[string]error{
			"alias-a": upstreamErr,
			"alias-b": upstreamErr,
			"alias-c": upstreamErr,
		},
		streamAttempts: map[string]bool{"alias-a": true, "alias-b": true, "alias-c": true},
	}
	manager := newOpenAICompatPoolTestManager(t, alias, []internalconfig.OpenAICompatibilityModel{
		{Name: "alias-a", Alias: alias},
		{Name: "alias-b", Alias: alias},
		{Name: "alias-c", Alias: alias},
	}, executor)
	manager.SetConfig(&internalconfig.Config{
		ProviderTransientRetries: 1,
		OpenAICompatibility: []internalconfig.OpenAICompatibility{{
			Name: "pool",
			Models: []internalconfig.OpenAICompatibilityModel{
				{Name: "alias-a", Alias: alias},
				{Name: "alias-b", Alias: alias},
				{Name: "alias-c", Alias: alias},
			},
		}},
	})
	manager.SetUpstreamErrorRetryLimit(0)
	manager.SetRetryConfig(0, time.Hour, 0)

	result, err := manager.ExecuteStream(context.Background(), []string{openAICompatPoolProviderKey}, cliproxyexecutor.Request{Model: alias}, cliproxyexecutor.Options{Stream: true})
	requireCallOrder(t, executor.StreamModels(), []string{"alias-a", "alias-b"})
	if err == nil {
		payload, streamErr := drainProviderRetryStream(t, result)
		if streamErr == nil {
			t.Fatalf("stream completed after the provider budget, payload %q", payload)
		}
	}
}
