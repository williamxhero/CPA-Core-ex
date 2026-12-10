package auth

// fork-requirement: CORE-08

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// registerOverloadAuths registers n active codex credentials with descending priority so the
// selection order is deterministic, and returns their IDs in expected pick order.
func registerOverloadAuths(t *testing.T, m *Manager, n int) []string {
	t.Helper()
	reg := registry.GetGlobalRegistry()
	ids := make([]string, 0, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("auth-overload-%d", i+1)
		auth := &Auth{
			ID:       id,
			Provider: "codex",
			Status:   StatusActive,
			// Higher priority is picked first, so descending values keep the order stable.
			Attributes: map[string]string{"priority": fmt.Sprintf("%d", 100-i)},
		}
		reg.RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "gpt-5.6-terra"}})
		if _, err := m.Register(context.Background(), auth); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
		ids = append(ids, id)
	}
	t.Cleanup(func() {
		for _, id := range ids {
			reg.UnregisterClient(id)
		}
	})
	return ids
}

func overloadStatusError() customStatusError {
	return customStatusError{
		code: http.StatusServiceUnavailable,
		msg:  `{"error":{"type":"service_unavailable_error","code":"server_is_overloaded","message":"Our servers are currently overloaded. Please try again later.","param":null}}`,
	}
}

func capacityStatusError() customStatusError {
	return customStatusError{
		code: http.StatusTooManyRequests,
		msg:  `{"error":{"message":"Selected model is at capacity. Please try a different model."}}`,
	}
}

func successStreamResult() *cliproxyexecutor.StreamResult {
	ch := make(chan cliproxyexecutor.StreamChunk, 2)
	ch <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.output_item.added"}`)}
	ch <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.completed"}`)}
	close(ch)
	return &cliproxyexecutor.StreamResult{
		Headers: http.Header{"Content-Type": []string{"text/event-stream"}},
		Chunks:  ch,
	}
}

// With stream-bootstrap-buffering enabled the codex executor returns the overload rejection
// synchronously instead of relaying it in-stream. This test pins the operational question: with
// request-retry=5 and max-retry-credentials=6, do three consecutive overloaded accounts get
// skipped so the fourth credential serves the request?
func TestExecuteStream_BootstrapOverload_SkipsConsecutiveOverloadedCredentials(t *testing.T) {
	previous := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(previous) })

	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(5, 0, 6)
	ids := registerOverloadAuths(t, m, 6)

	var mu sync.Mutex
	var order []string
	overloaded := map[string]bool{ids[0]: true, ids[1]: true, ids[2]: true}

	m.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			order = append(order, auth.ID)
			mu.Unlock()
			if overloaded[auth.ID] {
				return nil, overloadStatusError()
			}
			return successStreamResult(), nil
		},
	})

	result, err := m.ExecuteStream(context.Background(), []string{"codex"},
		cliproxyexecutor.Request{Model: "gpt-5.6-terra"}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatalf("expected the request to survive three overloaded credentials: %v", err)
	}
	if result == nil {
		t.Fatal("expected a stream result from the fourth credential")
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("unexpected chunk error: %v", chunk.Err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 4 {
		t.Fatalf("attempted %d credentials (%v), want exactly 4", len(order), order)
	}
	for i := 0; i < 3; i++ {
		if overloaded[order[i]] != true {
			t.Fatalf("attempt %d used %s, expected one of the overloaded credentials", i+1, order[i])
		}
	}
	if overloaded[order[3]] {
		t.Fatalf("final attempt used overloaded credential %s", order[3])
	}
}

func TestExecuteStream_BootstrapCapacity_SkipsConsecutiveOverloadedCredentials(t *testing.T) {
	previous := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(previous) })

	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(5, 0, 6)
	ids := registerOverloadAuths(t, m, 6)

	var mu sync.Mutex
	var order []string
	atCapacity := map[string]bool{ids[0]: true, ids[1]: true, ids[2]: true}

	m.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			order = append(order, auth.ID)
			mu.Unlock()
			if atCapacity[auth.ID] {
				return nil, capacityStatusError()
			}
			return successStreamResult(), nil
		},
	})

	result, err := m.ExecuteStream(context.Background(), []string{"codex"},
		cliproxyexecutor.Request{Model: "gpt-5.6-terra"}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatalf("expected the request to survive three at-capacity credentials: %v", err)
	}
	if result == nil {
		t.Fatal("expected a stream result from the fourth credential")
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("unexpected chunk error: %v", chunk.Err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 4 {
		t.Fatalf("attempted %d credentials (%v), want exactly 4", len(order), order)
	}
	for i := 0; i < 3; i++ {
		if atCapacity[order[i]] != true {
			t.Fatalf("attempt %d used %s, expected one of the at-capacity credentials", i+1, order[i])
		}
	}
	if atCapacity[order[3]] {
		t.Fatalf("final attempt used at-capacity credential %s", order[3])
	}
}

// Ex request-retry contract: follow configured request-retry rounds with real
// sends; once no eligible credential can be sent (and max-retry-interval does
// not permit waiting out cooldown), return the last upstream failure. No idle
// third state of empty-pool spinning.
func TestExecuteStream_BootstrapOverload_StopsAtCredentialBudget(t *testing.T) {
	previous := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(previous) })

	m := NewManager(nil, nil, nil)
	// Six credentials exist and only four may be attempted in one round.
	// max-retry-interval 0 means no cooldown wait between rounds.
	m.SetRetryConfig(5, 0, 4)
	registerOverloadAuths(t, m, 6)

	overload := overloadStatusError()
	var mu sync.Mutex
	attempts := 0
	m.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			attempts++
			mu.Unlock()
			return nil, overload
		},
	})

	started := time.Now()
	result, err := m.ExecuteStream(context.Background(), []string{"codex"},
		cliproxyexecutor.Request{Model: "gpt-5.6-terra"}, cliproxyexecutor.Options{})
	elapsed := time.Since(started)
	if elapsed > 5*time.Second {
		t.Fatalf("ExecuteStream took %s; idle empty-pool waiting is not a request-retry round", elapsed)
	}
	var statusErr cliproxyexecutor.StatusError
	if result != nil || !errors.As(err, &statusErr) || statusErr.StatusCode() != http.StatusServiceUnavailable || statusErr.Error() != overload.Error() {
		t.Fatalf("ExecuteStream = (%v, %v), want no stream and the last upstream 503 overload", result, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if attempts == 0 {
		t.Fatal("expected at least one attempt")
	}
	// Unset transient cooldown leaves every credential selectable, so the
	// request keeps sending: four credentials on the first sweep plus five
	// request-retry sweeps. It must stop at that budget instead of waiting.
	if attempts != 24 {
		t.Fatalf("attempts = %d, want 24 real sends across the request-retry budget", attempts)
	}
	t.Logf("total upstream attempts across retry sweeps: %d in %s", attempts, elapsed)
}
