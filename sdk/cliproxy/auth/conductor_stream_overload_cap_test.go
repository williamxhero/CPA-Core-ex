package auth

// fork-requirement: CORE-08

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func TestExecuteStream_BootstrapOverload_StopsAtPerRoundCredentialCap(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(5, 0, 4)
	// Measure one credential sweep, independently of the legacy retry policy.
	m.SetUpstreamErrorRetryLimit(0)
	registerOverloadAuths(t, m, 6)

	overload := overloadStatusError()
	var mu sync.Mutex
	var sends []string
	m.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			mu.Lock()
			sends = append(sends, auth.ID)
			mu.Unlock()
			return nil, overload
		},
	})

	// The deadline bounds a regression; it is not a successful exit condition.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result, err := m.ExecuteStream(ctx, []string{"codex"},
		cliproxyexecutor.Request{Model: "gpt-5.6-terra"}, cliproxyexecutor.Options{})
	if ctx.Err() != nil {
		t.Fatalf("ExecuteStream did not return before cancellation: %v", ctx.Err())
	}
	var statusErr cliproxyexecutor.StatusError
	if result != nil || !errors.As(err, &statusErr) || statusErr.StatusCode() != http.StatusServiceUnavailable || statusErr.Error() != overload.Error() {
		t.Fatalf("ExecuteStream = (%v, %v), want no stream and the upstream 503 overload", result, err)
	}

	mu.Lock()
	defer mu.Unlock()
	distinct := make(map[string]struct{}, len(sends))
	for _, id := range sends {
		distinct[id] = struct{}{}
	}
	if len(sends) != 4 || len(distinct) != 4 {
		t.Fatalf("stream sends = %d (%d distinct credentials), want 4 distinct sends; IDs: %v", len(sends), len(distinct), sends)
	}
}
