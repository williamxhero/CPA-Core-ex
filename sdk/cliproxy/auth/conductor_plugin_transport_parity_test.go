package auth

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// pluginHostTransportError is the shape Core receives from a plugin executor:
// text only, HTTP status 0, and no Unwrap back to a typed transport error.
type pluginHostTransportError struct {
	message string
}

func (e pluginHostTransportError) Error() string { return e.message }

func (e pluginHostTransportError) StatusCode() int { return 0 }

func TestExecute_PluginEOFMatchesNativeEOF(t *testing.T) {
	pluginErr := pluginHostTransportError{
		message: `host http do_stream failed: execute host http request: Post "https://opencode.ai/zen/go/v1/chat/completions": EOF`,
	}
	if pluginErr.StatusCode() != 0 {
		t.Fatalf("plugin status = %d, want 0", pluginErr.StatusCode())
	}
	if errors.Unwrap(pluginErr) != nil {
		t.Fatal("plugin transport error must not unwrap")
	}

	for _, provider := range []string{"opencode-go", "qwen"} {
		t.Run(provider, func(t *testing.T) {
			native := runExecuteTransportParity(t, provider, "native-eof", io.EOF)
			plugin := runExecuteTransportParity(t, provider, "plugin-eof", pluginErr)
			if native != plugin {
				t.Fatalf("plugin EOF diverged from native io.EOF: native=%+v plugin=%+v", native, plugin)
			}
		})
	}
}

func TestExecute_PluginTransportTextMatchesNative(t *testing.T) {
	const endpoint = "https://opencode.ai/zen/go/v1/chat/completions"
	post := func(err error) error {
		return &url.Error{Op: "Post", URL: endpoint, Err: err}
	}
	cases := []struct {
		name   string
		native error
	}{
		{name: "connection reset", native: post(syscall.ECONNRESET)},
		{name: "connection refused", native: post(syscall.ECONNREFUSED)},
		{name: "broken pipe", native: post(syscall.EPIPE)},
		{name: "i/o timeout", native: post(errors.New("read tcp 127.0.0.1:1->127.0.0.1:2: i/o timeout"))},
		{name: "unexpected eof", native: post(io.ErrUnexpectedEOF)},
		{name: "http2 conn closed", native: post(errors.New("http2: client conn is closed"))},
		{name: "windows handshake", native: windowsCodexTLSHandshakeError()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pluginErr := pluginHostTransportError{
				message: "host http do_stream failed: execute host http request: " + tc.native.Error(),
			}
			if pluginErr.StatusCode() != 0 || errors.Unwrap(pluginErr) != nil {
				t.Fatalf("plugin error = status %d unwrap %v, want status 0 and no unwrap", pluginErr.StatusCode(), errors.Unwrap(pluginErr))
			}
			native := runExecuteTransportParity(t, "opencode-go", "native-"+tc.name, tc.native)
			plugin := runExecuteTransportParity(t, "opencode-go", "plugin-"+tc.name, pluginErr)
			if native != plugin {
				t.Fatalf("plugin %s diverged from native: native=%+v plugin=%+v", tc.name, native, plugin)
			}
		})
	}
}

func TestExecute_UnrelatedEOFTextStillCools(t *testing.T) {
	outcome := runExecuteTransportParity(t, "opencode-go", "unrelated-eof", pluginHostTransportError{
		message: "upstream rejected the document because it contained an EOF token",
	})
	native := runExecuteTransportParity(t, "opencode-go", "native-eof-control", io.EOF)
	if outcome == native {
		t.Fatalf("unrelated EOF wording matched native io.EOF: %+v", outcome)
	}
	if outcome.success || outcome.calls != 1 || !outcome.cooled {
		t.Fatalf("unrelated EOF = %+v, want one cooled failure", outcome)
	}
}

type statusBearingTextError struct {
	message string
	status  int
}

func (e statusBearingTextError) Error() string { return e.message }

func (e statusBearingTextError) StatusCode() int { return e.status }

func TestExecute_StatusBearingEOFTextStillCools(t *testing.T) {
	// A 500 still cools even when its body ends in ": EOF". The hidden-retry
	// path would otherwise wait out that cooldown, so the request deadline
	// stops the wait without changing the recorded result.
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	outcome := runExecuteTransportParityRetry(t, ctx, "opencode-go", "status-eof", statusBearingTextError{
		status:  http.StatusInternalServerError,
		message: `execute host http request: Post "https://opencode.ai/zen/go/v1/chat/completions": EOF`,
	}, 0)
	if outcome.success || outcome.calls != 1 || !outcome.cooled {
		t.Fatalf("status-bearing EOF = %+v, want one cooled failure", outcome)
	}
}

type executeTransportParity struct {
	calls   int
	success bool
	cooled  bool
}

func runExecuteTransportParity(t *testing.T, provider, name string, fail error) executeTransportParity {
	t.Helper()
	return runExecuteTransportParityRetry(t, context.Background(), provider, name, fail, 1)
}

func runExecuteTransportParityRetry(t *testing.T, ctx context.Context, provider, name string, fail error, retry int) executeTransportParity {
	t.Helper()

	previous := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(previous) })

	prevTransient := transientErrorCooldownSeconds.Load()
	SetTransientErrorCooldownSeconds(60)
	t.Cleanup(func() { transientErrorCooldownSeconds.Store(prevTransient) })

	manager := NewManager(nil, nil, nil)
	manager.SetRetryConfig(retry, 0, 0)
	executor := &alwaysFailExecutor{identifier: provider, fail: fail}
	manager.RegisterExecutor(executor)

	model := "plugin-transport-" + name + "-" + uuid.NewString()
	authID := "plugin-transport-auth-" + name + "-" + uuid.NewString()
	registry.GetGlobalRegistry().RegisterClient(authID, provider, []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })
	if _, errRegister := manager.Register(context.Background(), &Auth{ID: authID, Provider: provider}); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	_, errExecute := manager.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	updated, ok := manager.GetByID(authID)
	if !ok || updated == nil {
		t.Fatal("expected auth to remain registered")
	}
	cooled := updated.Unavailable || !updated.NextRetryAfter.IsZero()
	if state := updated.ModelStates[model]; state != nil && (state.Unavailable || !state.NextRetryAfter.IsZero()) {
		cooled = true
	}
	return executeTransportParity{
		calls:   executor.callCount(),
		success: errExecute == nil,
		cooled:  cooled,
	}
}
