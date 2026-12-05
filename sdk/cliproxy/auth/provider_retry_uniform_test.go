package auth

import (
	"context"
	"strings"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// The unified rule, independent of which model or provider is named:
// n=2 and upstream-error-retry-limit=0 is one sweep, the higher-priority
// provider is called 1+n times, then the next provider is called once.
// Same-credential retries wait the configured 1s cooldown. A different
// provider does not add a wait. Plugin-wrapped EOF is the same kind of
// transient failure as HTTP 502.
func TestTransientRetrySequenceAndWaitsMatchAcrossModelProviderAndAccess(t *testing.T) {
	wantCalls := []string{"primary", "primary", "primary", "secondary"}
	wantWaits := []time.Duration{time.Second, time.Second}
	pluginEOF := pluginHostTransportError{
		message: `host http do_stream failed: execute host http request: Post "https://opencode.ai/zen/go/v1/chat/completions": EOF`,
	}
	status502 := &Error{HTTPStatus: httpStatusBadGateway, Message: "bad gateway"}
	cases := []struct {
		name      string
		model     string
		primary   string
		secondary string
		stream    bool
		fault     error
	}{
		{name: "stream/gpt-6.2-sol/codex", model: persistentRetryPilotModel, primary: "codex", secondary: "paid-gateway", stream: true, fault: status502},
		{name: "stream/other-model/codex", model: "other-transient-model", primary: "codex", secondary: "paid-gateway", stream: true, fault: status502},
		{name: "stream/gpt-6.2-sol/paid", model: persistentRetryPilotModel, primary: "paid-gateway", secondary: "backup-gateway", stream: true, fault: status502},
		{name: "stream/gpt-6.2-sol/opencode-go", model: persistentRetryPilotModel, primary: "opencode-go", secondary: "qwen", stream: true, fault: status502},
		{name: "stream/other-model/qwen", model: "other-transient-model", primary: "qwen", secondary: "opencode-go", stream: true, fault: status502},
		{name: "stream/gpt-6.2-sol/opencode-go/plugin-eof", model: persistentRetryPilotModel, primary: "opencode-go", secondary: "qwen", stream: true, fault: pluginEOF},
		{name: "stream/gpt-6.2-sol/paid/plugin-eof", model: persistentRetryPilotModel, primary: "paid-gateway", secondary: "backup-gateway", stream: true, fault: pluginEOF},
		{name: "execute/gpt-6.2-sol/codex", model: persistentRetryPilotModel, primary: "codex", secondary: "paid-gateway", stream: false, fault: status502},
		{name: "execute/other-model/opencode-go", model: "other-transient-model", primary: "opencode-go", secondary: "qwen", stream: false, fault: status502},
		{name: "execute/gpt-6.2-sol/qwen/plugin-eof", model: persistentRetryPilotModel, primary: "qwen", secondary: "opencode-go", stream: false, fault: pluginEOF},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls, waits, err := runUniformTransientRetry(t, uniformRetrySpec{
				model: tc.model, primary: tc.primary, secondary: tc.secondary, stream: tc.stream, fault: tc.fault, n: 2,
			})
			if err != nil {
				t.Fatalf("execution error = %v calls=%v waits=%v", err, calls, waits)
			}
			requireCallOrder(t, calls, wantCalls)
			requireWaits(t, waits, wantWaits)
		})
	}
}

// n=0 and upstream-error-retry-limit=0 is one call on the only provider, then
// the existing terminal error. A model or provider name must not open another
// sweep or insert a pilot wait.
func TestTransientRetryDoesNotEscapeSweepLimitForAnyModelOrProvider(t *testing.T) {
	fault := &Error{HTTPStatus: httpStatusBadGateway, Message: "bad gateway"}
	cases := []struct {
		name    string
		model   string
		primary string
	}{
		{name: "stream/gpt-6.2-sol/codex", model: persistentRetryPilotModel, primary: "codex"},
		{name: "stream/other-model/codex", model: "other-transient-model", primary: "codex"},
		{name: "stream/gpt-6.2-sol/paid", model: persistentRetryPilotModel, primary: "paid-gateway"},
		{name: "stream/gpt-6.2-sol/opencode-go", model: persistentRetryPilotModel, primary: "opencode-go"},
		{name: "stream/other-model/qwen", model: "other-transient-model", primary: "qwen"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls, waits, err := runUniformTransientRetry(t, uniformRetrySpec{
				model: tc.model, primary: tc.primary, stream: true, fault: fault, n: 0,
			})
			if err == nil {
				t.Fatalf("expected terminal error, calls=%v waits=%v", calls, waits)
			}
			requireCallOrder(t, calls, []string{"primary"})
			requireWaits(t, waits, nil)
		})
	}
}

const httpStatusBadGateway = 502

type uniformRetrySpec struct {
	model     string
	primary   string
	secondary string
	stream    bool
	fault     error
	n         int
}

func runUniformTransientRetry(t *testing.T, spec uniformRetrySpec) ([]string, []time.Duration, error) {
	t.Helper()
	setTransientCooldownSeconds(t, 1)
	clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))}
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: spec.n}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	cfg.Routing.ProviderScheduling.PersistentRetryModels = []string{persistentRetryPilotModel}
	manager.SetConfig(cfg)
	manager.SetUpstreamErrorRetryLimit(0)
	manager.SetRetryConfig(0, time.Hour, 0)
	manager.SetMinRetryInterval(time.Second)
	manager.SetContinuityClockForTest(clock)

	suffix := strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
	authPrimary := &Auth{ID: suffix + "-primary", Provider: spec.primary, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	registerProviderRetryAuth(t, manager, authPrimary, spec.model)
	log := &providerRetryLog{}
	script := func(provider string, fail bool) *providerRetryStreamExecutor {
		exec := &providerRetryStreamExecutor{providerRetryScriptExecutor: providerRetryScriptExecutor{provider: provider, log: log}}
		if fail {
			exec.onCall = func(string, int) error { return spec.fault }
			exec.stream = func(string, int) (*cliproxyexecutor.StreamResult, error) {
				return nil, spec.fault
			}
		}
		return exec
	}
	manager.RegisterExecutor(script(spec.primary, true))
	providers := []string{spec.primary}
	secondaryID := ""
	if spec.secondary != "" {
		secondaryID = suffix + "-secondary"
		authSecondary := &Auth{ID: secondaryID, Provider: spec.secondary, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
		registerProviderRetryAuth(t, manager, authSecondary, spec.model)
		manager.RegisterExecutor(script(spec.secondary, false))
		providers = append(providers, spec.secondary)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	opts := cliproxyexecutor.Options{
		Stream:       spec.stream,
		SourceFormat: sdktranslator.FormatOpenAIResponse,
		Metadata:     map[string]any{cliproxyexecutor.RequestPathMetadataKey: "/v1/responses"},
	}
	req := cliproxyexecutor.Request{Model: spec.model}
	var err error
	if spec.stream {
		var streamResult *cliproxyexecutor.StreamResult
		streamResult, err = manager.ExecuteStream(ctx, providers, req, opts)
		if err == nil {
			_, err = drainProviderRetryStream(t, streamResult)
		}
	} else {
		_, err = manager.Execute(ctx, providers, req, opts)
	}
	raw := log.snapshot()
	calls := make([]string, len(raw))
	for i, id := range raw {
		switch id {
		case authPrimary.ID:
			calls[i] = "primary"
		case secondaryID:
			calls[i] = "secondary"
		default:
			calls[i] = id
		}
	}
	if len(calls) > 12 {
		calls = append(calls[:12], "...")
	}
	return calls, clock.waits(), err
}

func requireWaits(t *testing.T, got, want []time.Duration) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("waits = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("waits = %v, want %v", got, want)
		}
	}
}
