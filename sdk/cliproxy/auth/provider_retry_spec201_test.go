package auth

import (
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func TestProviderRetryIgnoresCredentialEnabledDuringRequest(t *testing.T) {
	const model, provider = "retry-live-enable-model", "retry-live-enable-provider"
	manager := newProviderRetryManager(0, 0, 0, 0)
	first := &Auth{ID: "retry-live-enable-first", Provider: provider, Status: StatusActive}
	second := &Auth{ID: "retry-live-enable-second", Provider: provider, Status: StatusDisabled, Disabled: true}
	registerProviderRetryAuth(t, manager, first, model)
	registerProviderRetryAuth(t, manager, second, model)
	log := &providerRetryLog{}
	ctx := t.Context()
	manager.RegisterExecutor(&providerRetryScriptExecutor{
		provider: provider,
		log:      log,
		onCall: func(id string, _ int) error {
			if id != first.ID {
				return nil
			}
			enabled := second.Clone()
			enabled.Status, enabled.Disabled = StatusActive, false
			if _, err := manager.Update(ctx, enabled); err != nil {
				t.Fatalf("enable second credential: %v", err)
			}
			return &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
		},
	})
	if _, err := manager.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); err == nil {
		t.Fatal("existing request succeeded using a credential enabled after it started")
	}
	requireCallOrder(t, log.snapshot(), []string{first.ID})

	if _, err := manager.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); err != nil {
		t.Fatalf("new request could not use the enabled credential: %v", err)
	}
	if got := log.snapshot(); !slices.Contains(got, second.ID) {
		t.Fatalf("calls = %v, want the enabled credential on the new request", got)
	}
}

func TestProviderRetryAliasFallbackWaitsForRetryAfter(t *testing.T) {
	const model = "retry-alias-wait-model"
	const first, second = "retry-alias-first", "retry-alias-second"
	hint := &retryAfterStatusError{status: http.StatusServiceUnavailable, message: "unavailable", retryAfter: 2 * time.Second}
	operations := []struct {
		name string
		run  func(*testing.T, *Manager, []string, cliproxyexecutor.Request, *openAICompatPoolExecutor) []string
	}{
		{
			name: "execute",
			run: func(t *testing.T, manager *Manager, providers []string, req cliproxyexecutor.Request, exec *openAICompatPoolExecutor) []string {
				t.Helper()
				if _, err := manager.Execute(t.Context(), providers, req, cliproxyexecutor.Options{}); err != nil {
					t.Fatal(err)
				}
				return exec.ExecuteModels()
			},
		},
		{
			name: "count",
			run: func(t *testing.T, manager *Manager, providers []string, req cliproxyexecutor.Request, exec *openAICompatPoolExecutor) []string {
				t.Helper()
				if _, err := manager.ExecuteCount(t.Context(), providers, req, cliproxyexecutor.Options{}); err != nil {
					t.Fatal(err)
				}
				return exec.CountModels()
			},
		},
		{
			name: "stream",
			run: func(t *testing.T, manager *Manager, providers []string, req cliproxyexecutor.Request, exec *openAICompatPoolExecutor) []string {
				t.Helper()
				stream, err := manager.ExecuteStream(t.Context(), providers, req, cliproxyexecutor.Options{Stream: true})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := drainProviderRetryStream(t, stream); err != nil {
					t.Fatal(err)
				}
				return exec.StreamModels()
			},
		},
	}
	for _, retries := range []int{0, 2} {
		t.Run(strconv.Itoa(retries), func(t *testing.T) {
			for _, operation := range operations {
				t.Run(operation.name, func(t *testing.T) {
					exec := &openAICompatPoolExecutor{
						id:                openAICompatPoolProviderKey,
						executeErrors:     map[string]error{first: hint},
						countErrors:       map[string]error{first: hint},
						streamFirstErrors: map[string]error{first: hint},
					}
					manager := newOpenAICompatPoolTestManager(t, model, []internalconfig.OpenAICompatibilityModel{
						{Name: first, Alias: model},
						{Name: second, Alias: model},
					}, exec)
					cfg := *manager.runtimeConfigSnapshot()
					cfg.ProviderTransientRetries = retries
					manager.SetConfig(&cfg)
					manager.SetMinRetryInterval(10 * time.Second)
					clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Now())}
					manager.SetContinuityClockForTest(clock)
					providers := []string{openAICompatPoolProviderKey}
					req := cliproxyexecutor.Request{Model: model}
					calls := operation.run(t, manager, providers, req, exec)
					requireCallOrder(t, calls, []string{first, second})
					if retries > 0 {
						requireNearWaits(t, clock.waits(), 2*time.Second)
					} else {
						requireNearWaits(t, clock.waits())
					}
				})
			}
		})
	}
}
