package auth

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestChatAttemptDeadlineAndReplay(t *testing.T) {
	pinQuotaCoolingEnabled(t)
	setTransientCooldownSeconds(t, 0)
	for _, mode := range []string{"off", "enforce"} {
		for _, tc := range []struct {
			name, payload string
			unsafe        bool
		}{
			{"safe", `{"tools":[{"type":"function"}]}`, false},
			{"image_generation", `{"tools":[{"type":"image_generation"}]}`, false},
			{"image_generation_with_hosted_tool", `{"tools":[{"type":"image_generation"},{"type":"web_search"}]}`, true},
			{"hosted", `{"tools":[{"type":"web_search"}]}`, true},
			{"search", `{"web_search_options":{}}`, true},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				model := "chat-attempt-" + mode + "-" + tc.name
				manager := newProviderRetryManager(1, 1, 0, time.Hour)
				cfg := &internalconfig.Config{ProviderTransientRetries: 1}
				cfg.Routing.ProviderScheduling.Mode = mode
				manager.SetConfig(cfg)
				manager.SetMinRetryInterval(3 * time.Second)
				clock := newFakeContinuityClock(time.Now())
				manager.SetContinuityClockForTest(clock)
				auth := &Auth{ID: model + "-a", Provider: model, Status: StatusActive}
				registerProviderRetryAuth(t, manager, auth, model)
				calls := &providerRetryLog{}
				e := &providerRetryBusinessExecutor{providerRetryScriptExecutor{provider: model, log: calls, onCall: func(_ string, n int) error {
					if n == 1 {
						return &url.Error{Op: "Post", URL: "http://example.invalid", Err: context.DeadlineExceeded}
					}
					return nil
				}}}
				manager.RegisterExecutor(e)
				id, _ := logging.GenerateRequestID()
				ctx := WithChatRoutingID(logging.WithRequestID(WithRequestBudget(t.Context()), id))
				if got := manager.StartRoutingTrace(ctx, model, model); mode == "enforce" && got != id {
					t.Fatalf("trace ID %q, want %q", got, id)
				}
				_, err := manager.Execute(ctx, []string{model}, executor.Request{Model: model, Payload: []byte(tc.payload)}, executor.Options{SourceFormat: translator.FormatOpenAI})
				s, _ := RequestBudgetSnapshotFromContext(ctx)
				if s.ReplayUnsafe != tc.unsafe || s.ActiveWait != 0 {
					t.Fatalf("ledger %+v", s)
				}
				if tc.unsafe {
					requireCallOrder(t, calls.snapshot(), []string{auth.ID})
					if err == nil || s.Attempts != 1 || s.SameCredentialWait != 0 {
						t.Fatalf("unsafe: %v, %+v", err, s)
					}
					FinishRoutingTrace(ctx, http.StatusGatewayTimeout, err)
					if end, _ := RequestBudgetSnapshotFromContext(ctx); end.RetryStopReason != "replay_unsafe" {
						t.Fatal(end)
					}
				} else {
					requireCallOrder(t, calls.snapshot(), []string{auth.ID, auth.ID})
					if err != nil || s.Attempts != 2 || s.SameCredentialWait != 3*time.Second {
						t.Fatalf("safe: %v, %+v", err, s)
					}
				}
			})
		}
	}
}

func TestChatAttemptDoesNotNormalizeCallerDeadlineOrAdmission(t *testing.T) {
	ctx, cancel := context.WithCancelCause(executor.WithUpstreamAttemptTracker(t.Context()))
	ctx = executor.WithBusinessAttemptRecorder(ctx, func(context.Context) error { return nil })
	executor.MarkUpstreamAttempt(ctx)
	if err := markUpstreamExecutionAttemptFromContext(ctx, context.DeadlineExceeded); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err := executor.MarkBusinessUpstreamAttempt(ctx); err != nil {
		t.Fatal(err)
	}
	cancel(context.DeadlineExceeded)
	if err := markUpstreamExecutionAttemptFromContext(ctx, context.DeadlineExceeded); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
