package auth

import (
	"context"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/internalstream"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	"slices"
	"testing"
	"time"
)

type compatibilityExecutor struct {
	providerRetryScriptExecutor
	path         []string
	cancel       context.CancelFunc
	failFallback bool
}

func (e *compatibilityExecutor) Execute(ctx context.Context, a *Auth, req executor.Request, opts executor.Options) (executor.Response, error) {
	d := internalstream.Decide(ctx, internalstream.Route{Provider: e.provider, Identity: a.ID, Model: req.Model, Endpoint: "local", Protocol: "chat-completions", Compatible: true})
	if err := executor.MarkBusinessUpstreamAttempt(ctx); err != nil {
		return executor.Response{}, err
	}
	e.path = append(e.path, d.Reason)
	if d.Aggregate {
		d.Reject(400, []byte(`{"error":{"code":"unsupported_parameter","param":"stream"}}`))
		if e.cancel != nil {
			e.cancel()
		}
		return executor.Response{}, &Error{HTTPStatus: 400, Message: "unsupported parameter"}
	}
	if e.failFallback {
		return executor.Response{}, &Error{HTTPStatus: 503, Message: "overloaded"}
	}
	return executor.Response{Payload: []byte("ok")}, nil
}
func TestInternalStreamingBudget(t *testing.T) {
	pinQuotaCoolingEnabled(t)
	setTransientCooldownSeconds(t, 0)
	for _, mode := range []string{"off", "enforce"} {
		for _, scenario := range []string{"success", "cancel", "unsafe", "exhausted", "secondFailure"} {
			t.Run(mode+"/"+scenario, func(t *testing.T) {
				provider := "internalstream-" + mode + "-" + scenario
				n := 1
				if scenario == "exhausted" {
					n = 0
				}
				m := newProviderRetryManager(n, 0, 0, time.Hour)
				cfg := &config.Config{AuthDir: t.TempDir(), ProviderTransientRetries: n}
				cfg.Routing.ProviderScheduling.Mode = mode
				m.SetConfig(cfg)

				a := &Auth{ID: provider + "-a", Provider: provider, Status: StatusActive}
				registerProviderRetryAuth(t, m, a, provider)
				e := &compatibilityExecutor{providerRetryScriptExecutor: providerRetryScriptExecutor{provider: provider}, failFallback: scenario == "secondFailure"}
				m.RegisterExecutor(e)
				ctx, cancel := context.WithCancel(WithRequestBudget(t.Context()))
				defer cancel()
				if scenario == "cancel" {
					e.cancel = cancel
				}
				payload := []byte("{}")
				if scenario == "unsafe" {
					payload = []byte(`{"tools":[{"type":"web_search"}]}`)
				}
				call := func(ctx context.Context) error {
					_, err := m.Execute(ctx, []string{provider}, executor.Request{Model: provider, Payload: payload}, executor.Options{SourceFormat: translator.FormatOpenAI})
					return err
				}
				err := call(ctx)
				s, _ := RequestBudgetSnapshotFromContext(ctx)
				want := []string{"aggregate"}
				if scenario == "success" || scenario == "secondFailure" {
					want = append(want, "fallback")
				}
				t.Logf("paths=%v send_count=%d wait=%v", e.path, s.Attempts, s.SameCredentialWait)
				if !slices.Equal(e.path, want) || s.Attempts != len(want) || (err == nil) != (scenario == "success") {
					t.Fatalf("err=%v expected=%v", err, want)
				}
				if entries, _, _ := internalstream.Snapshot(cfg.AuthDir); (len(entries) > 0) != (len(want) == 2) {
					t.Fatal("incorrect learning", entries)
				}
				if scenario == "success" {
					e.path = nil
					if err := call(WithRequestBudget(t.Context())); err != nil || !slices.Equal(e.path, []string{"cached"}) {
						t.Fatal(err, e.path)
					}
				}
			})
		}
	}
}
