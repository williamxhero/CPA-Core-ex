package auth

import (
	"context"
	"net/http"
	"slices"
	"testing"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executionregistry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

type codexRepairInvalid struct{}

func (codexRepairInvalid) Error() string                        { return "invalid_request_error: thinking_signature_invalid" }
func (codexRepairInvalid) StatusCode() int                      { return http.StatusBadRequest }
func (codexRepairInvalid) PilotCodexFailure() PilotCodexFailure { return PilotCodexInvalid }

type codexRepairFake struct {
	schedulerTestExecutor
	rejects             int
	count               int
	bootstrap, ordinary bool
	calls               []string
	active              []bool
}

func (f *codexRepairFake) send(ctx context.Context, a *Auth) error {
	executor.MarkUpstreamAttempt(ctx)
	if err := executor.MarkBusinessUpstreamAttempt(ctx); err != nil {
		return err
	}
	f.calls = append(f.calls, a.ID)
	clean := executor.CodexRepairActive(ctx)
	f.active = append(f.active, clean)
	if len(f.calls) > f.rejects {
		return nil
	}
	if f.ordinary {
		return codexRepairInvalid{}
	}
	count := f.count
	if clean {
		count = 0
	}
	return executor.NewCodexRepairRejection(codexRepairInvalid{}, count)
}

func (f *codexRepairFake) Execute(ctx context.Context, a *Auth, _ executor.Request, _ executor.Options) (executor.Response, error) {
	return executor.Response{}, f.send(ctx, a)
}

func (f *codexRepairFake) ExecuteStream(ctx context.Context, a *Auth, _ executor.Request, _ executor.Options) (*executor.StreamResult, error) {
	if err := f.send(ctx, a); err != nil {
		if !f.bootstrap {
			return nil, err
		}
		chunks := make(chan executor.StreamChunk, 1)
		chunks <- executor.StreamChunk{Err: err}
		close(chunks)
		return &executor.StreamResult{Chunks: chunks}, nil
	}
	return providerRetryCompletedStream(a.ID), nil
}

func TestCodexRepairScheduling(t *testing.T) {
	for _, tc := range []struct {
		name                                                              string
		stream, pilot, bootstrap, ws, compact, tools, forbidden, ordinary bool
		rejects, count, sends                                             int
		fail                                                              bool
	}{
		{name: "http", rejects: 1, count: 9, sends: 2},
		{name: "http_rotates", rejects: 2, count: 9, sends: 3},
		{name: "compact_rotates", compact: true, rejects: 2, count: 9, sends: 3},
		{name: "stream_rotates", stream: true, rejects: 2, count: 9, sends: 3},
		{name: "ws_bootstrap", stream: true, ws: true, bootstrap: true, rejects: 2, count: 9, sends: 3},
		{name: "pilot_bootstrap", stream: true, pilot: true, bootstrap: true, rejects: 2, count: 9, sends: 3},
		{name: "pilot_hosted_tools", stream: true, pilot: true, tools: true, rejects: 2, count: 9, sends: 3},
		{name: "empty_repair", stream: true, pilot: true, rejects: 1, sends: 2},
		{name: "all_rejected", stream: true, pilot: true, rejects: 10, count: 9, sends: 3, fail: true},
		{name: "replay_forbidden", stream: true, pilot: true, forbidden: true, rejects: 1, count: 9, sends: 1, fail: true},
		{name: "unmarked_invalid", stream: true, pilot: true, ordinary: true, rejects: 1, count: 9, sends: 1, fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			cfg := &internalconfig.Config{}
			if tc.pilot {
				cfg.Routing.ProviderScheduling = internalconfig.ProviderSchedulingConfig{Mode: "enforce", PersistentRetryModels: []string{persistentRetryPilotModel}}
			}
			m.SetConfig(cfg)
			m.SetRetryConfig(0, 0, 0)
			f := &codexRepairFake{schedulerTestExecutor: schedulerTestExecutor{provider: "codex"}, rejects: tc.rejects, count: tc.count, bootstrap: tc.bootstrap, ordinary: tc.ordinary}
			m.RegisterExecutor(f)
			for _, suffix := range []string{"-one", "-two"} {
				registerProviderRetryAuth(t, m, &Auth{ID: t.Name() + suffix, Provider: "codex", Status: StatusActive}, persistentRetryPilotModel)
			}
			ctx := WithFreshRequestBudget(t.Context())
			if tc.ws {
				ctx = executor.WithDownstreamWebsocket(ctx)
			}
			traceID := m.StartStreamRoutingTrace(ctx, persistentRetryPilotModel, persistentRetryPilotModel)
			req := executor.Request{Model: persistentRetryPilotModel, Payload: []byte(`{"input":[]}`)}
			if tc.tools {
				req.Payload = []byte(`{"input":[],"tools":[{"type":"web_search"}]}`)
			}
			opts := executor.Options{Stream: tc.stream, SourceFormat: sdktranslator.FormatOpenAIResponse, OriginalRequest: req.Payload, Metadata: map[string]any{executor.RequestPathMetadataKey: "/v1/responses"}}
			if tc.compact {
				opts.Alt = "responses/compact"
				opts.Metadata[executor.RequestPathMetadataKey] = "/v1/responses/compact"
			}
			if tc.forbidden {
				opts.Metadata["stream_replay_side_effects_committed"] = true
			}
			var err error
			if tc.stream {
				var stream *executor.StreamResult
				stream, err = m.ExecuteStream(ctx, []string{"codex"}, req, opts)
				if err == nil {
					_, err = drainProviderRetryStream(t, stream)
				}
			} else {
				_, err = m.Execute(ctx, []string{"codex"}, req, opts)
			}
			trace, _ := m.RoutingTrace(traceID)
			if (err != nil) != tc.fail || len(f.calls) != tc.sends || trace.SendCount != tc.sends {
				t.Fatalf("err=%v calls=%v active=%v sends=%d reason=%s", err, f.calls, f.active, trace.SendCount, trace.RetryStopReason)
			}
			for i, clean := range f.active {
				if clean != (i > 0) {
					t.Fatalf("active=%v", f.active)
				}
			}
			if tc.sends == 1 {
				if executor.CodexRepairActive(ctx) || trace.RepairReason != "" {
					t.Fatal("unexpected repair")
				}
				return
			}
			if (f.calls[0] == f.calls[1]) != (tc.count > 0) || tc.sends == 3 && f.calls[1] == f.calls[2] {
				t.Fatalf("wrong route sequence %v", f.calls)
			}
			if trace.RepairReason != "thinking_signature_invalid" || trace.RepairRemoved != tc.count || executor.CodexRepairActive(WithFreshRequestBudget(ctx)) {
				t.Fatalf("repair reason=%q count=%d", trace.RepairReason, trace.RepairRemoved)
			}
			rejectedRoutes := min(tc.rejects, tc.sends)
			if tc.count > 0 {
				rejectedRoutes--
			}
			if trace.RepairRejectedRoutes != rejectedRoutes {
				t.Fatalf("rejected routes=%d, want %d", trace.RepairRejectedRoutes, rejectedRoutes)
			}
			if tc.fail && trace.RetryStopReason != string(retryStopNoRecoveryRoute) {
				t.Fatalf("exhausted clean routes stopped as %q", trace.RetryStopReason)
			}
			for _, id := range f.calls {
				a, _ := m.GetByID(id)
				if a.Unavailable || a.LastError != nil || a.Status != StatusActive {
					t.Fatalf("rejection penalized %s", id)
				}
			}
		})
	}
}

func TestCodexRepairHome(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(map[bool]string{false: "http", true: "stream"}[stream], func(t *testing.T) {
			dispatcher := &retryContractHomeDispatcher{authIDs: []string{"home-retry-a", "home-retry-b"}}
			m := NewManager(nil, nil, nil)
			m.SetConfig(&internalconfig.Config{Home: internalconfig.HomeConfig{Enabled: true}})
			m.SetRetryConfig(0, 0, 2)
			m.PublishHomeDispatch(dispatcher, executionregistry.New(), 1)
			f := &codexRepairFake{schedulerTestExecutor: schedulerTestExecutor{provider: "home-retry-contract"}, rejects: 2, count: 1}
			m.RegisterExecutor(f)
			req := executor.Request{Model: "gpt"}
			opts := executor.Options{Stream: stream, SourceFormat: sdktranslator.FormatOpenAIResponse}
			providers := []string{f.Identifier()}
			if stream {
				result, err := m.ExecuteStream(t.Context(), providers, req, opts)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = drainProviderRetryStream(t, result); err != nil {
					t.Fatal(err)
				}
			} else if _, err := m.Execute(t.Context(), providers, req, opts); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(f.calls, []string{"home-retry-a", "home-retry-a", "home-retry-b"}) || !slices.Equal(f.active, []bool{false, true, true}) {
				t.Fatalf("calls=%v active=%v", f.calls, f.active)
			}
		})
	}
}

func TestCodexRepairRequiresReplaySafety(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetConfig(&internalconfig.Config{})
	a := &Auth{ID: "codex-repair", Provider: "codex"}
	for _, guard := range []string{"committed", "tool_started", "canceled"} {
		t.Run(guard, func(t *testing.T) {
			ctx, cancel := context.WithCancel(WithFreshRequestBudget(t.Context()))
			defer cancel()
			ctx = bindBusinessInferenceBudget(ctx, a, "codex-repair", executor.Request{Payload: []byte(`{"tools":[{"type":"web_search"}]}`)}, executor.Options{})
			if err := executor.MarkBusinessUpstreamAttempt(ctx); err != nil {
				t.Fatal(err)
			}
			switch guard {
			case "committed":
				requestBudgetFromContext(ctx).OutputCommitted = true
			case "tool_started":
				ObservePilotCodexOutput(ctx, "response.web_search_call.in_progress", nil)
			case "canceled":
				cancel()
			}
			rejection := executor.NewCodexRepairRejection(codexRepairInvalid{}, 9)
			retry, err := m.resolveCodexRepair(ctx, nil, a, executor.Options{}, rejection)
			if retry || err != rejection || executor.CodexRepairActive(ctx) {
				t.Fatalf("unexpected retry=%v err=%v", retry, err)
			}
		})
	}
}
