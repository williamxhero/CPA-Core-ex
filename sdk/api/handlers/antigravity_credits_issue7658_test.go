package handlers

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

type issue7658BootstrapTOSExecutor struct {
	mu           sync.Mutex
	normalCalls  []string
	creditsCalls []string
}

func (e *issue7658BootstrapTOSExecutor) Identifier() string { return "antigravity" }

func (e *issue7658BootstrapTOSExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, &coreauth.Error{Code: "not_implemented", Message: "Execute not implemented"}
}

func (e *issue7658BootstrapTOSExecutor) ExecuteStream(ctx context.Context, auth *coreauth.Auth, _ coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	creditsRequested := coreauth.AntigravityCreditsRequested(ctx)
	e.mu.Lock()
	if creditsRequested {
		e.creditsCalls = append(e.creditsCalls, auth.ID)
	} else {
		e.normalCalls = append(e.normalCalls, auth.ID)
	}
	e.mu.Unlock()

	chunks := make(chan coreexecutor.StreamChunk, 1)
	if !creditsRequested {
		chunks <- coreexecutor.StreamChunk{Err: &coreauth.Error{HTTPStatus: http.StatusTooManyRequests, Message: "quota exhausted"}}
		close(chunks)
		return &coreexecutor.StreamResult{
			Headers: http.Header{"Content-Type": {"text/event-stream"}},
			Chunks:  chunks,
		}, nil
	}
	chunks <- coreexecutor.StreamChunk{Err: &coreauth.Error{
		HTTPStatus: http.StatusForbidden,
		Code:       "tos_violation",
		Message:    "TOS_VIOLATION",
	}}
	close(chunks)
	return &coreexecutor.StreamResult{
		Headers: http.Header{"Content-Type": {"text/event-stream"}},
		Chunks:  chunks,
	}, nil
}

func (e *issue7658BootstrapTOSExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (e *issue7658BootstrapTOSExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, &coreauth.Error{Code: "not_implemented", Message: "CountTokens not implemented"}
}

func (e *issue7658BootstrapTOSExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, &coreauth.Error{Code: "not_implemented", Message: "HttpRequest not implemented"}
}

func (e *issue7658BootstrapTOSExecutor) snapshot() ([]string, []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	normal := append([]string(nil), e.normalCalls...)
	credits := append([]string(nil), e.creditsCalls...)
	return normal, credits
}

func TestExecuteStreamWithAuthManager_FirstChunkTOSInCreditsDoesNotReplaySecondAuth(t *testing.T) {
	const model = "claude-sonnet-4-6-issue7658-handler-tos"
	executor := &issue7658BootstrapTOSExecutor{}
	manager := coreauth.NewManager(nil, &coreauth.FillFirstSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{
		QuotaExceeded: internalconfig.QuotaExceeded{AntigravityCredits: true},
	})
	manager.SetRetryConfig(0, 0, 1)
	manager.RegisterExecutor(executor)

	for _, id := range []string{"ag-7658-bs-1", "ag-7658-bs-2"} {
		if _, errReg := manager.Register(context.Background(), &coreauth.Auth{
			ID:         id,
			Provider:   "antigravity",
			Status:     coreauth.StatusActive,
			Attributes: map[string]string{coreauth.AttributeAuthKind: coreauth.AuthKindOAuth},
		}); errReg != nil {
			t.Fatalf("Register(%s): %v", id, errReg)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "antigravity", []*registry.ModelInfo{{ID: model}})
	}
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient("ag-7658-bs-1")
		registry.GetGlobalRegistry().UnregisterClient("ag-7658-bs-2")
	})

	handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{
		Streaming: sdkconfig.StreamingConfig{
			BootstrapRetries: 1,
		},
	}, manager)

	dataChan, _, errChan := handler.ExecuteStreamWithAuthManager(context.Background(), "claude", model, []byte(`{"model":"`+model+`"}`), "")
	if dataChan != nil {
		for range dataChan {
		}
	}
	var gotErr *interfaces.ErrorMessage
	for msg := range errChan {
		if msg != nil {
			gotErr = msg
		}
	}
	if gotErr == nil || gotErr.Error == nil || !strings.Contains(gotErr.Error.Error(), "TOS_VIOLATION") {
		t.Fatalf("err = %+v, want TOS_VIOLATION", gotErr)
	}
	normalCalls, creditsCalls := executor.snapshot()
	if len(normalCalls) != 1 || normalCalls[0] != "ag-7658-bs-1" {
		t.Fatalf("normalCalls = %v, want [ag-7658-bs-1] (bootstrap retry must not replay)", normalCalls)
	}
	if len(creditsCalls) != 1 || creditsCalls[0] != "ag-7658-bs-1" {
		t.Fatalf("creditsCalls = %v, want [ag-7658-bs-1] (second auth must never be called)", creditsCalls)
	}
}

type issue7658IncompleteSSEValidationExecutor struct {
	mu             sync.Mutex
	normalCalls    []string
	creditsCalls   []string
	secondAuthID   string
	secondData     []byte
	secondErr      error
	secondChunkErr error
	secondHeaders  http.Header
	firstData      []byte
	errBody        string
	onCredits      func()
}

func (e *issue7658IncompleteSSEValidationExecutor) Identifier() string { return "antigravity" }

func (e *issue7658IncompleteSSEValidationExecutor) Execute(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, &coreauth.Error{Code: "not_implemented", Message: "Execute not implemented"}
}

func (e *issue7658IncompleteSSEValidationExecutor) ExecuteStream(ctx context.Context, auth *coreauth.Auth, _ coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	if err := coreexecutor.MarkBusinessUpstreamAttempt(ctx); err != nil {
		return nil, err
	}
	creditsRequested := coreauth.AntigravityCreditsRequested(ctx)
	e.mu.Lock()
	if creditsRequested {
		e.creditsCalls = append(e.creditsCalls, auth.ID)
	} else {
		e.normalCalls = append(e.normalCalls, auth.ID)
	}
	e.mu.Unlock()

	if e.secondAuthID != "" && auth.ID == e.secondAuthID {
		if e.secondErr != nil {
			return nil, e.secondErr
		}
		chunks := make(chan coreexecutor.StreamChunk, 1)
		chunks <- coreexecutor.StreamChunk{Payload: e.secondData, Err: e.secondChunkErr}
		close(chunks)
		headers := e.secondHeaders
		if headers == nil {
			headers = http.Header{"Content-Type": {"text/event-stream"}}
		}
		return &coreexecutor.StreamResult{Headers: headers, Chunks: chunks}, nil
	}
	if !creditsRequested {
		return nil, &coreauth.Error{HTTPStatus: http.StatusTooManyRequests, Message: "quota exhausted"}
	}
	if e.onCredits != nil {
		e.onCredits()
	}
	errMsg := e.errBody
	if errMsg == "" {
		errMsg = `{"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"VALIDATION_REQUIRED"}]}}`
	}
	firstData := e.firstData
	if firstData == nil {
		firstData = []byte(`data: {"type":"response.created"`)
	}
	chunks := make(chan coreexecutor.StreamChunk, 2)
	chunks <- coreexecutor.StreamChunk{Payload: firstData}
	chunks <- coreexecutor.StreamChunk{Err: &coreauth.Error{
		HTTPStatus: http.StatusForbidden,
		Message:    errMsg,
	}}
	close(chunks)
	return &coreexecutor.StreamResult{
		Headers: http.Header{"Content-Type": {"text/event-stream"}},
		Chunks:  chunks,
	}, nil
}

func (e *issue7658IncompleteSSEValidationExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (e *issue7658IncompleteSSEValidationExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, &coreauth.Error{Code: "not_implemented", Message: "CountTokens not implemented"}
}

func (e *issue7658IncompleteSSEValidationExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, &coreauth.Error{Code: "not_implemented", Message: "HttpRequest not implemented"}
}

func (e *issue7658IncompleteSSEValidationExecutor) snapshot() ([]string, []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	normal := append([]string(nil), e.normalCalls...)
	credits := append([]string(nil), e.creditsCalls...)
	return normal, credits
}

func TestExecuteStreamWithAuthManager_IncompleteSSEBeforeValidationRequiredDoesNotReplaySecondAuth(t *testing.T) {
	const model = "claude-sonnet-4-6-issue7658-handler-sseval"
	executor := &issue7658IncompleteSSEValidationExecutor{
		secondAuthID: "ag-7658-sse-2",
		secondData:   []byte("data: {\"type\":\"response.completed\"}\n\n"),
	}
	manager := coreauth.NewManager(nil, &coreauth.FillFirstSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{
		QuotaExceeded: internalconfig.QuotaExceeded{AntigravityCredits: true},
	})
	manager.SetRetryConfig(0, 0, 1)
	manager.RegisterExecutor(executor)

	for _, id := range []string{"ag-7658-sse-1", "ag-7658-sse-2"} {
		if _, errReg := manager.Register(context.Background(), &coreauth.Auth{
			ID:         id,
			Provider:   "antigravity",
			Status:     coreauth.StatusActive,
			Attributes: map[string]string{coreauth.AttributeAuthKind: coreauth.AuthKindOAuth},
		}); errReg != nil {
			t.Fatalf("Register(%s): %v", id, errReg)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "antigravity", []*registry.ModelInfo{{ID: model}})
	}
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient("ag-7658-sse-1")
		registry.GetGlobalRegistry().UnregisterClient("ag-7658-sse-2")
	})

	handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{
		Streaming: sdkconfig.StreamingConfig{
			BootstrapRetries: 1,
		},
	}, manager)

	dataChan, _, errChan := handler.ExecuteStreamWithAuthManager(context.Background(), "openai-response", model, []byte(`{"model":"`+model+`"}`), "")
	var gotData []byte
	if dataChan != nil {
		for chunk := range dataChan {
			gotData = append(gotData, chunk...)
		}
	}
	if len(gotData) != 0 {
		t.Fatalf("dataChan emitted %q, want empty before pre-output error", string(gotData))
	}
	var gotErr *interfaces.ErrorMessage
	for msg := range errChan {
		if msg != nil {
			gotErr = msg
		}
	}
	if gotErr == nil || gotErr.StatusCode != http.StatusForbidden || gotErr.Error == nil || !strings.Contains(gotErr.Error.Error(), "VALIDATION_REQUIRED") {
		t.Fatalf("err = %+v, want 403 VALIDATION_REQUIRED", gotErr)
	}
	normalCalls, creditsCalls := executor.snapshot()
	t.Logf("TRACE sends: normal=%v credits=%v bytes=%d", normalCalls, creditsCalls, len(gotData))
	if len(normalCalls) != 1 || normalCalls[0] != "ag-7658-sse-1" {
		t.Fatalf("normalCalls = %v, want [ag-7658-sse-1] (bootstrap retry must not replay)", normalCalls)
	}
	if len(creditsCalls) != 1 || creditsCalls[0] != "ag-7658-sse-1" {
		t.Fatalf("creditsCalls = %v, want [ag-7658-sse-1] (second auth must never be called)", creditsCalls)
	}
}

// fork-requirement: CORE-11
func TestExecuteStreamWithAuthManager_IncompleteSSEBeforeValidationRequiredContinueRuleRotates(t *testing.T) {
	const model = "claude-sonnet-4-6-issue7658-handler-ssecont"
	wantPayload := "data: {\"type\":\"response.completed\"}\n\n"
	executor := &issue7658IncompleteSSEValidationExecutor{
		secondAuthID: "ag-7658-ssec-2",
		secondData:   []byte(wantPayload),
	}
	manager := coreauth.NewManager(nil, &coreauth.FillFirstSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{
		QuotaExceeded: internalconfig.QuotaExceeded{AntigravityCredits: true},
		OAuthRequestScopedErrors: map[string][]internalconfig.RequestScopedErrorRule{
			"antigravity": {
				{
					Status: http.StatusForbidden,
					Match:  []string{"VALIDATION_REQUIRED"},
					Action: "continue",
				},
			},
		},
	})
	manager.SetRetryConfig(0, 0, 1)
	manager.RegisterExecutor(executor)

	for _, id := range []string{"ag-7658-ssec-1", "ag-7658-ssec-2"} {
		if _, errReg := manager.Register(context.Background(), &coreauth.Auth{
			ID:         id,
			Provider:   "antigravity",
			Status:     coreauth.StatusActive,
			Attributes: map[string]string{coreauth.AttributeAuthKind: coreauth.AuthKindOAuth},
		}); errReg != nil {
			t.Fatalf("Register(%s): %v", id, errReg)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "antigravity", []*registry.ModelInfo{{ID: model}})
	}
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient("ag-7658-ssec-1")
		registry.GetGlobalRegistry().UnregisterClient("ag-7658-ssec-2")
	})

	handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{
		Streaming: sdkconfig.StreamingConfig{
			BootstrapRetries: 1,
		},
	}, manager)

	dataChan, _, errChan := handler.ExecuteStreamWithAuthManager(context.Background(), "openai-response", model, []byte(`{"model":"`+model+`"}`), "")
	var gotData []byte
	if dataChan != nil {
		for chunk := range dataChan {
			gotData = append(gotData, chunk...)
		}
	}
	var gotErr *interfaces.ErrorMessage
	for msg := range errChan {
		if msg != nil {
			gotErr = msg
		}
	}
	normalCalls, creditsCalls := executor.snapshot()
	t.Logf("TRACE sends: normal=%v credits=%v bytes=%d", normalCalls, creditsCalls, len(gotData))
	if gotErr != nil {
		t.Fatalf("unexpected err = %+v, want rotation to second auth on continue rule", gotErr)
	}
	if string(gotData) != wantPayload {
		t.Fatalf("data = %q, want %q", string(gotData), wantPayload)
	}
	if !slices.Equal(normalCalls, []string{"ag-7658-ssec-1", "ag-7658-ssec-2"}) || !slices.Equal(creditsCalls, []string{"ag-7658-ssec-1"}) {
		t.Fatalf("sends: normal=%v credits=%v; want normal [first second], credits [first]", normalCalls, creditsCalls)
	}
}

// fork-requirement: CORE-11
func TestExecuteStreamWithAuthManager_IncompleteSSEBeforeRequestScopedStopDoesNotReplay(t *testing.T) {
	const model = "claude-sonnet-4-6-issue7658-handler-ssestop"
	executor := &issue7658IncompleteSSEValidationExecutor{
		secondAuthID: "ag-7658-ssestop-2",
		secondData:   []byte("data: {\"type\":\"response.completed\"}\n\n"),
		errBody:      `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"permission denied"}}`,
	}
	manager := coreauth.NewManager(nil, &coreauth.FillFirstSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{
		QuotaExceeded: internalconfig.QuotaExceeded{AntigravityCredits: true},
		OAuthRequestScopedErrors: map[string][]internalconfig.RequestScopedErrorRule{
			"antigravity": {
				{
					Status: http.StatusForbidden,
					Match:  []string{"permission denied"},
					Action: "stop",
				},
			},
		},
	})
	manager.SetRetryConfig(0, 0, 1)
	manager.RegisterExecutor(executor)

	for _, id := range []string{"ag-7658-ssestop-1", "ag-7658-ssestop-2"} {
		if _, errReg := manager.Register(context.Background(), &coreauth.Auth{
			ID:         id,
			Provider:   "antigravity",
			Status:     coreauth.StatusActive,
			Attributes: map[string]string{coreauth.AttributeAuthKind: coreauth.AuthKindOAuth},
		}); errReg != nil {
			t.Fatalf("Register(%s): %v", id, errReg)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "antigravity", []*registry.ModelInfo{{ID: model}})
	}
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient("ag-7658-ssestop-1")
		registry.GetGlobalRegistry().UnregisterClient("ag-7658-ssestop-2")
	})

	handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{
		Streaming: sdkconfig.StreamingConfig{
			BootstrapRetries: 1,
		},
	}, manager)

	dataChan, _, errChan := handler.ExecuteStreamWithAuthManager(context.Background(), "openai-response", model, []byte(`{"model":"`+model+`"}`), "")
	var gotData []byte
	if dataChan != nil {
		for chunk := range dataChan {
			gotData = append(gotData, chunk...)
		}
	}
	var gotErr *interfaces.ErrorMessage
	for msg := range errChan {
		if msg != nil {
			gotErr = msg
		}
	}
	normalCalls, creditsCalls := executor.snapshot()
	t.Logf("TRACE sends: normal=%v credits=%v bytes=%d", normalCalls, creditsCalls, len(gotData))
	if len(gotData) != 0 {
		t.Fatalf("data = %q, want empty", string(gotData))
	}
	if gotErr == nil || gotErr.Error == nil || !strings.Contains(gotErr.Error.Error(), "permission denied") {
		t.Fatalf("err = %+v, want permission denied", gotErr)
	}
	if gotErr.StatusCode != http.StatusForbidden || !coreauth.IsRequestStopError(gotErr.Error) {
		t.Fatalf("error = %+v, want original 403 with request stop", gotErr)
	}
	if len(normalCalls) != 1 || normalCalls[0] != "ag-7658-ssestop-1" {
		t.Fatalf("normalCalls = %v, want [ag-7658-ssestop-1] (stop rule must block bootstrap replay)", normalCalls)
	}
	if len(creditsCalls) != 1 || creditsCalls[0] != "ag-7658-ssestop-1" {
		t.Fatalf("creditsCalls = %v, want [ag-7658-ssestop-1]", creditsCalls)
	}
}

// fork-requirement: CORE-08
func TestExecuteStreamWithAuthManager_AntigravityCreditsContinueDoesNotStartAnotherRound(t *testing.T) {
	const model = "claude-sonnet-4-6-issue7658-handler-round"
	const first, second = "ag-7658-round-1", "ag-7658-round-2"
	const transientFailure = "synthetic transient failure on alternative route"
	manager := coreauth.NewManager(nil, &coreauth.FillFirstSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{
		QuotaExceeded: internalconfig.QuotaExceeded{AntigravityCredits: true},
		OAuthRequestScopedErrors: map[string][]internalconfig.RequestScopedErrorRule{
			"antigravity": {{Status: http.StatusForbidden, Match: []string{"VALIDATION_REQUIRED"}, Action: "continue"}},
		},
	})
	manager.SetRetryConfig(0, 0, 0) // No default retry rounds or credential cap.
	reg := registry.GetGlobalRegistry()
	executor := &issue7658IncompleteSSEValidationExecutor{
		secondAuthID: second,
		secondErr:    &coreauth.Error{HTTPStatus: http.StatusBadGateway, Message: transientFailure},
		onCredits: func() {
			// Make the alternative eligible only after the initial normal round.
			reg.RegisterClient(second, "antigravity", []*registry.ModelInfo{{ID: model}})
			manager.RefreshSchedulerEntry(second)
		},
	}
	manager.RegisterExecutor(executor)
	for _, id := range []string{first, second} {
		credential := &coreauth.Auth{
			ID: id, Provider: "antigravity", Status: coreauth.StatusActive,
			Attributes: map[string]string{coreauth.AttributeAuthKind: coreauth.AuthKindOAuth},
		}
		if id == second {
			// This route could normally retry immediately under its own policy.
			credential.Metadata = map[string]any{"request_retry": 1, "disable_cooling": true}
		}
		if _, err := manager.Register(t.Context(), credential); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { reg.UnregisterClient(id) })
	}
	reg.RegisterClient(first, "antigravity", []*registry.ModelInfo{{ID: model}})
	manager.RefreshSchedulerEntry(first)

	ctx := coreauth.WithRequestBudget(t.Context())
	handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{
		Streaming: sdkconfig.StreamingConfig{BootstrapRetries: 1},
	}, manager)
	dataChan, _, errChan := handler.ExecuteStreamWithAuthManager(ctx, "openai-response", model, []byte(`{"model":"`+model+`"}`), "")
	var data []byte
	if dataChan != nil {
		for chunk := range dataChan {
			data = append(data, chunk...)
		}
	}
	var errs []*interfaces.ErrorMessage
	for msg := range errChan {
		errs = append(errs, msg)
	}
	normal, credits := executor.snapshot()
	budget, ok := coreauth.RequestBudgetSnapshotFromContext(ctx)
	t.Logf("continuation sends: normal=%v credits=%v bytes=%d", normal, credits, len(data))
	t.Logf("request ledger: attempts=%d round=%d roundAttempts=%d", budget.Attempts, budget.Round, budget.RoundAttempts)
	if !slices.Equal(normal, []string{first, second}) || !slices.Equal(credits, []string{first}) {
		t.Errorf("sends: normal=%v credits=%v; want normal [first second], credits [first] with no additional round", normal, credits)
	}
	if !ok || budget.Attempts != 3 || budget.Round != 0 || budget.RoundAttempts != 3 {
		t.Errorf("original request budget = %+v (present=%t), want all three sends in the original ledger", budget, ok)
	}
	if len(data) != 0 || len(errs) != 1 || errs[0] == nil || errs[0].StatusCode != http.StatusBadGateway || errs[0].Error == nil || !strings.Contains(errs[0].Error.Error(), transientFailure) {
		t.Fatalf("data=%q errors=%+v; want no output and the alternative's 502", data, errs)
	}
}

// fork-requirement: CORE-08
func TestExecuteStreamWithAuthManager_AntigravityCreditsContinueDoesNotSpendAnotherBootstrapRetry(t *testing.T) {
	const model = "claude-sonnet-4-6-issue7658-handler-budget"
	const first, second = "ag-7658-handler-1", "ag-7658-handler-2"
	const failure = "synthetic first-chunk failure on alternative route"
	const header = "X-Upstream-Attempt"
	manager := coreauth.NewManager(nil, &coreauth.FillFirstSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{
		QuotaExceeded: internalconfig.QuotaExceeded{AntigravityCredits: true},
		OAuthRequestScopedErrors: map[string][]internalconfig.RequestScopedErrorRule{
			"antigravity": {{Status: http.StatusForbidden, Match: []string{"VALIDATION_REQUIRED"}, Action: "continue"}},
		},
	})
	manager.SetRetryConfig(0, 0, 1)
	reg := registry.GetGlobalRegistry()
	registerRoute := func(id string) {
		reg.RegisterClient(id, "antigravity", []*registry.ModelInfo{{ID: model}})
		manager.RefreshSchedulerEntry(id)
	}
	executor := &issue7658IncompleteSSEValidationExecutor{
		secondAuthID: second,
		secondChunkErr: &coreauth.Error{
			HTTPStatus: http.StatusBadGateway, Message: failure,
		},
		secondHeaders: http.Header{header: {"alternative"}},
		// The alternative becomes eligible only after the initial quota rejection.
		onCredits: func() { registerRoute(second) },
	}
	manager.RegisterExecutor(executor)
	for _, id := range []string{first, second} {
		auth := &coreauth.Auth{
			ID: id, Provider: "antigravity", Status: coreauth.StatusActive,
			Attributes: map[string]string{coreauth.AttributeAuthKind: coreauth.AuthKindOAuth},
		}
		if id == second {
			// Keep the route selectable so cooldown cannot hide a surplus handler retry.
			auth.Metadata = map[string]any{"disable_cooling": true}
		}
		if _, err := manager.Register(t.Context(), auth); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { reg.UnregisterClient(id) })
	}
	registerRoute(first)

	ctx := coreauth.WithRequestBudget(t.Context())
	handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{
		PassthroughHeaders: true,
		Streaming:          sdkconfig.StreamingConfig{BootstrapRetries: 2},
	}, manager)
	dataChan, headers, errChan := handler.ExecuteStreamWithAuthManager(ctx, "openai-response", model, []byte(`{"model":"`+model+`"}`), "")
	if dataChan == nil || errChan == nil {
		t.Fatalf("expected stream and error channels, got data=%v errors=%v", dataChan, errChan)
	}
	var data []byte
	for chunk := range dataChan {
		data = append(data, chunk...)
	}
	var errs []*interfaces.ErrorMessage
	for msg := range errChan {
		errs = append(errs, msg)
	}

	normal, credits := executor.snapshot()
	budget, ok := coreauth.RequestBudgetSnapshotFromContext(ctx)
	t.Logf("credits continuation: normal=%v credits=%v attempts=%d", normal, credits, budget.Attempts)
	if !slices.Equal(normal, []string{first, second}) || !slices.Equal(credits, []string{first}) {
		t.Errorf("normal=%v credits=%v; want one continuation invocation on the alternative", normal, credits)
	}
	if !ok || budget.Attempts != 3 || budget.Round != 0 || budget.RoundAttempts != 3 {
		t.Errorf("original request budget = %+v (present=%t), want exactly three attempts in the original round", budget, ok)
	}
	if len(errs) != 1 || errs[0] == nil || errs[0].Error == nil {
		t.Fatalf("errors=%+v, want one alternative error", errs)
	}
	gotErr := errs[0]
	t.Logf("credits continuation boundary: status=%d header=%q bytes=%d", gotErr.StatusCode, headers.Get(header), len(data))
	if len(data) != 0 || gotErr.StatusCode != http.StatusBadGateway || !strings.Contains(gotErr.Error.Error(), failure) {
		t.Errorf("data=%q status=%d error=%v; want no output and the alternative's 502", data, gotErr.StatusCode, gotErr.Error)
	}
	if headers.Get(header) != "alternative" || gotErr.Addon.Get(header) != "alternative" {
		t.Errorf("stream headers=%v error headers=%v; want the alternative's header", headers, gotErr.Addon)
	}
}

// fork-requirement: CORE-08
// fork-requirement: CORE-11
func TestExecuteStreamWithAuthManager_AntigravityCreditsContinueReplayFences(t *testing.T) {
	const model = "claude-sonnet-4-6-issue7658-handler-fences"
	const first = "ag-7658-fences-1"
	const second = "ag-7658-fences-2"
	const visible = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"first\"}\n\n"
	for _, tc := range []struct {
		name       string
		bootstrap  int
		pinned     bool
		unroutable bool
		request    string
		wantData   string
	}{
		{name: "visible_output", bootstrap: 1, wantData: visible},
		{name: "no_bootstrap_retries"},
		{name: "pinned_auth", bootstrap: 1, pinned: true},
		{name: "no_qualified_alternative", bootstrap: 1, unroutable: true},
		{name: "server_owned_continuation", bootstrap: 1, request: `,"previous_response_id":"resp_synthetic"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := &issue7658IncompleteSSEValidationExecutor{
				secondAuthID: second,
				secondData:   []byte("data: {\"type\":\"response.completed\"}\n\n"),
			}
			if tc.wantData != "" {
				executor.firstData = []byte(tc.wantData)
			}
			manager := coreauth.NewManager(nil, &coreauth.FillFirstSelector{}, nil)
			manager.SetConfig(&internalconfig.Config{
				QuotaExceeded: internalconfig.QuotaExceeded{AntigravityCredits: true},
				OAuthRequestScopedErrors: map[string][]internalconfig.RequestScopedErrorRule{
					"antigravity": {{Status: http.StatusForbidden, Match: []string{"VALIDATION_REQUIRED"}, Action: "continue"}},
				},
			})
			manager.SetRetryConfig(0, 0, 1)
			manager.RegisterExecutor(executor)
			for _, id := range []string{first, second} {
				if _, err := manager.Register(t.Context(), &coreauth.Auth{
					ID: id, Provider: "antigravity", Status: coreauth.StatusActive,
					Attributes: map[string]string{coreauth.AttributeAuthKind: coreauth.AuthKindOAuth},
				}); err != nil {
					t.Fatal(err)
				}
				if id != second || !tc.unroutable {
					registry.GetGlobalRegistry().RegisterClient(id, "antigravity", []*registry.ModelInfo{{ID: model}})
					t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
				}
			}
			ctx := t.Context()
			if tc.pinned {
				ctx = WithPinnedAuthID(ctx, first)
			}
			handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{
				Streaming: sdkconfig.StreamingConfig{BootstrapRetries: tc.bootstrap},
			}, manager)
			dataChan, _, errChan := handler.ExecuteStreamWithAuthManager(ctx, "openai-response", model, []byte(`{"model":"`+model+`"`+tc.request+`}`), "")
			var data []byte
			if dataChan != nil {
				for chunk := range dataChan {
					data = append(data, chunk...)
				}
			}
			var errs []*interfaces.ErrorMessage
			for msg := range errChan {
				errs = append(errs, msg)
			}
			normal, credits := executor.snapshot()
			t.Logf("TRACE sends: normal=%v credits=%v bytes=%d", normal, credits, len(data))
			if !slices.Equal(normal, []string{first}) || !slices.Equal(credits, []string{first}) {
				t.Fatalf("sends: normal=%v credits=%v; want one each on first auth", normal, credits)
			}
			if string(data) != tc.wantData || len(errs) != 1 || errs[0] == nil || errs[0].StatusCode != http.StatusForbidden || !coreauth.IsAntigravityValidationRequiredError(errs[0].Error) {
				t.Fatalf("data=%q errors=%+v; want %q followed by 403 VALIDATION_REQUIRED", data, errs, tc.wantData)
			}
		})
	}
}
