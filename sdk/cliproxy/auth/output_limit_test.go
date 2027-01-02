package auth

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

const limitedChat = `{"choices":[{"finish_reason":"length","message":{"content":"partial"}}],"usage":{"completion_tokens":4096}}`
const completeChat = `{"choices":[{"finish_reason":"stop","message":{"content":"complete"}}]}`

type limitExecutor struct {
	providerRetryScriptExecutor
	caps []int64
	mode string
}

func (e *limitExecutor) Execute(ctx context.Context, a *Auth, req executor.Request, opts executor.Options) (executor.Response, error) {
	if err := executor.MarkBusinessUpstreamAttempt(ctx); err != nil {
		return executor.Response{}, err
	}
	cap := ojson.GetBytesNoCopy(req.Payload, "max_tokens").Int()
	if ojson.GetBytesNoCopy(opts.OriginalRequest, "max_tokens").Int() != cap {
		panic("adapter received stale output cap")
	}
	e.caps = append(e.caps, cap)
	if a.ID == "b" || (cap > 0 && e.mode == "grow") {
		return executor.Response{Payload: []byte(completeChat)}, nil
	}
	if cap > 0 && e.mode == "reject" {
		return executor.Response{}, &Error{HTTPStatus: 400, Message: "max_tokens exceeds limit"}
	}
	return executor.Response{Payload: []byte(limitedChat)}, nil
}

func TestOutputLimitSweep(t *testing.T) {
	for _, tc := range []struct {
		mode, body string
		n, routes  int
		want       []int64
		final      string
	}{
		{"grow", "{}", 2, 1, []int64{0, 8192}, completeChat},
		{"clamp", "{}", 3, 2, []int64{0, 8192, 0}, completeChat},
		{"reject", "{}", 2, 2, []int64{0, 8192, 0}, completeChat},
		{"exhaust", "{}", 2, 1, []int64{0, 8192}, limitedChat},
		{"zero", "{}", 0, 2, []int64{0, 0}, completeChat},
		{"explicit", `{"max_completion_tokens":4096}`, 2, 2, []int64{0}, limitedChat},
		{"image", `{"tools":[{"type":"image_generation"}]}`, 2, 2, []int64{0}, limitedChat},
		{"unsafe", `{"tools":[{"type":"web_search"}]}`, 2, 2, []int64{0}, limitedChat},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			p := "length-" + tc.mode
			m := newProviderRetryManager(tc.n, 0, 0, time.Hour)
			for _, id := range []string{"a", "b"}[:tc.routes] {
				priority := "10"
				if id == "a" {
					priority = "100"
				}
				registerProviderRetryAuth(t, m, &Auth{ID: id, Provider: p, Status: StatusActive, Attributes: map[string]string{"priority": priority}}, p)
			}
			e := &limitExecutor{providerRetryScriptExecutor: providerRetryScriptExecutor{provider: p}, mode: tc.mode}
			m.RegisterExecutor(e)
			body := []byte(tc.body)
			ctx := WithRequestBudget(t.Context())
			resp, err := m.Execute(ctx, []string{p}, executor.Request{Model: p, Payload: body}, executor.Options{SourceFormat: translator.FormatOpenAI, OriginalRequest: body})
			snap, _ := RequestBudgetSnapshotFromContext(ctx)
			if err != nil || string(resp.Payload) != tc.final || string(body) != tc.body || !slices.Equal(e.caps, tc.want) || int(snap.Attempts) != len(tc.want) {
				t.Fatalf("calls=%v sends=%d response=%s err=%v", e.caps, snap.Attempts, resp.Payload, err)
			}
		})
	}
}

func TestOutputLimitProtocols(t *testing.T) {
	for _, tc := range []struct {
		format     translator.Format
		body, path string
	}{
		{translator.FormatOpenAI, limitedChat, "max_tokens"},
		{translator.FormatClaude, `{"stop_reason":"max_tokens","usage":{"output_tokens":4096}}`, "max_tokens"},
		{translator.FormatOpenAIResponse, `{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"usage":{"output_tokens":4096}}`, "max_output_tokens"},
		{translator.FormatGemini, `{"candidates":[{"finishReason":"MAX_TOKENS"}],"usageMetadata":{"candidatesTokenCount":4000,"thoughtsTokenCount":96}}`, "generationConfig.maxOutputTokens"},
	} {
		req := executor.Request{Payload: []byte("{}"), Metadata: map[string]any{resolvedHomeModelInfoMetadataKey: &registry.ModelInfo{MaxCompletionTokens: 6100}}}
		var s outputLimitRecovery
		out, n, rotate := s.next(t.Context(), req, &executor.Options{SourceFormat: tc.format}, executor.Response{Payload: []byte(tc.body)}, "test", 0, 2)
		if n != 6100 || rotate || ojson.GetBytesNoCopy(out.Payload, tc.path).Int() != 6100 {
			t.Fatalf("%s %s %d", tc.format, out.Payload, n)
		}
	}
}
