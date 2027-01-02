package auth

import (
	"bytes"
	"context"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// Keep the best partial envelope for the caller if the sweep runs out of routes.
// No generated limit is ever written back into the caller's original request.
type outputLimitRecovery struct {
	partial executor.Response
	used    int64
}

func outputLimitSignal(body []byte) (int64, bool) {
	if !bytes.Contains(body, []byte("length")) && !bytes.Contains(body, []byte("max_tokens")) && !bytes.Contains(body, []byte("max_output_tokens")) && !bytes.Contains(body, []byte("MAX_TOKENS")) {
		return 0, false
	}
	if !ojson.ValidBytes(body) {
		return 0, false
	}
	r := ojson.ParseBytes(body)
	if r.Get("error").Type != ojson.Null {
		return 0, false
	}
	switch {
	case r.Get("choices.0.finish_reason").String() == "length":
		c := r.Get("choices.0.message")
		if r.Get("choices.1").Exists() || c.Get("tool_calls.0").Exists() || c.Get("function_call").IsObject() || c.Get("refusal").String() != "" {
			return 0, false
		}
		return r.Get("usage.completion_tokens").Int(), true
	case r.Get("stop_reason").String() == "max_tokens":
		for _, part := range r.Get("content").Array() {
			switch part.Get("type").String() {
			case "text", "thinking", "redacted_thinking":
			default:
				return 0, false
			}
		}
		return r.Get("usage.output_tokens").Int(), true
	case r.Get("status").String() == "incomplete" && r.Get("incomplete_details.reason").String() == "max_output_tokens":
		for _, item := range r.Get("output").Array() {
			switch item.Get("type").String() {
			case "message", "reasoning":
			default:
				return 0, false
			}
		}
		return r.Get("usage.output_tokens").Int(), true
	case r.Get("candidates.0.finishReason").String() == "MAX_TOKENS":
		if r.Get("candidates.1").Exists() {
			return 0, false
		}
		for _, part := range r.Get("candidates.0.content.parts").Array() {
			if !part.Get("text").Exists() {
				return 0, false
			}
		}
		return r.Get("usageMetadata.candidatesTokenCount").Int() + r.Get("usageMetadata.thoughtsTokenCount").Int(), true
	}
	return 0, false
}

func outputLimitField(req executor.Request, opts executor.Options) string {
	f := opts.SourceFormat
	if f == "" {
		f = req.Format
	}
	switch f {
	case translator.FormatOpenAI, translator.FormatClaude:
		return "max_tokens"
	case translator.FormatOpenAIResponse, translator.FormatCodex:
		return "max_output_tokens"
	case translator.FormatGemini:
		return "generationConfig.maxOutputTokens"
	default:
		return ""
	}
}

func outputLimitLocked(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	r := ojson.ParseBytes(body)
	for _, path := range []string{"max_tokens", "max_completion_tokens", "max_output_tokens", "generationConfig.maxOutputTokens", "generation_config.max_output_tokens", "maxOutputTokens", "previous_response_id", "conversation"} {
		if r.Get(path).Exists() {
			return true
		}
	}
	return r.Get("store").Bool() || r.Get("background").Bool() || r.Get("stream").Bool()
}

func outputCeiling(req executor.Request, provider string) int64 {
	resolved, _ := ResolvedModelInfo(req)
	for _, info := range []*registry.ModelInfo{resolved, registry.LookupModelInfo(req.Model, provider), registry.LookupStaticModelInfo(req.Model)} {
		if info == nil {
			continue
		}
		if info.MaxCompletionTokens > 0 {
			return int64(info.MaxCompletionTokens)
		}
		if info.OutputTokenLimit > 0 {
			return int64(info.OutputTokenLimit)
		}
	}
	return 0
}

// next returns a larger private request or signals that the current route
// has no more useful attempts. An unchanged token count after an increase
// indicates a lower upstream clamp. Do not keep paying for identical output.
func (s *outputLimitRecovery) next(ctx context.Context, req executor.Request, opts *executor.Options, resp executor.Response, provider string, previous int64, remaining int) (executor.Request, int64, bool) {
	used, limited := outputLimitSignal(resp.Payload)
	if !limited || opts.Stream || ctx.Err() != nil || streamReplayDisabled(ctx) || !budgetCanRepeat(ctx) || replayUnsafeRequest(req, *opts) || requestHasImageGenerationTool(req.Payload) || requestHasImageGenerationTool(opts.OriginalRequest) {
		return req, 0, false
	}
	snapshot, _ := RequestBudgetSnapshotFromContext(ctx)
	field := outputLimitField(req, *opts)
	if snapshot.ReplayUnsafe || snapshot.OutputCommitted || field == "" || !ojson.ValidBytes(req.Payload) || (previous == 0 && (outputLimitLocked(opts.OriginalRequest) || outputLimitLocked(req.Payload))) {
		return req, 0, false
	}
	if s.partial.Payload == nil || used > s.used {
		s.partial = resp
		s.used = used
	}
	if remaining <= 0 || (previous > 0 && used < previous) {
		return req, 0, true
	}
	ceiling := outputCeiling(req, provider)
	if used < 0 || used > 1<<30 || (ceiling > 0 && used >= ceiling) {
		return req, 0, true
	}
	next := 2 * used
	if used == 0 {
		next = 8192
	}
	if ceiling > 0 && (next > ceiling || remaining == 1 || used == 0) {
		next = ceiling
	}
	if next <= previous || next <= used {
		return req, 0, true
	}
	doc := ojson.NewDoc(bytes.Clone(req.Payload))
	if err := doc.Set(field, next); err != nil {
		return req, 0, true
	}
	// Native adapters may translate OriginalRequest directly. Rewrite both
	// attempt-local copies without mutating the bytes held by the scheduler.
	if len(opts.OriginalRequest) > 0 && !bytes.Equal(req.Payload, opts.OriginalRequest) {
		original := ojson.NewDoc(bytes.Clone(opts.OriginalRequest))
		if err := original.Set(field, next); err != nil {
			return req, 0, true
		}
		opts.OriginalRequest = original.Bytes()
	} else {
		opts.OriginalRequest = doc.Bytes()
	}
	req.Payload = doc.Bytes()
	logEntryWithRequestID(ctx).Infof("output_limit_recovery model=%s provider=%s used=%d next=%d", req.Model, provider, used, next)
	return req, next, false
}
func rejectedOutputLimit(err error) bool {
	if err == nil || (statusCodeFromError(err) != 400 && statusCodeFromError(err) != 422) {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, field := range []string{"max_tokens", "max_completion_tokens", "max_output_tokens", "maxoutputtokens", "maximum context length", "context_length_exceeded"} {
		if strings.Contains(msg, field) {
			return true
		}
	}
	return false
}
