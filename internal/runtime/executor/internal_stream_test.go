package executor

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chatstream"
	auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	sdk "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/internalstream"
	translator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func issue225Options(path, format string, payload []byte) sdk.Options {
	return sdk.Options{SourceFormat: translator.FromString(format), OriginalRequest: payload, Metadata: map[string]any{sdk.RequestPathMetadataKey: path}}
}

func TestIssue225AdapterRejectRequiresCoreCommit(t *testing.T) {
	for _, param := range []string{"stream", "stream_options.include_usage"} {
		t.Run(param, func(t *testing.T) {
			var sends atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				call := sends.Add(1)
				if call == 1 {
					if !ojson.GetBytesNoCopy(body, "stream_options.include_usage").Bool() {
						t.Error("missing injected option")
					}
					w.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(w, `{"error":{"type":"invalid_request_error","code":"unsupported_parameter","param":"`+param+`"}}`)
					return
				}
				if call == 2 && param == "stream_options.include_usage" {
					if !ojson.GetBytesNoCopy(body, "stream").Bool() || ojson.GetBytesNoCopy(body, "stream_options").Exists() {
						t.Error("only the rejected option may be removed")
					}
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
					return
				}
				if ojson.GetBytesNoCopy(body, "stream").Bool() || ojson.GetBytesNoCopy(body, "stream_options").Exists() {
					t.Error("native request retained stream fields")
				}
				_, _ = io.WriteString(w, `{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
			}))
			defer server.Close()
			ctx := internalstream.WithPolicy(t.Context(), internalstream.Policy{}, t.TempDir())
			cfg := &config.Config{}
			payload := []byte(`{"model":"new","messages":[{"role":"user","content":"hello"}]}`)
			call := func(attempt context.Context) error {
				_, err := NewOpenAICompatExecutor("sample", cfg).executeWithCredentials(attempt, &auth.Auth{ID: "synthetic"}, sdk.Request{Model: "new", Payload: payload}, issue225Options("/v1/chat/completions", "openai", payload), server.URL, "", &config.OpenAICompatibility{UpstreamProtocol: "chat"})
				return err
			}
			first := internalstream.WithAttempt(ctx, false)
			if call(first) == nil || sends.Load() != 1 || internalstream.CommitRejection(first) {
				t.Fatal("the adapter must neither retry nor prematurely commit a rejection")
			}
			if internalstream.Finish(first, true, 1) != 400 || !internalstream.CommitRejection(first) || internalstream.CommitRejection(first) {
				t.Fatal("a confirmed rejection can be committed only once")
			}
			if err := call(internalstream.WithAttempt(ctx, false)); err != nil || sends.Load() != 2 {
				t.Fatalf("cached route: %v", err)
			}
			cfg.Payload.Override = []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "*"}}, Params: map[string]any{"stream": false}}}
			if err := call(internalstream.WithAttempt(internalstream.WithPolicy(t.Context(), internalstream.Policy{}, t.TempDir()), false)); err != nil || sends.Load() != 3 {
				t.Fatalf("user override: %v", err)
			}
		})
	}
}

func TestIssue225NativeAndAggregate(t *testing.T) {
	const chatRequest = `{"model":"new-model","messages":[{"role":"user","content":"hello"}],"stream":false}`
	const chatFinal = `{"id":"c","object":"chat.completion","model":"new-model","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"completion_tokens":3,"total_tokens":11}}`
	const geminiRequest = `{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`
	const geminiFinal = `{"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"hello"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":8,"candidatesTokenCount":3,"totalTokenCount":11}}`
	const responsesFinal = `{"id":"r","object":"response","model":"new-model","status":"completed","output":[{"type":"message","id":"msg","role":"assistant","content":[{"type":"output_text","text":"hello"}]}],"usage":{"input_tokens":8,"output_tokens":3,"total_tokens":11}}`
	chatEvents := []string{`{"id":"c","object":"chat.completion.chunk","model":"new-model","choices":[{"index":0,"delta":{"role":"assistant","content":"he"}}]}`, `{"choices":[{"index":0,"delta":{"content":"llo"},"finish_reason":"stop"}]}`, `{"choices":[],"usage":{"prompt_tokens":8,"completion_tokens":3,"total_tokens":11}}`, "[DONE]"}
	geminiEvents := []string{`{"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"he"}]}}],"usageMetadata":{"promptTokenCount":8,"totalTokenCount":9}}`, `{"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"llo"}]},"finishReason":"STOP"}]}`, `{"usageMetadata":{"promptTokenCount":8,"candidatesTokenCount":3,"totalTokenCount":11}}`}
	for _, tc := range []struct {
		provider, format, path, payload, native, text, usage string
		events                                               []string
	}{
		{"chat", "openai", "/v1/chat/completions", chatRequest, chatFinal, "choices.0.message.content", "usage.completion_tokens", chatEvents},
		{"kimi", "openai", "/v1/chat/completions", chatRequest, chatFinal, "choices.0.message.content", "usage.completion_tokens", chatEvents},
		{"kimi-responses", "openai-response", "/v1/responses", `{"model":"new-model","input":"hello","store":false}`, responsesFinal, "output.0.content.0.text", "usage.output_tokens", []string{`{"type":"response.completed","response":` + responsesFinal + "}"}},
		{"responses", "openai-response", "/v1/responses", `{"model":"new-model","input":"hello","store":false}`, responsesFinal, "output.0.content.0.text", "usage.output_tokens", []string{`{"type":"response.completed","response":` + responsesFinal + "}"}},
		{"claude", "claude", "/v1/messages", `{"model":"new-model","messages":[{"role":"user","content":"hello"}],"max_tokens":512}`, `{"id":"m","type":"message","role":"assistant","model":"new-model","content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn","usage":{"input_tokens":8,"output_tokens":3}}`, "content.0.text", "usage.output_tokens", []string{
			`{"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"new-model","content":[],"usage":{"input_tokens":8,"output_tokens":1}}}`,
			`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}`,
			`{"type":"content_block_stop","index":0}`, `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}`, `{"type":"message_stop"}`}},
		{"gemini", "gemini", "/v1beta/models/new-model:generateContent", geminiRequest, geminiFinal, "candidates.0.content.parts.0.text", "usageMetadata.candidatesTokenCount", geminiEvents},
		{"vertex", "gemini", "/v1beta/models/new-model:generateContent", geminiRequest, geminiFinal, "candidates.0.content.parts.0.text", "usageMetadata.candidatesTokenCount", geminiEvents},
	} {
		t.Run(tc.provider, func(t *testing.T) {
			var sends atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				call := sends.Add(1)
				body, _ := io.ReadAll(r.Body)
				stream := ojson.GetBytesNoCopy(body, "stream").Bool()
				if tc.format == "gemini" {
					stream = strings.HasSuffix(r.URL.Path, ":streamGenerateContent") && r.URL.Query().Get("alt") == "sse"
				}
				if stream != (call == 2) {
					t.Errorf("send %d upstream stream=%v", call, stream)
				}
				if tc.format == "openai" && stream != ojson.GetBytesNoCopy(body, "stream_options.include_usage").Bool() {
					t.Error("usage flag mismatch")
				}
				w.Header().Set("X-Request-ID", "upstream-test")
				if !stream {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, tc.native)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				for _, event := range tc.events {
					_, _ = io.WriteString(w, "data: "+event+"\r\n\r\n")
				}
			}))
			defer srv.Close()
			cfg := &config.Config{}
			a := &auth.Auth{ID: "synthetic", Provider: tc.provider, Attributes: map[string]string{"base_url": srv.URL, "api_key": "local"}}
			for _, mode := range []string{"off", "auto"} {
				policy := internalstream.Policy{Mode: mode, Providers: map[string]internalstream.Provider{tc.provider: {Mode: "auto"}}}
				if tc.provider == "kimi-responses" {
					policy.Providers["kimi"] = internalstream.Provider{Mode: "auto"}
				}
				if tc.provider == "chat" || tc.provider == "responses" {
					policy.Providers = nil
				}
				ctx := internalstream.WithAttempt(internalstream.WithPolicy(t.Context(), policy, ""), false)
				req := sdk.Request{Model: "new-model", Payload: []byte(tc.payload)}
				opts := issue225Options(tc.path, tc.format, req.Payload)
				var resp sdk.Response
				var err error
				switch tc.provider {
				case "gemini":
					resp, err = NewGeminiExecutor(cfg).Execute(ctx, a, req, opts)
				case "vertex":
					resp, err = NewGeminiVertexExecutor(cfg).Execute(ctx, a, req, opts)
				case "kimi", "kimi-responses":
					resp, err = NewKimiExecutor(cfg).Execute(ctx, a, req, opts)
				case "claude":
					resp, err = NewClaudeExecutor(cfg).Execute(ctx, a, req, opts)
				default:
					resp, err = NewOpenAICompatExecutor(tc.provider, cfg).executeWithCredentials(ctx, a, req, opts, srv.URL, "", &config.OpenAICompatibility{UpstreamProtocol: tc.provider})
				}
				if err != nil {
					t.Fatalf("%s: %v", mode, err)
				}
				if ojson.GetBytesNoCopy(resp.Payload, tc.text).String() != "hello" || ojson.GetBytesNoCopy(resp.Payload, tc.usage).Int() != 3 {
					t.Fatalf("bad %s final body %s", mode, resp.Payload)
				}
				if resp.Headers.Get("X-Request-ID") != "upstream-test" || strings.Contains(resp.Headers.Get("Content-Type"), "event-stream") {
					t.Errorf("bad %s final headers %v", mode, resp.Headers)
				}
			}
			if sends.Load() != 2 {
				t.Errorf("got %d HTTP sends", sends.Load())
			}
		})
	}
}

func TestIssue225SemanticIdle(t *testing.T) {
	for _, tc := range []string{"headers", "heartbeat", "cancel"} {
		t.Run(tc, func(t *testing.T) {
			var sends atomic.Int32
			ctx, cancel := context.WithCancel(internalstream.WithPolicy(t.Context(), internalstream.Policy{IdleTimeout: "100ms"}, ""))
			defer cancel()
			ended := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sends.Add(1)
				defer close(ended)
				_, _ = io.Copy(io.Discard, r.Body)
				if tc == "cancel" {
					cancel()
				}
				w.Header().Set("Content-Type", "text/event-stream")
				ticker := time.NewTicker(5 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-r.Context().Done():
						return
					case <-ticker.C:
						if tc != "headers" {
							_, _ = io.WriteString(w, ": ping\n\ndata: {\"choices\":[]}\n\n")
							w.(http.Flusher).Flush()
						}
					}
				}
			}))
			defer srv.Close()
			payload := []byte(`{"model":"new-model","messages":[{"role":"user","content":"hello"}]}`)
			_, err := NewOpenAICompatExecutor("chat", &config.Config{}).executeWithCredentials(ctx, &auth.Auth{ID: "local"}, sdk.Request{Model: "new-model", Payload: payload}, issue225Options("/v1/chat/completions", "openai", payload), srv.URL, "", &config.OpenAICompatibility{UpstreamProtocol: "chat"})
			if tc == "cancel" {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected cancellation, got %v", err)
				}
			} else if !errors.Is(err, chatstream.ErrIdle) {
				t.Fatalf("expected single-attempt timeout, got %v", err)
			}
			select {
			case <-ended:
			case <-time.After(2 * time.Second):
				t.Fatal("upstream not released")
			}
			if sends.Load() != 1 {
				t.Fatalf("got %d sends", sends.Load())
			}
		})
	}
}
