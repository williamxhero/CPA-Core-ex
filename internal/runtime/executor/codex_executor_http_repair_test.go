package executor

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

const contextRejection = `{"error":{"code":"upstream_unavailable","message":"对话上下文校验失败。请保留原对话，另开新对话并提供必要的上下文后重试。 (request id: example)","type":"server_error"},"request_id":"example"}`
const contextFailedEvent = `{"type":"response.failed","response":` + contextRejection + `}`
const codexRepairTestFailure = `{"type":"response.failed","response":{"id":"resp_rejected","status":"failed","error":{"type":"invalid_request_error","code":"invalid_encrypted_content","message":"The encrypted content could not be verified. Retry without the invalid encrypted items."}}}`

func codexHTTPRepairTestRequest() cliproxyexecutor.Request {
	return cliproxyexecutor.Request{
		Model: "gpt-5.4",
		Payload: []byte(`{"model":"gpt-5.4","store":false,"input":[` +
			`{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"keep summary"}],"encrypted_content":"` + validCodexReasoningEncryptedContentForTestSeed(42) + `"},` +
			`{"type":"reasoning","summary":[],"encrypted_content":"` + validCodexReasoningEncryptedContentForTestSeed(43) + `"},` +
			`{"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{}"},` +
			`{"type":"function_call_output","call_id":"call_1","output":"tool result"},` +
			`{"type":"message","role":"user","content":[{"type":"input_text","text":"keep user message"}]}]}`),
	}
}

func TestCodexHTTPRepairRejectsAndRebuildsRequest(t *testing.T) {
	tests := []struct {
		name          string
		stream        bool
		compact       bool
		httpRejection bool
		codeLess      bool
	}{
		{name: "context_http", httpRejection: true},
		{name: "context_stream", stream: true},
		{name: "http_json", httpRejection: true},
		{name: "nonstream_response_failed"},
		{name: "stream_response_failed", stream: true},
		{name: "stream_message_only", stream: true, codeLess: true},
		{name: "compact_http_json", compact: true, httpRejection: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requests := make(chan []byte, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read request: %v", err)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				requests <- body
				if ojson.GetBytes(body, "input.0.encrypted_content").Exists() {
					if test.httpRejection {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusBadRequest)
						if test.name == "context_http" {
							_, _ = io.WriteString(w, "data: "+contextRejection)
							return
						}
						_, _ = io.WriteString(w, `{"error":{"code":"thinking_signature_invalid","message":"The encrypted content could not be verified."}}`)
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					rejection := codexRepairTestFailure
					if test.name == "context_stream" {
						rejection = contextFailedEvent
					}
					if test.codeLess {
						rejection = strings.ReplaceAll(rejection, `"code":"invalid_encrypted_content",`, "")
					}
					_, _ = io.WriteString(w, "data: "+`{"type":"response.created","response":{"id":"resp_rejected"}}`+"\n\n")
					_, _ = io.WriteString(w, "data: "+rejection+"\n\n")
					return
				}
				if test.compact {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"id":"resp_repaired","object":"response.compaction","output":[]}`)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: "+`{"type":"response.completed","response":{"id":"resp_repaired","status":"completed","model":"gpt-5.4","output":[]}}`+"\n\n")
			}))
			defer server.Close()

			executor := NewCodexExecutor(&config.Config{})
			auth := &cliproxyauth.Auth{ID: "codex-repair-http", Attributes: map[string]string{"base_url": server.URL, "api_key": "test"}}
			req := codexHTTPRepairTestRequest()
			original := string(req.Payload)
			opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse, Stream: test.stream}
			if test.compact {
				opts.Alt = "responses/compact"
			}
			ctx := cliproxyexecutor.WithCodexRepair(context.Background())
			execute := func() error {
				if !test.stream {
					_, err := executor.Execute(ctx, auth, req, opts)
					return err
				}
				result, err := executor.ExecuteStream(ctx, auth, req, opts)
				if err != nil {
					return err
				}
				for chunk := range result.Chunks {
					if strings.Contains(string(chunk.Payload), "resp_rejected") {
						t.Error("failed attempt leaked its response ID")
					}
					if chunk.Err != nil {
						return chunk.Err
					}
				}
				return nil
			}
			if err := execute(); cliproxyexecutor.CodexRepairCount(err) != 2 || !cliproxyexecutor.BeginCodexRepair(ctx, err) {
				t.Fatalf("first attempt error = %v, want a repairable rejection with two removable fields", err)
			}
			if err := execute(); err != nil {
				t.Fatalf("repaired attempt: %v", err)
			}
			if len(requests) != 2 {
				t.Fatalf("sends = %d, want 2", len(requests))
			}
			first, repaired := <-requests, <-requests
			for _, path := range []string{"input.0.encrypted_content", "input.1.encrypted_content"} {
				if !ojson.GetBytes(first, path).Exists() || ojson.GetBytes(repaired, path).Exists() {
					t.Errorf("%s should be present only on the first attempt", path)
				}
			}
			for path, value := range map[string]string{
				"input.0.summary.0.text": "keep summary",
				"input.2.call_id":        "call_1",
				"input.3.output":         "tool result",
				"input.4.content.0.text": "keep user message",
			} {
				if got := ojson.GetBytes(repaired, path).String(); got != value {
					t.Errorf("repaired %s = %q, want %q", path, got, value)
				}
			}
			if string(req.Payload) != original {
				t.Error("original request changed")
			}
		})
	}
}

func TestCodexHTTPRepairDoesNotReplayAfterHostedToolEvent(t *testing.T) {
	for _, stream := range []bool{false, true} {
		name := "nonstream"
		if stream {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: "+`{"type":"response.web_search_call.in_progress","output_index":0,"item_id":"ws_1"}`+"\n\n")
				_, _ = io.WriteString(w, "data: "+codexRepairTestFailure+"\n\n")
			}))
			defer server.Close()

			executor := NewCodexExecutor(&config.Config{})
			auth := &cliproxyauth.Auth{ID: "codex-repair-http", Attributes: map[string]string{"base_url": server.URL, "api_key": "test"}}
			ctx := cliproxyexecutor.WithCodexRepair(context.Background())
			req := codexHTTPRepairTestRequest()
			opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse, Stream: stream}
			var err error
			if stream {
				var result *cliproxyexecutor.StreamResult
				result, err = executor.ExecuteStream(ctx, auth, req, opts)
				if err == nil {
					for chunk := range result.Chunks {
						if chunk.Err != nil {
							err = chunk.Err
						}
					}
				}
			} else {
				_, err = executor.Execute(ctx, auth, req, opts)
			}
			if err == nil || cliproxyexecutor.IsCodexRepairRejection(err) {
				t.Fatalf("error = %v, want signature rejection that cannot be replayed", err)
			}
		})
	}
}

func TestCodexHTTPRepairSeparatesCompressionFallback(t *testing.T) {
	for _, test := range []struct {
		name      string
		rejection string
		wantSends int
	}{
		{"context", "data: " + contextRejection, 1},
		{"signature", `{"error":{"code":"invalid_encrypted_content"}}`, 1},
		{"compression", `{"error":{"code":"bad_request"}}`, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			encodings := make(chan string, 2)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				encodings <- req.Header.Get("Content-Encoding")
				if req.Header.Get("Content-Encoding") == "zstd" {
					w.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(w, test.rejection)
				}
			}))
			defer server.Close()

			ctx := cliproxyexecutor.WithCodexRepair(context.Background())
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, strings.NewReader("\x28\xb5\x2f\xfdcompressed"))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := doCodexRequest(server.Client(), req, []byte(`{}`), func(*http.Request) {}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if got := len(encodings); got != test.wantSends {
				t.Fatalf("sends = %d, want %d", got, test.wantSends)
			}
			if got := <-encodings; got != "zstd" {
				t.Fatalf("first content encoding = %q, want zstd", got)
			}
			if test.wantSends == 1 {
				body, err := io.ReadAll(resp.Body)
				if err != nil || string(body) != test.rejection {
					t.Fatalf("rejection body = %q, err = %v", body, err)
				}
			} else if got := <-encodings; got != "" {
				t.Fatalf("fallback content encoding = %q, want empty", got)
			}
		})
	}
}
