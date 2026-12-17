package pluginhost

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

func TestNonStreamChatTiming(t *testing.T) {
	oldHooks := log.StandardLogger().ReplaceHooks(make(log.LevelHooks))
	hook := logtest.NewGlobal()
	defer log.StandardLogger().ReplaceHooks(oldHooks)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/partial" {
			w.Header().Set("Content-Length", "100")
		}
		if r.URL.Path != "/empty" {
			_, _ = io.WriteString(w, "sensitive-body")
		}
	}))
	defer server.Close()
	client := New().newHTTPClientWithProxy(nil, "direct")
	for _, path := range []string{"/ok", "/empty", "/partial", "/cancel"} {
		t.Run(path, func(t *testing.T) {
			hook.Reset()
			ctx, cancel := context.WithCancel(logging.WithChatStart(logging.WithRequestID(t.Context(), "chat-test"), time.Now()))
			defer cancel()
			if path == "/cancel" {
				cancel()
			}
			_, err := client.Do(ctx, pluginapi.HTTPRequest{URL: server.URL + path + "?sensitive-query"})
			if (err != nil) != (path == "/partial" || path == "/cancel") {
				t.Fatalf("unexpected error: %v", err)
			}
			entry := hook.LastEntry()
			if entry == nil || entry.Data["request_id"] != "chat-test" || strings.Contains(entry.Message, "sensitive") || !strings.HasPrefix(entry.Message, "nonstream_upstream ") {
				t.Fatal("missing or unsafe timing event")
			}
			for field, absent := range map[string]bool{"headers_ms": path == "/cancel", "first_body_ms": path == "/cancel" || path == "/empty", "complete_ms": err != nil} {
				if !strings.Contains(entry.Message, field+"=") || strings.Contains(entry.Message, field+"=-1") != absent {
					t.Fatal(entry.Message)
				}
			}
		})
	}
}

func TestChatStreamWatchdogIsAttemptTimeout(t *testing.T) {
	const idle = "stream exceeded request-timeout"
	err := rpcStreamError(idle, nil)
	if clienterror.HTTPStatusFromError(err) != 504 || !clienterror.IsTransientFailure(0, err) {
		t.Fatal(err)
	}
	for _, other := range []error{rpcStreamError("stream exceeded max-response-bytes", nil), rpcStreamError(idle, &pluginabi.Error{HTTPStatus: 400}), rpcStreamError("unrelated "+idle, nil)} {
		if clienterror.IsTransientFailure(0, other) {
			t.Fatal(other)
		}
	}
}

func TestNonStreamChatStreamTiming(t *testing.T) {
	oldHooks := log.StandardLogger().ReplaceHooks(make(log.LevelHooks))
	hook := logtest.NewGlobal()
	defer log.StandardLogger().ReplaceHooks(oldHooks)
	canceled := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, " \n: ping\n\n")
		w.(http.Flusher).Flush()
		if r.URL.Path == "/cancel" {
			<-r.Context().Done()
			close(canceled)
			return
		}
		_, _ = io.WriteString(w, "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"sensitive\"}\n\n")
		_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"sensitive\"}\n\n")
		_, _ = io.WriteString(w, "data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"sensitive\"}\n\n")
	}))
	defer server.Close()
	client := New().newHTTPClientWithProxy(nil, "direct")
	request, cancelRequest := context.WithCancel(t.Context())
	defer cancelRequest()
	ctx := logging.WithChatStart(logging.WithRequestID(request, "stream-id"), time.Now())
	for _, path := range []string{"/ok", "/cancel"} {
		resp, err := client.DoStream(ctx, pluginapi.HTTPRequest{URL: server.URL + path + "?sensitive"})
		if err != nil {
			t.Fatal(err)
		}
		if path == "/cancel" {
			cancelRequest()
		}
		for chunk := range resp.Chunks {
			if chunk.Err != nil && path != "/cancel" {
				t.Fatal(chunk.Err)
			}
		}
		entry := hook.LastEntry()
		if entry == nil || entry.Data["request_id"] != "stream-id" || strings.Contains(entry.Message, "sensitive") {
			t.Fatal("missing or unsafe timing")
		}
		if path == "/cancel" {
			<-canceled
			for _, part := range []string{"attempt=2 ", "cancel_source=request_canceled", "complete_ms=-1", "reasoning_ms=-1", "text_ms=-1", "tool_ms=-1"} {
				if !strings.Contains(entry.Message, part) {
					t.Fatal(entry.Message)
				}
			}
			continue
		}
		for _, field := range []string{"conn_ms", "wrote_ms", "headers_ms", "first_byte_ms", "first_body_ms", "reasoning_ms", "text_ms", "tool_ms", "complete_ms"} {
			if !strings.Contains(entry.Message, field+"=") || strings.Contains(entry.Message, field+"=-1") {
				t.Fatal(entry.Message)
			}
		}
	}
}

func TestNonStreamChatProgressAcrossChunks(t *testing.T) {
	ctx, timing := startChatHTTP(logging.WithChatStart(t.Context(), time.Now()), true)
	for _, chunk := range []string{" \n\n", ": ping\n\n", "data: {\"choices\":[{\"delta\":{\"content\":\"se"} {
		_, _ = timing.Write([]byte(chunk))
	}
	if timing.first < 0 || timing.text >= 0 || timing.reasoning >= 0 || timing.tool >= 0 {
		t.Fatal("heartbeat or partial event counted as model progress")
	}
	_, _ = timing.Write([]byte("cret\"}}]}\r\n\r\n"))
	if timing.text < 0 || timing.reasoning >= 0 || timing.tool >= 0 {
		t.Fatal("missed fragmented text event")
	}
	child, cancel := context.WithCancel(ctx)
	cancel()
	if logging.ChatCancellation(child) != "operation_canceled" {
		t.Fatal("operation mistaken for caller cancellation")
	}
}

func TestChatTimingEffortAllowlist(t *testing.T) {
	for data, want := range map[string]string{
		`{"reasoning_effort":"auto"}`:                  "auto",
		`{"reasoning":{"effort":"low"}}`:               "low",
		`{"response":{"reasoning":{"effort":"high"}}}`: "high",
		`{"reasoning_effort":"private-details"}`:       "unknown",
		`{"response":{"output_text":"high"}}`:          "unknown",
	} {
		if got := chatEffort([]byte(data)); got != want {
			t.Fatalf("effort=%q, want %q", got, want)
		}
	}
	ctx := logging.WithChatStreamStart(t.Context(), time.Now())
	if !logging.ChatClientStream(ctx) {
		t.Fatal("missing client SSE marker")
	}
	_, timing := startChatHTTP(ctx, true)
	_, _ = timing.Write([]byte("data: {\"type\":\"response.created\",\"response\":{\"reasoning\":{\"effort\":\"high\"}}}\n\n"))
	if timing.echo != "high" || timing.text >= 0 || timing.reasoning >= 0 {
		t.Fatal("effort alone counted as output")
	}
}

func TestChatTerminalBeforeTransportEOF(t *testing.T) {
	old := log.StandardLogger().ReplaceHooks(make(log.LevelHooks))
	hook := logtest.NewGlobal()
	defer log.StandardLogger().ReplaceHooks(old)
	for _, frame := range []string{"[DONE]", `{"type":"message_stop"}`, `{"type":"response.completed"}`} {
		parent, cancelRequest := context.WithCancel(t.Context())
		ctx, tm := startChatHTTP(logging.WithChatStart(parent, time.Now()), true)
		child, closeOperation := context.WithCancel(ctx)
		_, _ = tm.Write([]byte(": ping\n\ndata: " + frame + "\n"))
		if tm.terminal != -1 {
			t.Fatal("incomplete frame counted")
		}
		_, _ = tm.Write([]byte("\n"))
		closeOperation()
		tm.finish(child)
		if tm.complete != -1 || tm.terminal < 0 || !strings.Contains(hook.LastEntry().Message, "cancel_source=operation_closed_after_terminal") {
			t.Fatal(hook.LastEntry().Message)
		}
		cancelRequest()
		tm.finish(child)
		if !strings.Contains(hook.LastEntry().Message, "cancel_source=request_canceled") {
			t.Fatal("lost caller cancellation")
		}
	}
}
