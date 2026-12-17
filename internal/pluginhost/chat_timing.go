package pluginhost

import (
	"bytes"
	"context"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chataggregate"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chatstream"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// Offsets are relative to bridge entry. Missing phases stay at -1. Trace
// hooks can run concurrently with reads and even after a failed RoundTrip.
type chatHTTPTime struct {
	start                                                                                time.Time
	attempt, before, headers, first, nonspace, reasoning, text, tool, terminal, complete int64
	getConn, conn, wrote, firstByte                                                      atomic.Int64
	reused                                                                               atomic.Bool
	status                                                                               int
	stream                                                                               bool
	effort, echo                                                                         string
	decoder                                                                              *chatstream.Decoder
	observed                                                                             int
	streamFailed, chatFinished                                                           bool
}

func startChatHTTP(ctx context.Context, stream bool) (context.Context, *chatHTTPTime) {
	start, ok := logging.ChatStart(ctx)
	if !ok {
		return ctx, nil
	}
	now := time.Now()
	t := &chatHTTPTime{start: now, attempt: logging.NextChatAttempt(ctx), before: now.Sub(start).Milliseconds(),
		headers: -1, first: -1, nonspace: -1, reasoning: -1, text: -1, tool: -1, terminal: -1, complete: -1, stream: stream, effort: "unknown", echo: "unknown"}
	if stream {
		t.decoder = &chatstream.Decoder{}
	}
	t.getConn.Store(-1)
	t.conn.Store(-1)
	t.wrote.Store(-1)
	t.firstByte.Store(-1)
	trace := &httptrace.ClientTrace{
		GetConn: func(string) { t.getConn.CompareAndSwap(-1, t.ms()) },
		GotConn: func(info httptrace.GotConnInfo) {
			if t.conn.CompareAndSwap(-1, t.ms()) {
				t.reused.Store(info.Reused)
			}
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				t.wrote.CompareAndSwap(-1, t.ms())
			}
		},
		GotFirstResponseByte: func() { t.firstByte.CompareAndSwap(-1, t.ms()) },
	}
	return httptrace.WithClientTrace(ctx, trace), t
}

func (t *chatHTTPTime) ms() int64 { return time.Since(t.start).Milliseconds() }

func (t *chatHTTPTime) Write(p []byte) (int, error) {
	if len(p) > 0 && t.first < 0 {
		t.first = t.ms()
	}
	if t.nonspace < 0 && len(bytes.TrimSpace(p)) != 0 {
		t.nonspace = t.ms()
	}
	if t.decoder != nil {
		// Diagnostics must never change delivery, impose a wire limit, or
		// retain an unbounded line from a non-SSE endpoint.
		t.observed += len(p)
		if t.observed > 8<<20 || t.status >= 400 {
			t.decoder = nil
		} else {
			_ = t.decoder.Feed(p, false, t.observe)
		}
	}
	return len(p), nil
}

func (t *chatHTTPTime) observe(data []byte) error {
	typ := ojson.GetBytesNoCopy(data, "type").String()
	if typ == "error" || typ == "response.failed" || typ == "response.cancelled" || ojson.GetBytesNoCopy(data, "error").Type != ojson.Null {
		t.streamFailed = true
	}
	if ojson.GetBytesNoCopy(data, "choices.0.finish_reason").String() != "" {
		t.chatFinished = true
	}
	// A plugin may release an SSE response immediately on its protocol
	// terminator. Keep transport EOF independent, even for successful calls.
	if t.terminal < 0 {
		switch typ {
		case "response.completed", "response.incomplete", "response.failed", "message_stop":
			t.terminal = t.ms()
		default:
			if bytes.Equal(data, []byte("[DONE]")) {
				t.terminal = t.ms()
			}
		}
	}
	if t.echo == "unknown" {
		t.echo = chatEffort(data)
	}
	responses := ojson.GetBytesNoCopy(data, "type").Exists()
	kind := chataggregate.ProgressKind(responses, data)
	if typ == "content_block_delta" {
		kind = chataggregate.MessagesProgressKind(data)
	}
	switch kind {
	case "reasoning":
		if t.reasoning < 0 {
			t.reasoning = t.ms()
		}
	case "text":
		if t.text < 0 {
			t.text = t.ms()
		}
	case "tool":
		if t.tool < 0 {
			t.tool = t.ms()
		}
	}
	return nil
}

// Accept only known enum values. Clone the tiny matched value so the
// no-copy JSON accessor cannot retain request or response contents.
func chatEffort(data []byte) string {
	for _, path := range []string{"reasoning_effort", "reasoning.effort", "response.reasoning.effort", "response.reasoning_effort"} {
		v := ojson.GetBytesNoCopy(data, path)
		if v.Type != ojson.String {
			continue
		}
		switch value := v.String(); value {
		case "auto", "none", "minimal", "low", "medium", "high", "xhigh", "max":
			return strings.Clone(value)
		}
	}
	return "unknown"
}

func (t *chatHTTPTime) done() {
	if t.decoder != nil {
		_ = t.decoder.Feed(nil, true, t.observe)
	}
	t.complete = t.ms()
}

func (t *chatHTTPTime) finish(ctx context.Context) {
	budget, _ := coreauth.RequestBudgetSnapshotFromContext(ctx)
	clientStream := logging.ChatClientStream(ctx)
	event := "nonstream_upstream"
	if clientStream {
		event = "stream_upstream"
	}
	source := logging.ChatCancellation(ctx)
	if source == "operation_canceled" && t.terminal >= 0 {
		source = "operation_closed_after_terminal"
	}
	log.WithField("request_id", logging.GetRequestID(ctx)).Infof(
		"%s attempt=%d stream=%t client_stream=%t path_reason=%s effort=%s effort_echo=%s before_ms=%d pick_ms=%d get_conn_ms=%d conn_ms=%d reused=%t wrote_ms=%d first_byte_ms=%d headers_ms=%d first_body_ms=%d first_nonspace_ms=%d reasoning_ms=%d text_ms=%d tool_ms=%d terminal_ms=%d complete_ms=%d elapsed_ms=%d status=%d canceled=%t cancel_source=%s send_count=%d wait_ms=%d",
		event, t.attempt, t.stream, clientStream, chatPathReason(ctx), t.effort, t.echo, t.before, logging.ChatPickMilliseconds(ctx),
		t.getConn.Load(), t.conn.Load(), t.reused.Load(), t.wrote.Load(), t.firstByte.Load(), t.headers, t.first, t.nonspace,
		t.reasoning, t.text, t.tool, t.terminal, t.complete, t.ms(), t.status, ctx.Err() != nil, source, budget.Attempts, (budget.ActiveWait + budget.SameCredentialWait).Milliseconds())
}
