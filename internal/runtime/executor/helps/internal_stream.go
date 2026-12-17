package helps

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chataggregate"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chatstream"
	auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	executor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/internalstream"
)

const (
	StreamChat         = "chat-completions"
	StreamResponses    = "responses"
	StreamMessages     = "messages"
	StreamGemini       = "generateContent"
	StreamInteractions = "interactions"
	maxInternalWire    = 64 << 20
)

// InternalExchange belongs to a single real HTTP attempt. It neither selects
// credentials nor retries. The caller still owns transport and response.Close.
type InternalExchange struct {
	ctx                                                  context.Context
	protocol, reason                                     string
	aggregate, existing, native                          bool
	idle                                                 time.Duration
	reject                                               func(int, []byte) bool
	cancel                                               context.CancelFunc
	guard                                                *chatstream.Guard
	reporter                                             *UsageReporter
	start                                                time.Time
	headers, first, reasoning, text, tool, terminal, eof int64
	stopOnce                                             sync.Once
	attempt, before, nonspace                            int64
	getConn, conn, wrote, firstByte                      atomic.Int64
	reused                                               atomic.Bool
	status, eventStatus                                  int
	clientStream                                         bool
}

func InternalStreamSupported(ctx context.Context, provider string) bool {
	return internalstream.ProviderOptIn(ctx, provider)
}

// RecordOriginal communicates an adapter boundary even when the executor owns
// the entire original transport and decoder (for example a binary relay).
func RecordOriginal(ctx context.Context, a *auth.Auth, provider, endpoint, protocol, model string, existing, native bool) {
	id := ""
	if a != nil {
		id = a.ID
	}
	internalstream.Decide(ctx, internalstream.Route{Provider: provider, Endpoint: endpoint, Protocol: protocol, Model: model, Identity: id, Existing: existing, Native: native})
}

// InternalPayloadSafe leaves transport selection to user rules that read or
// write stream flags, or could change a route's model or capabilities. Never
// re-run a payload rule against the result or try to undo it afterwards.
func InternalPayloadSafe(cfg *config.Config, model, requested string) bool {
	if cfg == nil {
		return true
	}
	targets := func(path string) bool {
		root, _, _ := strings.Cut(strings.TrimSpace(path), ".")
		switch root {
		case "stream", "stream_options", "model", "tools", "functions", "function_call", "audio", "modalities", "prediction", "logprobs", "top_logprobs", "web_search_options", "background", "store", "include", "previous_response_id", "conversation", "mcp_servers", "container", "context_management", "messages", "input", "*":
			return true
		}
		return false
	}
	relevant := func(rules []config.PayloadModelRule) (applies, depends bool) {
		for _, r := range rules {
			if !matchModelPattern(r.Name, model) && !matchModelPattern(r.Name, requested) {
				continue
			}
			applies = true
			for _, paths := range [][]string{r.Exist, r.NotExist} {
				for _, path := range paths {
					if strings.HasPrefix(path, "stream") {
						return true, true
					}
				}
			}
			for _, sets := range [][]map[string]any{r.Match, r.NotMatch} {
				for _, m := range sets {
					for path := range m {
						if strings.HasPrefix(path, "stream") {
							return true, true
						}
					}
				}
			}
		}
		return
	}
	p := cfg.Payload
	for _, group := range [][]config.PayloadRule{p.Default, p.DefaultRaw, p.Override, p.OverrideRaw} {
		for _, r := range group {
			ok, dependent := relevant(r.Models)
			if dependent {
				return false
			}
			if ok {
				for key := range r.Params {
					if targets(key) {
						return false
					}
				}
			}
		}
	}
	for _, r := range p.Filter {
		ok, dependent := relevant(r.Models)
		if dependent {
			return false
		}
		if ok {
			for _, key := range r.Params {
				if targets(key) {
					return false
				}
			}
		}
	}
	for _, r := range p.Replace {
		ok, dependent := relevant(r.Models)
		if dependent {
			return false
		}
		if ok {
			for _, key := range r.Target.Paths {
				if targets(key) {
					return false
				}
			}
		}
	}
	return true
}

// PrepareGeminiExchange changes only the RPC endpoint after user payload
// rules have run. Other RPCs, alternate encodings and unknown hosts stay as-is.
func PrepareGeminiExchange(ctx context.Context, a *auth.Auth, opts executor.Options, provider, endpoint, model string, doc *ojson.Doc) (*InternalExchange, string) {
	u, err := url.Parse(endpoint)
	known := false
	if err == nil && u.Scheme == "https" {
		host := strings.ToLower(u.Hostname())
		known = host == "generativelanguage.googleapis.com" || host == "aiplatform.googleapis.com" || strings.HasSuffix(host, "-aiplatform.googleapis.com")
	}
	eligible := strings.HasSuffix(endpoint, ":generateContent") && (known || InternalStreamSupported(ctx, provider))
	x := PrepareInternalExchange(ctx, a, opts, provider, endpoint, StreamGemini, model, doc, eligible, false)
	if x.Finalize(doc) {
		endpoint = strings.TrimSuffix(endpoint, ":generateContent") + ":streamGenerateContent?alt=sse"
	}
	return x, endpoint
}

// PrepareInternalExchange must run before the final user payload barrier.
// Original and translated input are checked separately: translation can
// legitimately omit fields relevant to deciding whether a path is lossless.
func PrepareInternalExchange(ctx context.Context, a *auth.Auth, opts executor.Options, provider, endpoint, protocol, model string, doc *ojson.Doc, known, existing bool) *InternalExchange {
	id := ""
	if a != nil {
		id = a.ID
	}
	capability := "text"
	path := PayloadRequestPath(opts)
	entry := strings.HasSuffix(path, "/chat/completions") || strings.HasSuffix(path, "/responses") || strings.HasSuffix(path, "/messages") || strings.HasSuffix(path, ":generateContent")
	compatible := known && !existing && !opts.Stream && opts.Alt == "" && entry && doc != nil
	if compatible {
		compatible = internalShapeCompatible(doc, protocol)
		structured := func(d *ojson.Doc) bool {
			return d.Get("response_format").Exists() || d.Get("text.format").Exists() || d.Get("generationConfig.responseMimeType").Exists()
		}
		hasTools, hasFormat := doc.Get("tools.0").Exists(), structured(doc)
		if len(opts.OriginalRequest) > 0 {
			original := ojson.NewDoc(opts.OriginalRequest)
			compatible = compatible && internalShapeCompatible(original, protocol)
			hasTools = hasTools || original.Get("tools.0").Exists()
			hasFormat = hasFormat || structured(original)
		}
		switch {
		case hasTools && hasFormat:
			compatible = false
		case hasTools:
			capability = "tools"
		case hasFormat:
			capability = "structured"
		}
	}
	d := internalstream.Decide(ctx, internalstream.Route{
		Provider: provider, Identity: id, Endpoint: endpoint, Model: model, Protocol: protocol, Capability: capability,
		Existing: existing, Native: opts.Stream, Compatible: compatible,
	})
	x := &InternalExchange{ctx: ctx, protocol: protocol, reason: d.Reason, aggregate: compatible && d.Aggregate, existing: existing, native: opts.Stream, idle: d.Idle, reject: d.Reject,
		headers: -1, first: -1, reasoning: -1, text: -1, tool: -1, terminal: -1, eof: -1}
	if x.aggregate && protocol != StreamGemini {
		SetBoolIfDifferentDoc(doc, "stream", true)
		if protocol == StreamChat && d.IncludeUsage {
			SetBoolIfDifferentDoc(doc, "stream_options.include_usage", true)
		}
	}
	return x
}

func internalShapeCompatible(doc *ojson.Doc, protocol string) bool {
	if doc.Get("stream").Bool() || doc.Get("store").Bool() {
		return false
	}
	for _, field := range []string{"audio", "modalities", "prediction", "logprobs", "top_logprobs", "web_search_options", "background", "stream_options", "functions", "function_call", "include", "previous_response_id", "conversation", "service_tier_override", "mcp_servers", "container", "context_management", "toolConfig", "cachedContent", "generationConfig.responseModalities", "generationConfig.responseLogprobs", "generationConfig.logprobs", "generationConfig.imageConfig", "generationConfig.speechConfig"} {
		if doc.Get(field).Exists() {
			return false
		}
	}
	for _, tool := range doc.Get("tools").Array() {
		if protocol == StreamGemini {
			return false
		}
		if protocol == StreamMessages && !tool.Get("type").Exists() && tool.Get("name").String() != "" && tool.Get("input_schema").IsObject() {
			continue
		}
		if tool.Get("type").String() != "function" {
			return false
		}
	}
	for _, key := range []string{"messages", "input", "contents"} {
		for _, item := range doc.Get(key).Array() {
			if kind := item.Get("type").String(); kind != "" && kind != "message" && kind != "function_call_output" && kind != "function_call" {
				return false
			}
			for _, contentKey := range []string{"content", "parts"} {
				if !item.Get(contentKey).IsArray() {
					continue
				}
				for _, part := range item.Get(contentKey).Array() {
					if contentKey == "parts" {
						if !part.Get("text").Exists() {
							return false
						}
						continue
					}
					switch part.Get("type").String() {
					case "text", "input_text", "output_text", "tool_result", "tool_use", "thinking", "redacted_thinking":
					default:
						return false
					}
				}
			}
		}
	}
	return true
}

// Finalize checks, but never changes, the result of user payload rules.
func (x *InternalExchange) Finalize(doc *ojson.Doc) bool {
	if x.aggregate && x.protocol != StreamGemini && !doc.Get("stream").Bool() {
		x.aggregate = false
		x.reason = "payload_override"
	}
	return x.aggregate
}

// Start scopes a semantic idle guard to the upstream operation. No transport
// timeout is installed. Cancellation of the parent always wins over the guard.
func (x *InternalExchange) Start(req *http.Request, reporter *UsageReporter) *http.Request {
	x.start = time.Now()
	x.reporter = reporter
	x.attempt, x.before, x.nonspace = 1, -1, -1
	x.clientStream = x.native
	if start, ok := logging.ChatStart(x.ctx); ok {
		x.attempt = logging.NextChatAttempt(x.ctx)
		x.before = x.start.Sub(start).Milliseconds()
		x.clientStream = logging.ChatClientStream(x.ctx)
	}
	x.getConn.Store(-1)
	x.conn.Store(-1)
	x.wrote.Store(-1)
	x.firstByte.Store(-1)
	// Transport hooks can run concurrently and after an aborted round trip.
	// Chain the caller's trace and only retain the first observed milestone.
	trace := &httptrace.ClientTrace{
		GetConn: func(string) { x.getConn.CompareAndSwap(-1, x.ms()) },
		GotConn: func(info httptrace.GotConnInfo) {
			if x.conn.CompareAndSwap(-1, x.ms()) {
				x.reused.Store(info.Reused)
			}
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				x.wrote.CompareAndSwap(-1, x.ms())
			}
		},
		GotFirstResponseByte: func() { x.firstByte.CompareAndSwap(-1, x.ms()) },
	}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	if !x.aggregate && !x.existing && !x.native {
		return req
	}
	if x.aggregate && req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "text/event-stream")
	}
	if x.idle <= 0 {
		return req
	}
	child, cancel := context.WithCancel(req.Context())
	x.cancel = cancel
	x.guard = chatstream.NewGuard(x.start, x.idle, cancel)
	return req.WithContext(child)
}
func (x *InternalExchange) Track(client *http.Client, reporter *UsageReporter) *http.Client {
	if x.aggregate {
		return reporter.TrackHTTPClientRoundTripOnly(client)
	}
	return reporter.TrackHTTPClient(client)
}

// Stop samples the executor's named return error before cleanup. A successful
// HTTP status must not hide a failed body, translator or protocol terminal.
func (x *InternalExchange) Stop(returned *error) {
	var err error
	if returned != nil {
		err = *returned
	}
	x.finish(err, err != nil)
}
func (x *InternalExchange) finish(err error, failed bool) {
	x.stopOnce.Do(func() {
		if x.guard != nil {
			x.guard.Stop()
		}
		if x.cancel != nil {
			x.cancel()
		}
		if x.start.IsZero() {
			return
		}
		source := logging.ChatCancellation(x.ctx)
		outcome := "success"
		switch {
		case source != "none":
			outcome = "canceled"
		case x.guard != nil && x.guard.Expired():
			source = "semantic_idle"
			outcome = "timeout"
		case failed || x.status >= 400 || x.eventStatus != 0:
			outcome = "failure"
		}
		resultStatus := x.eventStatus
		var coded interface{ StatusCode() int }
		if errors.As(err, &coded) && coded.StatusCode() > 0 {
			resultStatus = coded.StatusCode()
		}
		if resultStatus == 0 {
			if outcome == "timeout" {
				resultStatus = 504
			} else if outcome == "success" || x.status >= 400 {
				resultStatus = x.status
			}
		}
		budget, _ := auth.RequestBudgetSnapshotFromContext(x.ctx)
		LogWithRequestID(x.ctx).Infof("internal_stream protocol=%s attempt=%d client_stream=%t stream=%t aggregate=%t existing=%t path_reason=%s before_ms=%d pick_ms=%d get_conn_ms=%d conn_ms=%d reused=%t wrote_ms=%d first_byte_ms=%d headers_ms=%d first_body_ms=%d first_nonspace_ms=%d reasoning_ms=%d text_ms=%d tool_ms=%d terminal_ms=%d eof_ms=%d elapsed_ms=%d status=%d result=%s result_status=%d canceled=%t cancel_source=%s send_count=%d wait_ms=%d",
			x.protocol, x.attempt, x.clientStream, x.native || x.aggregate || x.existing, x.aggregate, x.existing, x.reason, x.before, logging.ChatPickMilliseconds(x.ctx), x.getConn.Load(), x.conn.Load(), x.reused.Load(), x.wrote.Load(), x.firstByte.Load(), x.headers, x.first, x.nonspace, x.reasoning, x.text, x.tool, x.terminal, x.eof, x.ms(), x.status, outcome, resultStatus, source != "none", source, budget.Attempts, (budget.ActiveWait + budget.SameCredentialWait).Milliseconds())
	})
}
func (x *InternalExchange) ms() int64 { return time.Since(x.start).Milliseconds() }

type internalStreamFailure struct {
	cause  error
	status int
	stop   bool
}

func (e internalStreamFailure) Error() string       { return e.cause.Error() }
func (e internalStreamFailure) Unwrap() error       { return e.cause }
func (e internalStreamFailure) StatusCode() int     { return e.status }
func (e internalStreamFailure) IsRequestStop() bool { return e.stop }

type internalEventFailure struct {
	internalStreamFailure
	body       []byte
	retryAfter *time.Duration
}

func (e internalEventFailure) ResponseBody() []byte       { return e.body }
func (e internalEventFailure) RetryAfter() *time.Duration { return e.retryAfter }
func (e internalEventFailure) IsCredentialScoped() bool {
	return clienterror.Classify(e.status, string(e.body)) == clienterror.FailureQuotaExhausted
}
func eventFailure(up *chataggregate.UpstreamError, h http.Header) error {
	status := chatstream.StreamStatus(up.Data)
	for _, path := range []string{"error.code", "response.error.code"} {
		if code := ojson.GetBytesNoCopy(up.Data, path); code.Type == ojson.Number && code.Int() >= 400 && code.Int() <= 599 {
			status = int(code.Int())
			break
		}
	}
	e := internalEventFailure{internalStreamFailure: internalStreamFailure{up, status, false}}
	// Retain only the structured error for classification, never a partially
	// generated response, and never infer a retry deadline from the SSE body.
	for _, path := range []string{"error", "response.error"} {
		if detail := ojson.GetBytesNoCopy(up.Data, path); detail.IsObject() {
			doc := ojson.NewDocString("{}")
			if doc.SetRaw("error", detail.Raw) == nil {
				e.body = doc.Bytes()
			}
			break
		}
	}
	now := time.Now()
	if deadline := clienterror.RetryAfterDeadline(h, now); deadline.After(now) {
		wait := deadline.Sub(now)
		e.retryAfter = &wait
	}
	return e
}

func (x *InternalExchange) Check(err error) error {
	if x.ctx.Err() != nil {
		return x.ctx.Err()
	}
	if x.guard != nil && x.guard.Expired() {
		return internalStreamFailure{chatstream.ErrIdle, 504, false}
	}
	if chatstream.LocalFailure(err) {
		return internalStreamFailure{err, 502, true}
	}
	if errors.Is(err, chataggregate.ErrTruncated) {
		return internalStreamFailure{err, 502, false}
	}
	return err
}
func (x *InternalExchange) Headers(resp *http.Response, err error) error {
	if resp != nil {
		x.headers = x.ms()
		x.status = resp.StatusCode
	}
	return x.Check(err)
}
func (x *InternalExchange) Reject(status int, body []byte) {
	if x.aggregate && status >= 400 && status < 500 && x.Check(nil) == nil {
		x.reject(status, body)
	}
}

type internalCollector interface {
	Add([]byte) (bool, error)
	Done() bool
	Result() ([]byte, error)
}

func (x *InternalExchange) progress(kind string) {
	if kind == "" {
		return
	}
	if x.guard != nil {
		x.guard.Progress()
	}
	if x.reporter != nil {
		x.reporter.MarkFirstResponseByte()
	}
	switch kind {
	case "reasoning":
		if x.reasoning < 0 {
			x.reasoning = x.ms()
		}
	case "text":
		if x.text < 0 {
			x.text = x.ms()
		}
	case "tool":
		if x.tool < 0 {
			x.tool = x.ms()
		}
	}
}
func (x *InternalExchange) observe(data []byte) {
	if x.eventStatus == 0 {
		typ := ojson.GetBytesNoCopy(data, "type").String()
		if typ == "error" || typ == "response.failed" || typ == "response.cancelled" || ojson.GetBytesNoCopy(data, "error").IsObject() {
			x.eventStatus = chatstream.StreamStatus(data)
		}
	}
	switch x.protocol {
	case StreamInteractions:
		switch ojson.GetBytesNoCopy(data, "event_type").String() {
		case "step.delta", "content.delta":
			for _, f := range []struct{ path, kind string }{{"delta.text", "text"}, {"delta.content.text", "reasoning"}, {"delta.arguments", "tool"}} {
				if v := ojson.GetBytesNoCopy(data, f.path); v.Type == ojson.String && strings.TrimSpace(v.String()) != "" {
					x.progress(f.kind)
				}
			}
		case "interaction.completed", "interaction.complete", "interaction.failed", "error":
			x.terminal = x.ms()
		}
	case StreamMessages:
		x.progress(chataggregate.MessagesProgressKind(data))
		if ojson.GetBytesNoCopy(data, "type").String() == "message_stop" {
			x.terminal = x.ms()
		}
	case StreamGemini:
		x.progress(geminiProgress(data))
		if ojson.GetBytesNoCopy(data, "candidates.0.finishReason").String() != "" {
			x.terminal = x.ms()
		}
	default:
		x.progress(chataggregate.ProgressKind(x.protocol == StreamResponses, data))
		switch ojson.GetBytesNoCopy(data, "type").String() {
		case "response.completed", "response.incomplete", "response.failed", "response.done":
			x.terminal = x.ms()
		}
		if bytes.Equal(data, []byte("[DONE]")) {
			x.terminal = x.ms()
		}
	}
}

// Write observes only the size and arrival of bytes. It cannot buffer or
// change either native JSON or SSE.
func (x *InternalExchange) Write(p []byte) (int, error) {
	if len(p) > 0 && x.first < 0 {
		x.first = x.ms()
	}
	if x.nonspace < 0 && len(bytes.TrimSpace(p)) > 0 {
		x.nonspace = x.ms()
	}
	return len(p), nil
}

// Read returns native JSON for new aggregate routes, or unmodified SSE for
// executors that already have their own translator, signature and usage logic.
func (x *InternalExchange) Read(r io.Reader, h http.Header) ([]byte, error) {
	if !x.aggregate && !x.existing {
		body, err := io.ReadAll(io.TeeReader(r, x))
		if err == nil {
			x.eof = x.ms()
		}
		return body, err
	}
	if strings.Contains(strings.ToLower(h.Get("Content-Type")), "application/json") && x.aggregate {
		raw, err := io.ReadAll(io.TeeReader(io.LimitReader(r, maxInternalWire+1), x))
		if len(raw) > maxInternalWire {
			return nil, x.Check(chataggregate.ErrTooLarge)
		}
		if err == nil {
			x.eof = x.ms()
			if len(bytes.TrimSpace(raw)) == 0 {
				err = chataggregate.ErrTruncated
			} else if !ojson.ValidBytes(raw) {
				err = chataggregate.ErrInvalid
			}
		}
		return raw, x.Check(err)
	}
	var collector internalCollector
	if x.aggregate {
		switch x.protocol {
		case StreamMessages:
			collector = chataggregate.NewMessages(maxInternalWire)
		case StreamGemini:
			collector = newGeminiCollector()
		default:
			collector = chataggregate.New(x.protocol == StreamResponses, maxInternalWire)
		}
	}
	var raw bytes.Buffer
	var decoder chatstream.Decoder
	pending := 0
	consume := func(data []byte) error {
		pending = 0
		if collector != nil && collector.Done() {
			return nil
		}
		x.observe(data)
		if collector != nil {
			_, err := collector.Add(data)
			return err
		}
		return nil
	}
	buf := make([]byte, 32<<10)
	total := 0
	for {
		n, readErr := r.Read(buf)
		if err := x.Check(nil); err != nil {
			return nil, err
		}
		total += n
		if x.aggregate && total > maxInternalWire {
			return nil, x.Check(chataggregate.ErrTooLarge)
		}
		_, _ = x.Write(buf[:n])
		if x.existing {
			raw.Write(buf[:n])
			pending += n
			if pending > maxInternalWire {
				decoder = chatstream.Decoder{}
				pending = n
			}
		}
		eof := readErr == io.EOF
		if eof {
			x.eof = x.ms()
		}
		if err := decoder.Feed(buf[:n], eof, consume); err != nil {
			var up *chataggregate.UpstreamError
			if errors.As(err, &up) {
				return nil, eventFailure(up, h)
			}
			return nil, x.Check(err)
		}
		if collector != nil && collector.Done() || x.existing && x.terminal >= 0 || eof {
			break
		}
		if readErr != nil {
			return raw.Bytes(), x.Check(readErr)
		}
	}
	if collector == nil {
		return raw.Bytes(), x.Check(nil)
	}
	data, err := collector.Result()
	if err = x.Check(err); err != nil {
		return nil, err
	}
	h.Set("Content-Type", "application/json")
	for _, key := range []string{"Content-Length", "Content-Encoding", "Transfer-Encoding", "Trailer", "ETag", "Content-MD5"} {
		h.Del(key)
	}
	return data, nil
}
