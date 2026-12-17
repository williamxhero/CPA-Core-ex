// Package chatstream provides plugin-side inference progress tracking.
// Core selects the transport and idle policy. The plugin applies that
// policy to one send, leaving admission, recovery and budgets to Core.
package chatstream

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/chataggregate"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

type Protocol string

const (
	Chat      Protocol = "chat-completions"
	Responses Protocol = "responses"
	Messages  Protocol = "messages"
)

type accumulator interface {
	Add([]byte) (bool, error)
	Done() bool
	Result() ([]byte, error)
}

type Bridge interface {
	Do(context.Context, pluginapi.HTTPRequest) (pluginapi.HTTPResponse, error)
	DoStream(context.Context, pluginapi.HTTPRequest) (int, http.Header, string, error)
	StreamRead(string) ([]byte, string, bool, error)
	StreamClose(string) error
}

// Prepare preserves the explicit model list contract used by older hosts.
func Prepare(body []byte, models []string, model, source string, protocol Protocol) ([]byte, bool) {
	if !slices.Contains(models, model) {
		return body, false
	}
	return prepareCompatible(body, source, protocol)
}

func prepareCompatible(body []byte, source string, protocol Protocol) ([]byte, bool) {
	if source != "openai" && source != "openai.chat_completions" && !(protocol == Responses && source == "openai-response") {
		return body, false
	}
	if (protocol != Chat && protocol != Responses && protocol != Messages) || !compatible(body, protocol) {
		return body, false
	}
	doc := ojson.NewDoc(body)
	if err := doc.Set("stream", true); err != nil {
		return body, false
	}
	if protocol == Chat {
		if err := doc.Set("stream_options.include_usage", true); err != nil {
			return body, false
		}
	}
	return doc.Bytes(), true
}

// Compatible also checks the caller's original body before protocol conversion.
func Compatible(body []byte) bool { return compatible(body, Chat) }
func compatible(body []byte, protocol Protocol) bool {
	doc := ojson.NewDoc(body)
	for _, key := range []string{"audio", "modalities", "prediction", "logprobs", "top_logprobs", "web_search_options", "background", "stream_options", "store", "functions", "function_call", "include", "previous_response_id", "conversation", "service_tier_override"} {
		if doc.Get(key).Exists() {
			return false
		}
	}
	if doc.Get("stream").Bool() {
		return false
	}
	// Hosted tools and non-function extensions may perform side effects or
	// require output types the selected protocol cannot preserve.
	for _, tool := range doc.Get("tools").Array() {
		if protocol == Messages && !tool.Get("type").Exists() && tool.Get("name").String() != "" && tool.Get("input_schema").IsObject() {
			continue
		}
		if tool.Get("type").String() != "function" {
			return false
		}
	}
	return true
}

type selectionKey struct{}

// WithSelection annotates the local bridge callback only.
func WithSelection(ctx context.Context, models []string, model string, aggregate bool) context.Context {
	reason := "incompatible"
	if aggregate {
		reason = "allowlisted"
	} else if !slices.Contains(models, model) {
		reason = "model_unverified"
	}
	return context.WithValue(ctx, selectionKey{}, reason)
}

func Selection(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	reason, _ := ctx.Value(selectionKey{}).(string)
	return reason
}

// Guard covers the original start and all subsequent reads as a single
// sliding window. A stale timer must never close a renewed attempt.
type Guard struct {
	mu               sync.Mutex
	until            time.Time
	interval         time.Duration
	timer            *time.Timer
	stopped, expired bool
	close            func()
	closed           chan struct{}
}

func NewGuard(start time.Time, interval time.Duration, closeStream func()) *Guard {
	g := &Guard{until: start.Add(interval), interval: interval, close: closeStream, closed: make(chan struct{})}
	g.mu.Lock()
	g.timer = time.AfterFunc(time.Until(g.until), g.check)
	g.mu.Unlock()
	return g
}
func (g *Guard) check() {
	g.mu.Lock()
	if g.stopped || g.expired {
		g.mu.Unlock()
		return
	}
	if d := time.Until(g.until); d > 0 {
		g.timer.Reset(d)
		g.mu.Unlock()
		return
	}
	g.expired = true
	g.mu.Unlock()
	defer close(g.closed)
	g.close()
}
func (g *Guard) Progress() {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	if !g.stopped && !g.expired && now.Before(g.until) {
		g.until = now.Add(g.interval)
	}
}
func (g *Guard) Expired() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.expired || (!g.stopped && !time.Now().Before(g.until))
}
func (g *Guard) Stop() {
	g.mu.Lock()
	g.stopped = true
	g.timer.Stop()
	expired := g.expired
	g.mu.Unlock()
	if expired {
		<-g.closed
	}
}

// Decoder preserves SSE framing across arbitrary HTTP chunk boundaries.
// Callers cap the entire wire stream before passing bytes to Feed.
type Decoder struct {
	line, data   []byte
	lastSequence int64
	haveSequence bool
}

func (d *Decoder) Feed(chunk []byte, eof bool, consume func([]byte) error) error {
	for len(chunk) > 0 {
		i := bytes.IndexByte(chunk, '\n')
		if i < 0 {
			d.line = append(d.line, chunk...)
			break
		}
		d.line = append(d.line, chunk[:i]...)
		chunk = chunk[i+1:]
		if err := d.endLine(consume); err != nil {
			return err
		}
	}
	if eof {
		if len(d.line) > 0 {
			if err := d.endLine(consume); err != nil {
				return err
			}
		}
		return d.endLine(consume)
	}
	return nil
}
func (d *Decoder) endLine(consume func([]byte) error) error {
	line := bytes.TrimSuffix(d.line, []byte("\r"))
	d.line = d.line[:0]
	if bytes.HasPrefix(line, []byte("data:")) {
		if len(d.data) > 0 {
			d.data = append(d.data, '\n')
		}
		d.data = append(d.data, bytes.TrimPrefix(line[5:], []byte(" "))...)
	}
	if len(line) != 0 || len(d.data) == 0 {
		return nil
	}
	data := bytes.TrimSpace(d.data)
	d.data = d.data[:0]
	if len(data) == 0 {
		return nil
	}
	if n := ojson.GetBytesNoCopy(data, "sequence_number"); n.Type == ojson.Number {
		if d.haveSequence && n.Int() <= d.lastSequence {
			return nil
		}
		d.haveSequence = true
		d.lastSequence = n.Int()
	}
	return consume(data)
}

var ErrIdle = errors.New("no inference progress within request-timeout")
var ErrWire = errors.New("upstream stream read failed")

// Observe runs before the downstream converter, which may suppress reasoning.
func (d *Decoder) Observe(chunk []byte, eof bool, protocol Protocol, guard *Guard) {
	_ = d.Feed(chunk, eof, func(data []byte) error {
		if (protocol == Messages && chataggregate.MessagesProgressKind(data) != "") || (protocol != Messages && chataggregate.Progress(protocol == Responses, data)) {
			guard.Progress()
		}
		return nil
	})
}

// Execute returns one native upstream response. Once DoStream starts, there
// is no implicit second send, even if the server ignores the stream flag.
func Execute(ctx context.Context, b Bridge, req pluginapi.HTTPRequest, aggregate bool, protocol Protocol, interval time.Duration, limit int64) (pluginapi.HTTPResponse, error) {
	if !aggregate {
		return b.Do(ctx, req)
	}
	req.Headers = req.Headers.Clone()
	if req.Headers == nil {
		req.Headers = make(http.Header)
	}
	req.Headers.Set("Accept", "text/event-stream")
	start := time.Now()
	if deadline, ok := ctx.Deadline(); ok {
		start = deadline.Add(-interval)
	}
	status, h, id, err := b.DoStream(ctx, req)
	if err != nil {
		return pluginapi.HTTPResponse{}, err
	}
	if id == "" {
		return pluginapi.HTTPResponse{}, ErrWire
	}
	var once sync.Once
	release := func() { once.Do(func() { _ = b.StreamClose(id) }) }
	defer release()
	guard := NewGuard(start, interval, release)
	defer guard.Stop()
	resp := pluginapi.HTTPResponse{StatusCode: status, Headers: h.Clone()}
	if resp.Headers == nil {
		resp.Headers = make(http.Header)
	}
	isJSON := strings.Contains(strings.ToLower(h.Get("Content-Type")), "application/json")
	var collector accumulator
	if protocol == Messages {
		collector = chataggregate.NewMessages(limit)
	} else {
		collector = chataggregate.New(protocol == Responses, limit)
	}
	var decoder Decoder
	var total int64
	for {
		chunk, msg, eof, readErr := b.StreamRead(id)
		if guard.Expired() {
			return resp, ErrIdle
		}
		if readErr != nil || msg != "" {
			return resp, ErrWire
		}
		total += int64(len(chunk))
		if total > limit {
			return resp, chataggregate.ErrTooLarge
		}
		if status >= 400 || isJSON {
			resp.Body = append(resp.Body, chunk...)
			if eof {
				return resp, nil
			}
			continue
		}
		err = decoder.Feed(chunk, eof, func(data []byte) error {
			if collector.Done() {
				return nil
			}
			progress, addErr := collector.Add(data)
			if progress {
				guard.Progress()
			}
			return addErr
		})
		if err != nil {
			var up *chataggregate.UpstreamError
			if errors.As(err, &up) {
				resp.StatusCode = streamStatus(up.Data)
				resp.Body = up.Data
				if raw := ojson.GetBytesNoCopy(up.Data, "response.error"); raw.IsObject() {
					doc := ojson.NewDocString("{}")
					if e := doc.SetRaw("error", raw.Raw); e == nil {
						resp.Body = doc.Bytes()
					}
				}
				return resp, nil
			}
			return resp, err
		}
		if collector.Done() || eof {
			break
		}
	}
	resp.Body, err = collector.Result()
	if err != nil {
		return resp, err
	}
	resp.Headers.Set("Content-Type", "application/json")
	for _, key := range []string{"Content-Length", "Content-Encoding", "Transfer-Encoding", "Trailer", "ETag", "Content-MD5"} {
		resp.Headers.Del(key)
	}
	return resp, nil
}

// StreamStatus maps an in-band error to the corresponding upstream status.
func StreamStatus(data []byte) int { return streamStatus(data) }

func streamStatus(data []byte) int {
	for _, k := range []string{"status_code", "error.status_code", "response.error.status_code", "error.status", "status"} {
		if code := ojson.GetBytesNoCopy(data, k).Int(); code >= 400 && code <= 599 {
			return int(code)
		}
	}
	for _, k := range []string{"error.code", "response.error.code", "code", "error.type", "response.error.type"} {
		switch ojson.GetBytesNoCopy(data, k).String() {
		case "rate_limit_exceeded", "rate_limit_error", "insufficient_quota", "usage_limit_reached":
			return 429
		case "invalid_request_error", "invalid_request", "context_length_exceeded", "content_policy_violation":
			return 400
		case "invalid_api_key", "authentication_error":
			return 401
		case "permission_denied", "permission_error":
			return 403
		case "model_not_found":
			return 404
		}
	}
	return 502
}

// LocalFailure distinguishes invalid or over-budget wire responses from
// interrupted, potentially recoverable attempts.
func LocalFailure(err error) bool {
	return errors.Is(err, chataggregate.ErrTooLarge) || errors.Is(err, chataggregate.ErrInvalid) && !errors.Is(err, io.ErrUnexpectedEOF)
}
