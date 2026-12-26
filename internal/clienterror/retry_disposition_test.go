package clienterror

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"testing"
)

func TestHTTP2PeerProtocolError(t *testing.T) {
	const msg = "stream error: stream ID 13; PROTOCOL_ERROR; received from peer"
	post := &url.Error{Op: "Post", URL: "https://example.test/v1/responses", Err: errors.New(msg)}
	for _, err := range []error{post, errors.New(post.Error()), errors.New(msg)} {
		if got := ClassifyRetryDisposition(0, err); got != RetryDispositionTransient {
			t.Errorf("%v: got %v, want transient", err, got)
		}
	}
	for _, err := range []error{errors.New("PROTOCOL_ERROR"), errors.New(msg + " (local)"),
		errors.New("stream error: stream ID x; PROTOCOL_ERROR; received from peer"),
		errors.Join(context.Canceled, post), errors.Join(context.DeadlineExceeded, post),
		dispositionError{status: 400, msg: msg}, dispositionError{status: 401, msg: msg}} {
		if IsTransientFailure(0, err) {
			t.Errorf("unexpected transient: %v", err)
		}
	}
}

type bodyQuotaError struct {
	status int
	msg    string
	body   string
}

func (e bodyQuotaError) Error() string        { return e.msg }
func (e bodyQuotaError) StatusCode() int      { return e.status }
func (e bodyQuotaError) ResponseBody() []byte { return []byte(e.body) }

type dispositionError struct {
	status int
	msg    string
}

func (e dispositionError) Error() string {
	if e.msg == "" {
		return http.StatusText(e.status)
	}
	return e.msg
}

func (e dispositionError) StatusCode() int { return e.status }

type markerError struct {
	msg    string
	status int
	kind   string
}

func (e markerError) Error() string { return e.msg }
func (e markerError) StatusCode() int {
	if e.status != 0 {
		return e.status
	}
	return http.StatusBadGateway
}
func (e markerError) IsSchedulerReject() bool    { return e.kind == "scheduler" }
func (e markerError) IsRequestStop() bool        { return e.kind == "stop" }
func (e markerError) IsRequestTerminated() bool  { return e.kind == "terminated" }
func (e markerError) IsInferenceAdmission() bool { return e.kind == "admission" }
func (e markerError) IsTerminalAuth() bool       { return e.kind == "auth" }
func (e markerError) IsStreamTruncated() bool    { return e.kind == "truncated" }
func (e markerError) IsCredentialDisabled() bool { return e.kind == "disabled" }

func TestRetryDispositionTable(t *testing.T) {
	tests := []struct {
		name   string
		status int
		err    error
		want   RetryDisposition
	}{
		{name: "404 empty", status: http.StatusNotFound, err: errors.New(""), want: RetryDispositionTransient},
		{name: "404 plain", status: http.StatusNotFound, err: errors.New("not found"), want: RetryDispositionTransient},
		{name: "408", status: http.StatusRequestTimeout, err: errors.New("timeout"), want: RetryDispositionTransient},
		{name: "500", status: http.StatusInternalServerError, err: errors.New("internal"), want: RetryDispositionTransient},
		{name: "502", status: http.StatusBadGateway, err: errors.New("bad gateway"), want: RetryDispositionTransient},
		{name: "503", status: http.StatusServiceUnavailable, err: errors.New("unavailable"), want: RetryDispositionTransient},
		{name: "504", status: http.StatusGatewayTimeout, err: errors.New("gateway timeout"), want: RetryDispositionTransient},
		{name: "520", status: 520, err: errors.New("cloudflare"), want: RetryDispositionTransient},
		{name: "526", status: 526, err: errors.New("cloudflare"), want: RetryDispositionTransient},
		{name: "eof", err: io.EOF, want: RetryDispositionTransient},
		{name: "unexpected eof text", err: errors.New("read tcp 10.0.0.1:443: unexpected EOF"), want: RetryDispositionTransient},
		{name: "connection reset", err: errors.New("connection reset by peer"), want: RetryDispositionTransient},
		{name: "plain 429", status: http.StatusTooManyRequests, err: errors.New("slow down"), want: RetryDispositionTransient},
		{name: "quota 429", status: http.StatusTooManyRequests, err: errors.New(`{"error":{"code":"insufficient_quota","message":"no credits"}}`), want: RetryDispositionTerminal},
		{name: "quota 429 body", status: http.StatusTooManyRequests, err: bodyQuotaError{status: http.StatusTooManyRequests, msg: "upstream 429", body: `{"error":{"code":"quota_exceeded","message":"quota exceeded"}}`}, want: RetryDispositionTerminal},
		{name: "quota exhausted text", status: http.StatusTooManyRequests, err: errors.New("quota exhausted"), want: RetryDispositionTerminal},
		{name: "insufficient_quota on 400", status: http.StatusBadRequest, err: errors.New(`{"error":{"type":"insufficient_quota"}}`), want: RetryDispositionTerminal},
		{name: "400 invalid", status: http.StatusBadRequest, err: errors.New("invalid prompt"), want: RetryDispositionTerminal},
		{name: "thinking signature invalid", status: http.StatusBadRequest, err: errors.New(`{"error":{"type":"invalid_request_error","code":"thinking_signature_invalid","message":"The encrypted content could not be verified."}}`), want: RetryDispositionTerminal},
		{name: "thinking signature invalid with capacity wording", status: http.StatusBadRequest, err: errors.New(`{"error":{"type":"invalid_request_error","code":"thinking_signature_invalid","message":"The encrypted content could not be verified. The server is busy."}}`), want: RetryDispositionTerminal},
		{name: "invalid encrypted content code", status: http.StatusBadGateway, err: errors.New(`{"error":{"code":"invalid_encrypted_content","message":"Retry without the invalid encrypted items."}}`), want: RetryDispositionTerminal},
		{name: "thinking signature code on 429 remains rate limited", status: http.StatusTooManyRequests, err: errors.New(`{"error":{"code":"thinking_signature_invalid","message":"The encrypted content could not be verified."}}`), want: RetryDispositionTransient},
		{name: "401", status: http.StatusUnauthorized, err: errors.New("nope"), want: RetryDispositionTerminal},
		{name: "402", status: http.StatusPaymentRequired, err: errors.New("payment required"), want: RetryDispositionTerminal},
		{name: "permanent 403", status: http.StatusForbidden, err: errors.New("invalid api key"), want: RetryDispositionTerminal},
		{name: "invalid_grant", status: http.StatusBadRequest, err: errors.New("invalid_grant"), want: RetryDispositionTerminal},
		{name: "generic 403", status: http.StatusForbidden, err: errors.New("forbidden"), want: RetryDispositionUnknown},
		{name: "cancel", err: context.Canceled, want: RetryDispositionTerminal},
		{name: "deadline", err: context.DeadlineExceeded, want: RetryDispositionTerminal},
		{name: "disabled marker", err: markerError{kind: "disabled", msg: "off"}, want: RetryDispositionTerminal},
		{name: "disabled text", err: errors.New("credential disabled"), want: RetryDispositionTerminal},
		{name: "admission", err: markerError{kind: "admission", msg: "inference admission unavailable or restricted", status: http.StatusServiceUnavailable}, want: RetryDispositionTerminal},
		{name: "scheduler reject", err: markerError{kind: "scheduler", msg: "rejected", status: http.StatusBadGateway}, want: RetryDispositionTerminal},
		{name: "request stop", err: markerError{kind: "stop", msg: "stop"}, want: RetryDispositionTerminal},
		{name: "request terminated", err: markerError{kind: "terminated", msg: "request terminated by plugin"}, want: RetryDispositionTerminal},
		{name: "terminal auth", err: markerError{kind: "auth", msg: "invalid api key", status: http.StatusUnauthorized}, want: RetryDispositionTerminal},
		{name: "stream truncated", err: markerError{kind: "truncated", msg: "unexpected EOF"}, want: RetryDispositionTerminal},
		{name: "nil", want: RetryDispositionUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ClassifyRetryDisposition(tt.status, tt.err)
			if got != tt.want {
				t.Fatalf("ClassifyRetryDisposition(%d) = %v, want %v", tt.status, got, tt.want)
			}
			if got == RetryDispositionTransient && IsTerminalFailure(tt.status, tt.err) {
				t.Fatal("transient disposition also reported terminal")
			}
			if got == RetryDispositionTerminal && IsTransientFailure(tt.status, tt.err) {
				t.Fatal("terminal disposition also reported transient")
			}
			if IsTransientFailure(tt.status, tt.err) != (tt.want == RetryDispositionTransient) {
				t.Fatalf("IsTransientFailure = %t", IsTransientFailure(tt.status, tt.err))
			}
			if IsTerminalFailure(tt.status, tt.err) != (tt.want == RetryDispositionTerminal) {
				t.Fatalf("IsTerminalFailure = %t", IsTerminalFailure(tt.status, tt.err))
			}
		})
	}
}

func TestPlain429ConsumesTransientAndQuota429DoesNot(t *testing.T) {
	plain := dispositionError{status: http.StatusTooManyRequests, msg: "too many requests"}
	quota := dispositionError{status: http.StatusTooManyRequests, msg: `{"error":{"code":"insufficient_quota"}}`}
	if !IsTransientFailure(plain.status, plain) || IsTerminalFailure(plain.status, plain) {
		t.Fatal("plain 429 must be transient")
	}
	if !IsTerminalFailure(quota.status, quota) || IsTransientFailure(quota.status, quota) {
		t.Fatal("quota 429 must be terminal")
	}
}
