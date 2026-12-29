package clienterror

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"
)

// RetryDisposition is the only retry classification for one upstream failure.
// Transient failures may consume same-provider retries and outer sweeps.
// Terminal failures do not: the credential is finished for this request.
// Unknown failures are neither; callers must not treat them as transient.
type RetryDisposition int

const (
	RetryDispositionUnknown RetryDisposition = iota
	RetryDispositionTransient
	RetryDispositionTerminal
)

// ClassifyRetryDisposition reports whether status and err are transient,
// terminal for this request, or unknown. status may be 0 when only err
// carries the code.
func ClassifyRetryDisposition(status int, err error) RetryDisposition {
	if err == nil && status == 0 {
		return RetryDispositionUnknown
	}
	if isClientContextStop(err) {
		return RetryDispositionTerminal
	}
	if isTypedTerminalFailure(err) {
		return RetryDispositionTerminal
	}
	if quota, ok := errors.AsType[interface {
		error
		IsQuotaExhausted() bool
	}](err); ok && quota.IsQuotaExhausted() {
		return RetryDispositionTerminal
	}
	if status == 0 && err != nil {
		status = HTTPStatusFromError(err)
	}
	// An explicit encrypted-reasoning validation failure is terminal even if
	// the same error envelope also contains generic capacity wording. A 429
	// remains authoritative as an upstream rate-limit response.
	if status != http.StatusTooManyRequests && (IsThinkingSignatureInvalid(err) || IsContextValidationFailed(err)) {
		return RetryDispositionTerminal
	}
	text := failureText(err)
	lower := strings.ToLower(text)
	if isCredentialDisabledText(lower) || strings.Contains(lower, "invalid_grant") {
		return RetryDispositionTerminal
	}
	if isQuotaExhausted(lower) || IsExplicitBalanceExhaustion(text) {
		return RetryDispositionTerminal
	}
	switch status {
	case http.StatusUnauthorized, http.StatusPaymentRequired:
		return RetryDispositionTerminal
	case http.StatusForbidden:
		if isPermanentAuthText(lower) {
			return RetryDispositionTerminal
		}
	}
	switch Classify(status, text) {
	case FailureQuotaExhausted, FailureRequestInvalid, FailurePermanentAuth:
		return RetryDispositionTerminal
	case FailureClientCanceled:
		if status == StatusClientClosedRequest && IsUpstreamHTTPResponse(err) {
			return RetryDispositionTransient
		}
		return RetryDispositionTerminal
	case FailureTransientUpstream:
		return RetryDispositionTransient
	}
	if isTransientHTTPStatus(status) || status == http.StatusTooManyRequests {
		return RetryDispositionTransient
	}
	if isPreHTTPTransportFailure(status, err) {
		return RetryDispositionTransient
	}
	return RetryDispositionUnknown
}

// IsTransientFailure reports a failure that may consume same-provider retries
// and outer transient sweeps.
func IsTransientFailure(status int, err error) bool {
	return ClassifyRetryDisposition(status, err) == RetryDispositionTransient
}

// IsTerminalFailure reports a failure that ends retries for this request's
// credential: it does not consume same-provider retries and does not open
// another sweep by itself.
func IsTerminalFailure(status int, err error) bool {
	return ClassifyRetryDisposition(status, err) == RetryDispositionTerminal
}

func isClientContextStop(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func failureText(err error) string {
	if err == nil {
		return ""
	}
	text := err.Error()
	type responseBodyProvider interface {
		ResponseBody() []byte
	}
	var body responseBodyProvider
	if errors.As(err, &body) && body != nil && len(body.ResponseBody()) > 0 {
		raw := strings.TrimSpace(string(body.ResponseBody()))
		if raw != "" && !strings.Contains(text, raw) {
			if text == "" {
				text = raw
			} else {
				text = text + "\n" + raw
			}
		}
	}
	return text
}

func isTransientHTTPStatus(status int) bool {
	switch status {
	case http.StatusNotFound,
		http.StatusRequestTimeout,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		// 404 is treated as transient: paid upstreams often return an empty-body
		// 404 during brief network/gateway flaps, so same-credential retries may
		// recover before rotating to another API key.
		return true
	default:
		return status >= 520 && status <= 526
	}
}

func isTypedTerminalFailure(err error) bool {
	if err == nil {
		return false
	}
	var stop interface{ IsRequestStop() bool }
	if errors.As(err, &stop) && stop != nil && stop.IsRequestStop() {
		return true
	}
	var rejected interface{ IsSchedulerReject() bool }
	if errors.As(err, &rejected) && rejected != nil && rejected.IsSchedulerReject() {
		return true
	}
	var terminated interface{ IsRequestTerminated() bool }
	if errors.As(err, &terminated) && terminated != nil && terminated.IsRequestTerminated() {
		return true
	}
	var admission interface{ IsInferenceAdmission() bool }
	if errors.As(err, &admission) && admission != nil && admission.IsInferenceAdmission() {
		return true
	}
	var authn interface{ IsTerminalAuth() bool }
	if errors.As(err, &authn) && authn != nil && authn.IsTerminalAuth() {
		return true
	}
	var truncated interface{ IsStreamTruncated() bool }
	if errors.As(err, &truncated) && truncated != nil && truncated.IsStreamTruncated() {
		return true
	}
	var disabled interface{ IsCredentialDisabled() bool }
	if errors.As(err, &disabled) && disabled != nil && disabled.IsCredentialDisabled() {
		return true
	}
	return false
}

func isCredentialDisabledText(lower string) bool {
	return strings.Contains(lower, "credential disabled") ||
		strings.Contains(lower, "manually disabled") ||
		strings.Contains(lower, "auth_disabled") ||
		strings.Contains(lower, "auth disabled")
}

// net/http uses an internal HTTP/2 StreamError. Match its complete peer
// diagnostic, including when a transport plugin flattens a url.Error.
var http2PeerProtocolError = regexp.MustCompile(`(?i)(^|: )stream error: stream ID [1-9][0-9]*; PROTOCOL_ERROR; received from peer$`)

// IsHTTP2PeerProtocolError matches a peer reset. Callers must separately
// check for an HTTP response and enforce replay safety.
func IsHTTP2PeerProtocolError(message string) bool {
	return http2PeerProtocolError.MatchString(strings.TrimSpace(message))
}

func isPreHTTPTransportFailure(status int, err error) bool {
	if err == nil || status != 0 {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || IsHTTP2PeerProtocolError(err.Error()) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) && dnsErr != nil {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr != nil {
		return true
	}
	lower := strings.ToLower(err.Error())
	for _, phrase := range []string{"eof", "connection reset", "connection refused", "broken pipe"} {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}
