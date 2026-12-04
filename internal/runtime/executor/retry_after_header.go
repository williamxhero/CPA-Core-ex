package executor

import (
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
)

// forwardPositiveTransientRetryAfter copies a positive Retry-After header for
// the transient statuses in helps.RetryAfterHeaderApplies. HTTP 429 is left
// to the caller so quota recovery and free-tier cooldowns stay unchanged.
func forwardPositiveTransientRetryAfter(statusCode int, headers http.Header) *time.Duration {
	if statusCode == http.StatusTooManyRequests || !helps.RetryAfterHeaderApplies(statusCode) {
		return nil
	}
	return helps.ParsePositiveRetryAfterHeader(headers, time.Now())
}

func optionalHeader(headers []http.Header) http.Header {
	if len(headers) == 0 {
		return nil
	}
	return headers[0]
}

func upstreamStatusErr(code int, msg string, headers http.Header) statusErr {
	return statusErr{
		code:       code,
		msg:        msg,
		retryAfter: forwardPositiveTransientRetryAfter(code, headers),
	}
}
