package helps

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/MoeForge/moego/regexp"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
)

var reGoogleMessageRetryDuration = regexp.MustCompile(`(?i)\b(?:after|retry\s+in)\s+(\d+(?:\.\d+)?(?:h|ms|m|s)(?:\d+(?:\.\d+)?(?:ms|m|s))*)\b`)

// DeleteJSONField removes a top-level or nested JSON field from a payload.
func DeleteJSONField(body []byte, key string) []byte {
	if key == "" || len(body) == 0 {
		return body
	}
	updated, err := util.DeleteJSONBytesIfExists(body, key)
	if err != nil {
		return body
	}
	return updated
}

// DeleteJSONFieldDoc removes a top-level or nested JSON field from doc in place.
func DeleteJSONFieldDoc(doc *ojson.Doc, key string) bool {
	if key == "" || doc == nil || doc.Len() == 0 {
		return false
	}
	return util.DeleteJSONDocIfExists(doc, key) == nil
}

// RetryAfterHeaderApplies reports whether status carries a standard Retry-After
// hint. The set is the one Codex already honours: 429, plus the transient
// statuses 408, 500, 502, 503, 504, and 520-526.
func RetryAfterHeaderApplies(statusCode int) bool {
	switch statusCode {
	case http.StatusTooManyRequests,
		http.StatusRequestTimeout,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
		520, 521, 522, 523, 524, 525, 526:
		return true
	default:
		return false
	}
}

// ParseGoogleRetryAfter extracts a positive retry delay. HTTP 429 responses
// consult structured Google RPC error details, the Retry-After header, then
// the human-readable message. Other statuses in RetryAfterHeaderApplies
// forward only a positive Retry-After header; quota body hints stay 429-only.
func ParseGoogleRetryAfter(statusCode int, headers http.Header, errorBody []byte, now time.Time) *time.Duration {
	if statusCode == http.StatusTooManyRequests {
		if delay := parseGoogleStructuredRetryDelay(errorBody, false); delay != nil {
			return delay
		}
		if delay := parsePositiveRetryAfterHeader(headers, now); delay != nil {
			return delay
		}
		return parseGoogleMessageRetryDelay(errorBody, false)
	}
	if RetryAfterHeaderApplies(statusCode) {
		return parsePositiveRetryAfterHeader(headers, now)
	}
	return nil
}

// ParseAntigravityRecovery trusts only one HTTP Retry-After field or typed
// RetryInfo. The later valid time wins.
func ParseAntigravityRecovery(headers http.Header, body []byte, now time.Time) (time.Time, string) {
	at := ParseStrictRetryAfter(headers, now)
	source := ""
	if !at.IsZero() {
		source = "retry_after"
	}
	for _, detail := range ojson.GetBytesNoCopy(body, "error.details").Array() {
		if detail.Get("@type").String() != "type.googleapis.com/google.rpc.RetryInfo" {
			continue
		}
		value := detail.Get("retryDelay")
		if value.Type != ojson.String {
			continue
		}
		raw := value.String()
		seconds, ok := strings.CutSuffix(raw, "s")
		whole, fraction, dotted := strings.Cut(seconds, ".")
		if !ok || !decimalRetryDigits(whole) || (dotted && (!decimalRetryDigits(fraction) || len(fraction) > 9)) {
			continue
		}
		n, err := strconv.ParseUint(whole, 10, 64)
		if err != nil || n > 315576000000 {
			continue
		}
		duration, err := time.ParseDuration(raw)
		if err != nil {
			duration = time.Duration(math.MaxInt64)
		}
		if candidate := now.Add(duration); candidate.After(at) {
			at, source = candidate, "retry_info"
		}
	}
	return at, source
}

// ParseStrictRetryAfter accepts a single unsigned delta or HTTP date.
func ParseStrictRetryAfter(headers http.Header, now time.Time) time.Time {
	values := headers.Values("Retry-After")
	if len(values) != 1 {
		return time.Time{}
	}
	raw := strings.TrimSpace(values[0])
	if decimalRetryDigits(raw) {
		n, err := strconv.ParseUint(raw, 10, 64)
		if err == nil && n <= uint64(math.MaxInt64/int64(time.Second)) {
			return now.Add(time.Duration(n) * time.Second)
		}
	} else if date, err := http.ParseTime(raw); err == nil && !date.Before(now) {
		return date
	}
	return time.Time{}
}

func decimalRetryDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// ParseRetryDelay extracts the retry delay from a Google API 429 error response,
// preserving explicit zero-delay hints used by callers such as Antigravity.
func ParseRetryDelay(errorBody []byte) (*time.Duration, error) {
	if delay := parseGoogleStructuredRetryDelay(errorBody, true); delay != nil {
		return delay, nil
	}
	if delay := parseGoogleMessageRetryDelay(errorBody, true); delay != nil {
		return delay, nil
	}
	return nil, fmt.Errorf("no RetryInfo found")
}

// ParseRetryDelayWithHeaders extracts the retry delay from a Google API 429
// error response body (preserving explicit zero-delay hints used by
// Antigravity), falling back to an HTTP Retry-After header (preserving
// explicit 0-second hints) when the body carries no retry delay hint.
func ParseRetryDelayWithHeaders(headers http.Header, errorBody []byte, now time.Time) (*time.Duration, error) {
	if delay, errParse := ParseRetryDelay(errorBody); errParse == nil && delay != nil {
		return delay, nil
	}
	if delay := parseRetryAfterHeaderDuration(headers, now, true); delay != nil {
		return delay, nil
	}
	return nil, fmt.Errorf("no RetryInfo found")
}

func isValidRetryDuration(d time.Duration, allowZero bool) bool {
	if allowZero {
		return d >= 0
	}
	return d > 0
}

func parseGoogleStructuredRetryDelay(errorBody []byte, allowZero bool) *time.Duration {
	if len(errorBody) == 0 {
		return nil
	}
	details := ojson.GetBytesNoCopy(errorBody, "error.details")
	if !details.Exists() || !details.IsArray() {
		details = ojson.GetBytesNoCopy(errorBody, "0.error.details")
	}
	if !details.Exists() || !details.IsArray() {
		return nil
	}
	items := details.Array()
	for _, detail := range items {
		if detail.Get("@type").String() != "type.googleapis.com/google.rpc.RetryInfo" {
			continue
		}
		retryDelay := strings.TrimSpace(detail.Get("retryDelay").String())
		if retryDelay == "" {
			continue
		}
		duration, errParse := time.ParseDuration(strings.ToLower(retryDelay))
		if errParse == nil && isValidRetryDuration(duration, allowZero) {
			return &duration
		}
	}
	for _, detail := range items {
		if detail.Get("@type").String() != "type.googleapis.com/google.rpc.ErrorInfo" {
			continue
		}
		quotaResetDelay := strings.TrimSpace(detail.Get("metadata.quotaResetDelay").String())
		if quotaResetDelay == "" {
			continue
		}
		duration, errParse := time.ParseDuration(strings.ToLower(quotaResetDelay))
		if errParse == nil && isValidRetryDuration(duration, allowZero) {
			return &duration
		}
	}
	return nil
}

// ParsePositiveRetryAfterHeader parses one positive Retry-After delay.
// Zero, negative, past dates, and malformed values return nil. A
// delta-seconds value that does not fit in a duration clamps to the
// maximum duration.
func ParsePositiveRetryAfterHeader(headers http.Header, now time.Time) *time.Duration {
	return parsePositiveRetryAfterHeader(headers, now)
}

func parsePositiveRetryAfterHeader(headers http.Header, now time.Time) *time.Duration {
	return parseRetryAfterHeaderDuration(headers, now, false)
}

func parseRetryAfterHeaderDuration(headers http.Header, now time.Time, allowZeroSeconds bool) *time.Duration {
	if headers == nil {
		return nil
	}
	raw := strings.TrimSpace(headers.Get("Retry-After"))
	if raw == "" {
		for key, values := range headers {
			if strings.EqualFold(key, "Retry-After") && len(values) > 0 {
				raw = strings.TrimSpace(values[0])
				break
			}
		}
	}
	if raw == "" {
		return nil
	}
	if seconds, errParse := strconv.ParseInt(raw, 10, 64); errParse == nil {
		if seconds < 0 || (!allowZeroSeconds && seconds == 0) {
			return nil
		}
		if seconds > int64(math.MaxInt64)/int64(time.Second) {
			delay := time.Duration(math.MaxInt64)
			return &delay
		}
		delay := time.Duration(seconds) * time.Second
		return &delay
	}
	if deadline, errParse := http.ParseTime(raw); errParse == nil {
		delay := deadline.Sub(now)
		if delay > 0 {
			return &delay
		}
	}
	return nil
}

func parseGoogleMessageRetryDelay(errorBody []byte, allowZero bool) *time.Duration {
	if len(errorBody) == 0 {
		return nil
	}
	message := strings.TrimSpace(ojson.GetBytesNoCopy(errorBody, "error.message").String())
	if message == "" {
		message = strings.TrimSpace(ojson.GetBytesNoCopy(errorBody, "0.error.message").String())
	}
	if message == "" {
		return nil
	}
	for _, matches := range reGoogleMessageRetryDuration.FindAllStringSubmatch(message, -1) {
		if len(matches) < 2 || matches[1] == "" {
			continue
		}
		duration, errParse := time.ParseDuration(strings.ToLower(matches[1]))
		if errParse == nil && isValidRetryDuration(duration, allowZero) {
			return &duration
		}
	}
	return nil
}
