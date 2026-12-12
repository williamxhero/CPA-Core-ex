package clienterror

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// RetryAfterDeadline parses a single HTTP Retry-After response field.
// A zero time indicates an absent, malformed, or unrepresentable value.
func RetryAfterDeadline(headers http.Header, now time.Time) time.Time {
	var raw string
	var count int
	for name, values := range headers {
		if !strings.EqualFold(name, "Retry-After") {
			continue
		}
		count += len(values)
		if count > 1 {
			return time.Time{}
		}
		if len(values) == 1 {
			raw = strings.TrimSpace(values[0])
		}
	}
	if raw == "" {
		return time.Time{}
	}
	if strings.IndexFunc(raw, func(c rune) bool { return c < '0' || c > '9' }) < 0 {
		seconds, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || seconds > uint64(math.MaxInt64/int64(time.Second)) {
			return time.Time{}
		}
		return now.Add(time.Duration(seconds) * time.Second)
	}
	date, err := http.ParseTime(raw)
	if err != nil || !now.Add(date.Sub(now)).Equal(date) {
		return time.Time{}
	}
	return date
}
