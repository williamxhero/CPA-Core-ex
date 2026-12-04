package executor

import (
	"errors"
	"testing"
	"time"
)

func requireRetryAfter(t *testing.T, err error, want *time.Duration) {
	t.Helper()
	if err == nil {
		t.Fatal("error = nil")
	}
	var retry interface{ RetryAfter() *time.Duration }
	if !errors.As(err, &retry) || retry == nil {
		t.Fatalf("error %T (%v) does not expose RetryAfter", err, err)
	}
	got := retry.RetryAfter()
	if want == nil {
		if got != nil {
			t.Fatalf("RetryAfter = %v, want nil", *got)
		}
		return
	}
	if got == nil || *got != *want {
		t.Fatalf("RetryAfter = %v, want %v", got, *want)
	}
}
