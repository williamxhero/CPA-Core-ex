package executor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestOpenAICompatRetryAfter(t *testing.T) {
	now := time.Date(2026, time.September, 3, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name    string
		status  int
		headers http.Header
		body    string
		want    *time.Duration
	}{
		{
			name:    "delta seconds header",
			status:  http.StatusTooManyRequests,
			headers: http.Header{"Retry-After": {"17"}},
			want:    durationPointer(17 * time.Second),
		},
		{
			name:    "http date header",
			status:  http.StatusTooManyRequests,
			headers: http.Header{"Retry-After": {now.Add(23 * time.Second).Format(http.TimeFormat)}},
			want:    durationPointer(23 * time.Second),
		},
		{
			name:   "explicit TPM code fallback",
			status: http.StatusTooManyRequests,
			body:   `{"error":{"code":"ModelAccountTpmRateLimitExceeded","message":"TPM limit exceeded"}}`,
			want:   durationPointer(time.Minute),
		},
		{
			name:   "TPM message fallback",
			status: http.StatusTooManyRequests,
			body:   `{"error":{"message":"TPM (Tokens Per Minute) limit of this model is exceeded"}}`,
			want:   durationPointer(time.Minute),
		},
		{
			name:    "provider header wins over fallback",
			status:  http.StatusTooManyRequests,
			headers: http.Header{"Retry-After": {"5"}},
			body:    `{"error":{"code":"ModelAccountTpmRateLimitExceeded"}}`,
			want:    durationPointer(5 * time.Second),
		},
		{
			name:   "generic 429 has no invented deadline",
			status: http.StatusTooManyRequests,
			body:   `{"error":{"code":"rate_limit"}}`,
		},
		{
			name:    "transient 503 forwards positive retry-after",
			status:  http.StatusServiceUnavailable,
			headers: http.Header{"Retry-After": {"2"}},
			want:    durationPointer(2 * time.Second),
		},
		{
			name:   "transient 502 without header stays nil",
			status: http.StatusBadGateway,
		},
		{
			name:    "transient http-date uses the same parser",
			status:  http.StatusServiceUnavailable,
			headers: http.Header{"Retry-After": {now.Add(2 * time.Second).Format(http.TimeFormat)}},
			want:    durationPointer(2 * time.Second),
		},
		{
			name:    "429 zero seconds stays an explicit zero",
			status:  http.StatusTooManyRequests,
			headers: http.Header{"Retry-After": {"0"}},
			want:    durationPointer(0),
		},
		{
			name:    "transient zero seconds stays an explicit zero",
			status:  http.StatusServiceUnavailable,
			headers: http.Header{"Retry-After": {"0"}},
			want:    durationPointer(0),
		},
		{
			name:    "negative retry-after is discarded",
			status:  http.StatusBadGateway,
			headers: http.Header{"Retry-After": {"-5"}},
		},
		{
			name:    "retry-after in exponent form is discarded",
			status:  http.StatusServiceUnavailable,
			headers: http.Header{"Retry-After": {"1e2"}},
		},
		{
			name:    "retry-after outside duration range is discarded",
			status:  http.StatusServiceUnavailable,
			headers: http.Header{"Retry-After": {"9223372037"}},
		},
		{
			name:    "duplicate retry-after fields are discarded",
			status:  http.StatusServiceUnavailable,
			headers: http.Header{"Retry-After": {"5", "20"}},
		},
		{
			name:   "transient status does not invent the TPM fallback",
			status: http.StatusServiceUnavailable,
			body:   `{"error":{"code":"ModelAccountTpmRateLimitExceeded","message":"TPM limit exceeded"}}`,
		},
		{
			name:    "status outside the transient set ignores the header",
			status:  http.StatusBadRequest,
			headers: http.Header{"Retry-After": {"2"}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := openAICompatRetryAfter(test.status, test.headers, []byte(test.body), now)
			if test.want == nil {
				if got != nil {
					t.Fatalf("retry-after = %v, want nil", *got)
				}
				return
			}
			if got == nil || *got != *test.want {
				t.Fatalf("retry-after = %v, want %v", got, *test.want)
			}
		})
	}

	for _, status := range []int{
		http.StatusRequestTimeout,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
		520, 521, 522, 523, 524, 525, 526,
	} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			got := openAICompatRetryAfter(status, http.Header{"Retry-After": {"2"}}, nil, now)
			if got == nil || *got != 2*time.Second {
				t.Fatalf("status %d retry-after = %v, want 2s", status, got)
			}
		})
	}
}

func TestOpenAICompatExecutorPropagatesRetryAfter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"code":"rate_limit","message":"try later"}}`))
	}))
	t.Cleanup(server.Close)

	executor := NewOpenAICompatExecutor("openai-compatibility", &config.Config{})
	auth := &cliproxyauth.Auth{Attributes: map[string]string{
		"base_url": server.URL + "/v1",
		"api_key":  "test",
	}}
	request := cliproxyexecutor.Request{
		Model:   "compatible-model",
		Payload: []byte(`{"model":"compatible-model","messages":[{"role":"user","content":"hi"}]}`),
	}
	tests := []struct {
		name   string
		invoke func() error
	}{
		{
			name: "nonstream",
			invoke: func() error {
				_, errExecute := executor.Execute(context.Background(), auth, request, cliproxyexecutor.Options{
					SourceFormat: sdktranslator.FromString("openai"),
				})
				return errExecute
			},
		},
		{
			name: "stream bootstrap",
			invoke: func() error {
				_, errExecute := executor.ExecuteStream(context.Background(), auth, request, cliproxyexecutor.Options{
					SourceFormat: sdktranslator.FromString("openai"),
					Stream:       true,
				})
				return errExecute
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			errExecute := test.invoke()
			if errExecute == nil {
				t.Fatal("expected rate-limit error")
			}
			retryable, ok := errExecute.(interface{ RetryAfter() *time.Duration })
			if !ok || retryable.RetryAfter() == nil || *retryable.RetryAfter() != 7*time.Second {
				t.Fatalf("retry-after = %v, want 7s", retryable)
			}
		})
	}
}

func TestOpenAICompatExecutorPropagatesTransientRetryAfter(t *testing.T) {
	tests := []struct {
		name   string
		status int
		header string
		want   *time.Duration
	}{
		{name: "503 with retry-after", status: http.StatusServiceUnavailable, header: "2", want: durationPointer(2 * time.Second)},
		{name: "502 without header", status: http.StatusBadGateway},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if test.header != "" {
					w.Header().Set("Retry-After", test.header)
				}
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(`{"error":{"message":"upstream unavailable"}}`))
			}))
			t.Cleanup(server.Close)

			executor := NewOpenAICompatExecutor("openai-compatibility", &config.Config{})
			auth := &cliproxyauth.Auth{Attributes: map[string]string{
				"base_url": server.URL + "/v1",
				"api_key":  "test",
			}}
			request := cliproxyexecutor.Request{
				Model:   "compatible-model",
				Payload: []byte(`{"model":"compatible-model","messages":[{"role":"user","content":"hi"}]}`),
			}
			for _, invoke := range []struct {
				name string
				call func() error
			}{
				{name: "nonstream", call: func() error {
					_, errExecute := executor.Execute(context.Background(), auth, request, cliproxyexecutor.Options{
						SourceFormat: sdktranslator.FromString("openai"),
					})
					return errExecute
				}},
				{name: "stream bootstrap", call: func() error {
					_, errExecute := executor.ExecuteStream(context.Background(), auth, request, cliproxyexecutor.Options{
						SourceFormat: sdktranslator.FromString("openai"),
						Stream:       true,
					})
					return errExecute
				}},
			} {
				t.Run(invoke.name, func(t *testing.T) {
					errExecute := invoke.call()
					if errExecute == nil {
						t.Fatal("expected upstream error")
					}
					retryable, ok := errExecute.(interface{ RetryAfter() *time.Duration })
					if !ok {
						t.Fatalf("error %T does not expose RetryAfter", errExecute)
					}
					got := retryable.RetryAfter()
					if test.want == nil {
						if got != nil {
							t.Fatalf("retry-after = %v, want nil", *got)
						}
						return
					}
					if got == nil || *got != *test.want {
						t.Fatalf("retry-after = %v, want %v", got, *test.want)
					}
				})
			}
		})
	}
}

func durationPointer(value time.Duration) *time.Duration {
	return &value
}
