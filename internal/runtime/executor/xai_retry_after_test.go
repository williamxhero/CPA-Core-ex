package executor

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestXAIForwardsPositiveTransientRetryAfter(t *testing.T) {
	two := 2 * time.Second
	freeBody := `{"code":"subscription:free-usage-exhausted","error":"You've used all the included free usage for model grok-4 for now."}`

	t.Run("execute 503", func(t *testing.T) {
		err := xaiRetryExecute(t, http.StatusServiceUnavailable, "2", `{"error":{"message":"unavailable"}}`, false)
		requireRetryAfter(t, err, &two)
	})
	t.Run("stream 503", func(t *testing.T) {
		err := xaiRetryExecute(t, http.StatusServiceUnavailable, "2", `{"error":{"message":"unavailable"}}`, true)
		requireRetryAfter(t, err, &two)
	})
	t.Run("502 without header", func(t *testing.T) {
		err := xaiRetryExecute(t, http.StatusBadGateway, "", `{"error":{"message":"bad gateway"}}`, false)
		requireRetryAfter(t, err, nil)
	})
	t.Run("plain 429 ignores header", func(t *testing.T) {
		err := xaiRetryExecute(t, http.StatusTooManyRequests, "2", `{"code":"rate_limit","error":"too many requests"}`, false)
		requireRetryAfter(t, err, nil)
	})
	t.Run("free-tier 429 stays 24h", func(t *testing.T) {
		day := 24 * time.Hour
		err := xaiRetryExecute(t, http.StatusTooManyRequests, "2", freeBody, false)
		requireRetryAfter(t, err, &day)
	})

	t.Run("handshake 503", func(t *testing.T) {
		err := xaiRetryHandshake(t, http.StatusServiceUnavailable, "2", `{"error":{"message":"unavailable"}}`)
		requireRetryAfter(t, err, &two)
	})
	t.Run("handshake 502 without header", func(t *testing.T) {
		err := xaiRetryHandshake(t, http.StatusBadGateway, "", `{"error":{"message":"bad gateway"}}`)
		requireRetryAfter(t, err, nil)
	})
	t.Run("handshake plain 429 ignores header", func(t *testing.T) {
		err := xaiRetryHandshake(t, http.StatusTooManyRequests, "2", `{"error":{"message":"too many requests"}}`)
		requireRetryAfter(t, err, nil)
	})
	t.Run("handshake free-tier 429 stays 24h", func(t *testing.T) {
		day := 24 * time.Hour
		err := xaiRetryHandshake(t, http.StatusTooManyRequests, "2", freeBody)
		requireRetryAfter(t, err, &day)
	})
}

func xaiRetryExecute(t *testing.T, status int, retryAfter, body string, stream bool) error {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)

	exec := NewXAIExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{
		Provider:   "xai",
		Attributes: map[string]string{"base_url": server.URL},
		Metadata:   map[string]any{"access_token": "xai-token"},
	}
	req := cliproxyexecutor.Request{
		Model:   "grok-4",
		Payload: []byte(`{"model":"grok-4","input":"hello"}`),
	}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse}
	if stream {
		_, err := exec.ExecuteStream(context.Background(), auth, req, opts)
		return err
	}
	_, err := exec.Execute(context.Background(), auth, req, opts)
	return err
}

func xaiRetryHandshake(t *testing.T, status int, retryAfter, body string) error {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)

	exec := NewXAIWebsocketsExecutor(&config.Config{})
	auth := &cliproxyauth.Auth{
		ID:       "xai-retry-after",
		Provider: "xai",
		Attributes: map[string]string{
			"base_url":   server.URL,
			"websockets": "true",
		},
		Metadata: map[string]any{"access_token": "xai-token"},
	}
	_, err := exec.ExecuteStream(context.Background(), auth, cliproxyexecutor.Request{
		Model:   "grok-4",
		Payload: []byte(`{"model":"grok-4","input":"hello"}`),
	}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse})
	return err
}
