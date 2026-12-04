package executor

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestKimiForwardsPositiveTransientRetryAfter(t *testing.T) {
	two := 2 * time.Second
	paths := []struct {
		name string
		run  func(context.Context, *KimiExecutor, *cliproxyauth.Auth) error
	}{
		{name: "chat", run: kimiRetryChat},
		{name: "chat stream", run: kimiRetryChatStream},
		{name: "responses", run: kimiRetryResponses},
		{name: "responses stream", run: kimiRetryResponsesStream},
	}

	t.Run("503", func(t *testing.T) {
		for _, path := range paths {
			t.Run(path.name, func(t *testing.T) {
				err := path.run(kimiRetryContext(http.StatusServiceUnavailable, "2", `{"error":{"message":"unavailable"}}`), NewKimiExecutor(&config.Config{}), kimiRetryAuth())
				requireRetryAfter(t, err, &two)
			})
		}
	})

	t.Run("502 without header", func(t *testing.T) {
		for _, path := range paths {
			t.Run(path.name, func(t *testing.T) {
				err := path.run(kimiRetryContext(http.StatusBadGateway, "", `{"error":{"message":"bad gateway"}}`), NewKimiExecutor(&config.Config{}), kimiRetryAuth())
				requireRetryAfter(t, err, nil)
			})
		}
	})

	t.Run("429 unchanged", func(t *testing.T) {
		for _, path := range paths {
			t.Run(path.name, func(t *testing.T) {
				err := path.run(kimiRetryContext(http.StatusTooManyRequests, "2", `{"error":{"message":"rate limited"}}`), NewKimiExecutor(&config.Config{}), kimiRetryAuth())
				requireRetryAfter(t, err, nil)
				if !statusCodeIs(err, http.StatusTooManyRequests) {
					t.Fatalf("status error = %v, want 429", err)
				}
			})
		}
	})
}

func kimiRetryAuth() *cliproxyauth.Auth {
	return &cliproxyauth.Auth{
		Provider: "kimi",
		Metadata: map[string]any{"access_token": "test-kimi-key"},
	}
}

func kimiRetryContext(status int, retryAfter, body string) context.Context {
	header := make(http.Header)
	if retryAfter != "" {
		header.Set("Retry-After", retryAfter)
	}
	return context.WithValue(context.Background(), "cliproxy.roundtripper", kimiRoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: status,
			Header:     header,
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	}))
}

func kimiRetryChat(ctx context.Context, exec *KimiExecutor, auth *cliproxyauth.Auth) error {
	_, err := exec.Execute(ctx, auth, cliproxyexecutor.Request{
		Model:   "kimi-k2.8",
		Payload: []byte(`{"model":"kimi-k2.8","messages":[{"role":"user","content":"hello"}]}`),
	}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI})
	return err
}

func kimiRetryChatStream(ctx context.Context, exec *KimiExecutor, auth *cliproxyauth.Auth) error {
	_, err := exec.ExecuteStream(ctx, auth, cliproxyexecutor.Request{
		Model:   "kimi-k2.8",
		Payload: []byte(`{"model":"kimi-k2.8","messages":[{"role":"user","content":"hello"}],"stream":true}`),
	}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI, Stream: true})
	return err
}

func kimiRetryResponses(ctx context.Context, exec *KimiExecutor, auth *cliproxyauth.Auth) error {
	_, err := exec.Execute(ctx, auth, cliproxyexecutor.Request{
		Model:   "kimi-k3",
		Payload: []byte(`{"model":"kimi-k3","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}]}`),
	}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse})
	return err
}

func kimiRetryResponsesStream(ctx context.Context, exec *KimiExecutor, auth *cliproxyauth.Auth) error {
	_, err := exec.ExecuteStream(ctx, auth, cliproxyexecutor.Request{
		Model:   "kimi-k3",
		Payload: []byte(`{"model":"kimi-k3","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}],"stream":true}`),
	}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse, Stream: true})
	return err
}
