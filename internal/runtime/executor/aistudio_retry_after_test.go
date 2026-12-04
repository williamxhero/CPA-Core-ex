package executor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/wsrelay"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestAIStudioForwardsPositiveTransientRetryAfter(t *testing.T) {
	two := 2 * time.Second
	body := `{"error":{"message":"unavailable"}}`
	geminiReq := cliproxyexecutor.Request{
		Model:   "gemini-3.1-pro-preview",
		Payload: []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`),
	}
	geminiOpts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatGemini}

	t.Run("non-stream 503", func(t *testing.T) {
		exec, auth := serveAIStudioRetry(t, func(wsrelay.Message) []wsrelay.Message {
			return []wsrelay.Message{aistudioRetryHTTPResp(http.StatusServiceUnavailable, "2", body)}
		})
		_, err := exec.Execute(context.Background(), auth, geminiReq, geminiOpts)
		requireRetryAfter(t, err, &two)
	})

	t.Run("stream 503", func(t *testing.T) {
		exec, auth := serveAIStudioRetry(t, func(wsrelay.Message) []wsrelay.Message {
			return []wsrelay.Message{aistudioRetryHTTPResp(http.StatusServiceUnavailable, "2", body)}
		})
		_, err := exec.ExecuteStream(context.Background(), auth, geminiReq, geminiOpts)
		requireRetryAfter(t, err, &two)
	})

	t.Run("in-stream http response 503", func(t *testing.T) {
		exec, auth := serveAIStudioRetry(t, func(wsrelay.Message) []wsrelay.Message {
			return []wsrelay.Message{
				{
					Type: wsrelay.MessageTypeStreamStart,
					Payload: map[string]any{
						"status":  float64(http.StatusOK),
						"headers": map[string]any{"Content-Type": "text/event-stream"},
					},
				},
				aistudioRetryHTTPResp(http.StatusServiceUnavailable, "2", body),
			}
		})
		result, err := exec.ExecuteStream(context.Background(), auth, geminiReq, geminiOpts)
		if err != nil {
			t.Fatalf("ExecuteStream() error = %v", err)
		}
		requireRetryAfter(t, aistudioStreamErr(t, result), &two)
	})

	t.Run("count 503", func(t *testing.T) {
		exec, auth := serveAIStudioRetry(t, func(wsrelay.Message) []wsrelay.Message {
			return []wsrelay.Message{aistudioRetryHTTPResp(http.StatusServiceUnavailable, "2", body)}
		})
		_, err := exec.CountTokens(context.Background(), auth, geminiReq, geminiOpts)
		requireRetryAfter(t, err, &two)
	})

	t.Run("502 without header", func(t *testing.T) {
		exec, auth := serveAIStudioRetry(t, func(wsrelay.Message) []wsrelay.Message {
			return []wsrelay.Message{aistudioRetryHTTPResp(http.StatusBadGateway, "", `{"error":{"message":"bad gateway"}}`)}
		})
		_, err := exec.Execute(context.Background(), auth, geminiReq, geminiOpts)
		requireRetryAfter(t, err, nil)
	})

	t.Run("429 unchanged", func(t *testing.T) {
		exec, auth := serveAIStudioRetry(t, func(wsrelay.Message) []wsrelay.Message {
			return []wsrelay.Message{aistudioRetryHTTPResp(http.StatusTooManyRequests, "2", `{"error":{"message":"rate limited"}}`)}
		})
		_, err := exec.Execute(context.Background(), auth, geminiReq, geminiOpts)
		requireRetryAfter(t, err, nil)
		if err == nil || !statusCodeIs(err, http.StatusTooManyRequests) {
			t.Fatalf("status error = %v, want 429", err)
		}
	})
}

func serveAIStudioRetry(t *testing.T, handle func(wsrelay.Message) []wsrelay.Message) (*AIStudioExecutor, *cliproxyauth.Auth) {
	t.Helper()
	authID := "aistudio-retry-" + strings.NewReplacer("/", "-", " ", "-").Replace(t.Name())
	connected := make(chan struct{})
	relay := wsrelay.NewManager(wsrelay.Options{
		ProviderFactory: func(*http.Request) (string, error) { return authID, nil },
		OnConnected:     func(string) { close(connected) },
	})
	server := httptest.NewServer(relay.Handler())
	t.Cleanup(func() {
		server.Close()
		if errStop := relay.Stop(context.Background()); errStop != nil {
			t.Errorf("relay stop error = %v", errStop)
		}
	})
	conn, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+relay.Path(), nil)
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	t.Cleanup(func() { _ = conn.Close() })
	select {
	case <-connected:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for relay connection")
	}
	go func() {
		for {
			var msg wsrelay.Message
			if errRead := conn.ReadJSON(&msg); errRead != nil {
				return
			}
			for _, response := range handle(msg) {
				response.ID = msg.ID
				if errWrite := conn.WriteJSON(response); errWrite != nil {
					return
				}
			}
		}
	}()
	return NewAIStudioExecutor(&config.Config{}, "aistudio", relay), &cliproxyauth.Auth{ID: authID, Provider: "aistudio"}
}

func aistudioRetryHTTPResp(status int, retryAfter, body string) wsrelay.Message {
	headers := map[string]any{"Content-Type": "application/json"}
	if retryAfter != "" {
		headers["Retry-After"] = retryAfter
	}
	return wsrelay.Message{
		Type: wsrelay.MessageTypeHTTPResp,
		Payload: map[string]any{
			"status":  float64(status),
			"headers": headers,
			"body":    body,
		},
	}
}

func aistudioStreamErr(t *testing.T, result *cliproxyexecutor.StreamResult) error {
	t.Helper()
	if result == nil {
		t.Fatal("stream result is nil")
	}
	timeout := time.After(2 * time.Second)
	for {
		select {
		case chunk, ok := <-result.Chunks:
			if !ok {
				t.Fatal("stream ended without an error")
			}
			if chunk.Err != nil {
				return chunk.Err
			}
		case <-timeout:
			t.Fatal("timed out waiting for stream error")
		}
	}
}

func statusCodeIs(err error, want int) bool {
	status, ok := err.(interface{ StatusCode() int })
	return ok && status.StatusCode() == want
}
