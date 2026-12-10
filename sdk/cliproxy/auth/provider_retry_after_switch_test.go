package auth

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

type retryAfterSwitchSend struct {
	authID string
	at     time.Time
}

// runRetryAfterSwitchStream sends one Responses stream. Credentials whose ID
// starts with "fail-" emit response.created and then a mid-stream overload
// 502 carrying hint; any other credential completes.
func runRetryAfterSwitchStream(t *testing.T, name string, authIDs []string, hint time.Duration, threshold int, timeout time.Duration) ([]retryAfterSwitchSend, error) {
	t.Helper()
	model := "retry-after-switch-" + name
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 6, MinRetryInterval: 3, RetryAfterSwitchThreshold: threshold}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	cfg.Routing.ProviderScheduling.MaxActiveWait = "3s"
	manager.SetConfig(cfg)
	manager.ApplyRetrySettings(-1, 3*time.Second, 0)
	for _, id := range authIDs {
		if _, err := manager.Register(context.Background(), &Auth{ID: id, Provider: "codex", Status: StatusActive, Attributes: map[string]string{"api_key": id}}); err != nil {
			t.Fatalf("Register(%s): %v", id, err)
		}
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}

	var mu sync.Mutex
	var sends []retryAfterSwitchSend
	manager.RegisterExecutor(&customStreamMockExecutor{
		identifier: "codex",
		streamFn: func(ctx context.Context, a *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			if err := cliproxyexecutor.MarkBusinessUpstreamAttempt(ctx); err != nil {
				return nil, err
			}
			mu.Lock()
			sends = append(sends, retryAfterSwitchSend{authID: a.ID, at: time.Now()})
			mu.Unlock()
			chunks := make(chan cliproxyexecutor.StreamChunk, 4)
			if strings.HasPrefix(a.ID, "fail-") {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.created","sequence_number":0,"response":{"id":"r1"}}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Err: newIssue8789Upstream502(hint)}
			} else {
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.output_text.delta","sequence_number":1,"delta":"OK"}` + "\n\n")}
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.completed","sequence_number":2,"response":{"id":"r2","status":"completed"}}` + "\n\n")}
			}
			close(chunks)
			return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	body := `{"model":"` + model + `","input":"hi","stream":true}`
	stream, err := manager.ExecuteStream(ctx, []string{"codex"}, cliproxyexecutor.Request{Model: model, Payload: []byte(body)},
		cliproxyexecutor.Options{Stream: true, SourceFormat: sdktranslator.FormatOpenAIResponse, OriginalRequest: []byte(body),
			Metadata: map[string]any{cliproxyexecutor.RequestPathMetadataKey: "/v1/responses"}})
	if err == nil {
		_, err = drainProviderRetryStream(t, stream)
	}
	mu.Lock()
	defer mu.Unlock()
	return append([]retryAfterSwitchSend(nil), sends...), err
}

func TestRetryAfterOverThresholdSwitchesToOtherCredentialImmediately(t *testing.T) {
	start := time.Now()
	sends, err := runRetryAfterSwitchStream(t, "over", []string{"fail-a-over", "ok-b-over"}, 366*time.Second, 30, 10*time.Second)
	if err != nil {
		t.Fatalf("stream error = %v (sends=%v)", err, sends)
	}
	if len(sends) != 2 || sends[0].authID != "fail-a-over" || sends[1].authID != "ok-b-over" {
		t.Fatalf("sends = %v, want fail-a-over then ok-b-over", sends)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("switch took %v, want immediate", elapsed)
	}
}

func TestRetryAfterOverThresholdSoleCredentialStillWaits(t *testing.T) {
	sends, _ := runRetryAfterSwitchStream(t, "sole", []string{"fail-a-sole"}, 2*time.Second, 1, 5*time.Second)
	if len(sends) < 2 {
		t.Fatalf("sends = %v, want a same-credential retry after Retry-After", sends)
	}
	if gap := sends[1].at.Sub(sends[0].at); gap < 1500*time.Millisecond {
		t.Fatalf("same-credential retry after %v, want about the 2s Retry-After", gap)
	}
}

func TestRetryAfterAtOrBelowThresholdKeepsSameCredential(t *testing.T) {
	sends, _ := runRetryAfterSwitchStream(t, "below", []string{"fail-a-below", "ok-b-below"}, 2*time.Second, 30, 5*time.Second)
	if len(sends) < 2 || sends[1].authID != "fail-a-below" {
		t.Fatalf("sends = %v, want a same-credential retry before switching", sends)
	}
	if gap := sends[1].at.Sub(sends[0].at); gap < 1500*time.Millisecond {
		t.Fatalf("same-credential retry after %v, want about the 2s Retry-After", gap)
	}
}

func TestRetryAfterSwitchThresholdZeroDisablesSwitch(t *testing.T) {
	sends, _ := runRetryAfterSwitchStream(t, "off", []string{"fail-a-off", "ok-b-off"}, 366*time.Second, 0, 2*time.Second)
	for _, send := range sends {
		if send.authID == "ok-b-off" {
			t.Fatalf("sends = %v, want no switch while the threshold is disabled", sends)
		}
	}
}
