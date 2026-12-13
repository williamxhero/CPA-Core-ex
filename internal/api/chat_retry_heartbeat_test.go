package api

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
)

func TestChatRetryHeartbeat(t *testing.T) {
	const reasoning = `{"type":"response.reasoning_summary_text.delta","delta":"thinking"}`
	const textDelta = `{"type":"response.output_text.delta","delta":"partial"}`
	const hosted = `{"model":"gpt-6.2-sol","stream":true,"tools":[{"type":"web_search"}],"messages":[{"role":"user","content":"hello"}]}`
	for _, tc := range []struct {
		name, delta, request string
		retries, failures    int
		wantSends            int32
		wantFinish, wantText string
	}{
		{"usage_only", "", persistentPilotChat, -1, 1, 2, "stop", "recovered"},
		{"reasoning_delta", reasoning, persistentPilotChat, -1, 1, 2, "stop", "recovered"},
		{"visible_length", textDelta, persistentPilotChat, -1, 1, 1, "length", "partial"},
		{"unsafe", reasoning, hosted, -1, 1, 1, "length", ""},
		{"finite_budget", reasoning, persistentPilotChat, 1, 2, 2, "length", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sends atomic.Int32
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", tc.retries, newProviderBudgetClock(time.Now(), true), func(w http.ResponseWriter, _ *http.Request) {
				if sends.Add(1) > int32(tc.failures) {
					persistentPilotStart(w, "resp-success")
					persistentPilotSucceed(w, "recovered")
					return
				}
				persistentPilotStart(w, "resp-limit")
				if tc.delta != "" {
					fmt.Fprintf(w, "data: %s\n\n", tc.delta)
				}
				writeReasoningLimit(w)
			})
			if tc.name == "finite_budget" {
				useUniformProviderRetry(t, f, 1, 3, 0, 0)
			} else {
				useUniformProviderRetry(t, f, 6, 3, 0, tc.retries)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			w := callPersistentPilot(ctx, f, "/v1/chat/completions", tc.request)
			raw := w.Body.String()
			trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
			if w.Code != http.StatusOK || sends.Load() != tc.wantSends || ojson.Get(trace, "send_count").Int() != int64(tc.wantSends) {
				t.Fatalf("status=%d sends=%d body=%.1200s trace=%.2000s", w.Code, sends.Load(), raw, trace)
			}
			var text, finish string
			var hearts, done int
			for _, frame := range strings.Split(raw, "\n\n") {
				if frame == "" {
					continue
				}
				if done > 0 {
					t.Fatalf("frame after DONE: %q", raw)
				}
				if frame == ": cpa-retry" {
					hearts++
					continue
				}
				if frame == "data: [DONE]" {
					done++
					continue
				}
				data, ok := strings.CutPrefix(frame, "data: ")
				if !ok || !ojson.Valid(data) || ojson.Get(data, "error").Exists() {
					t.Fatalf("unexpected SSE event %q in %.1200q", frame, raw)
				}
				finish += ojson.Get(data, "choices.0.finish_reason").String()
				text += ojson.Get(data, "choices.0.delta.content").String()
				if tc.wantFinish == "stop" && ojson.Get(data, "usage.total_tokens").Int() == 116 {
					t.Fatalf("failed attempt usage leaked: %q", raw)
				}
			}
			if done != 1 || hearts != int(tc.wantSends-1) || text != tc.wantText || finish != tc.wantFinish {
				t.Fatalf("unexpected SSE stream: %.1200q", raw)
			}
		})
	}
}

func writeReasoningLimit(w http.ResponseWriter) {
	writePilotEvent(w, `{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[],"usage":{"input_tokens":100,"output_tokens":16,"output_tokens_details":{"reasoning_tokens":16},"total_tokens":116}}}`, "response.id", "resp-limit")
}

// Blocking the scheduler clock makes receipt of the first frame prove that
// the HTTP handler flushed the comment before a replacement could start.
func TestChatRetryHeartbeatCancelDuringCooldown(t *testing.T) {
	clock := newManualPersistentPilotClock()
	var sends atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, func(w http.ResponseWriter, _ *http.Request) {
		sends.Add(1)
		persistentPilotStart(w, "resp-limit")
		writeReasoningLimit(w)
	})
	useUniformProviderRetry(t, f, 6, 3, 0, -1)
	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		f.server.engine.ServeHTTP(w, r)
	}))
	defer server.Close()
	guard, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(guard)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(persistentPilotChat))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer open")
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || line != ": cpa-retry\n" {
		t.Fatalf("first frame = %q, err = %v", line, err)
	}
	select {
	case <-clock.timers:
	case <-guard.Done():
		t.Fatal("no retry wait")
	}
	cancel()
	select {
	case <-done:
	case <-guard.Done():
		t.Fatal("cancellation did not stop recovery")
	}
	if sends.Load() != 1 {
		t.Fatalf("sends after cancellation = %d", sends.Load())
	}
}
