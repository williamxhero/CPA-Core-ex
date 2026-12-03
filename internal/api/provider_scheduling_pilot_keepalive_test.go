package api

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestPersistentPilotLongCooldownSSEKeepAlive(t *testing.T) {
	for _, scenario := range []string{"recover", "cancel", "all-stopped"} {
		t.Run(scenario, func(t *testing.T) {
			clock := newManualPersistentPilotClock()
			start := clock.Now().Add(-10 * time.Minute)
			clock.moveTo(start)
			var sends atomic.Int32
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, _ *http.Request) {
				if sends.Add(1) == 1 {
					w.Header().Set("Retry-After", "360")
					http.Error(w, "temporary overload", http.StatusBadGateway)
					return
				}
				persistentPilotStart(w, "resp-heartbeat")
				persistentPilotSucceed(w, "recovered-after-cooldown")
			})
			prime := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
			if prime.Code != http.StatusBadGateway || sends.Load() != 1 {
				t.Fatalf("failed to establish cooldown: status=%d sends=%d", prime.Code, sends.Load())
			}
			if scenario == "all-stopped" {
				updatePilotAuth(t, f, t.Name()+"/primary", func(a *coreauth.Auth) {
					a.Disabled = true
					a.Metadata = map[string]any{coreauth.DisableCauseMetadataKey: "manual"}
				})
			}

			ticks := make(chan time.Time, 1)
			started, handlerDone := make(chan struct{}, 1), make(chan struct{})
			restore := handlers.SetContinuityKeepAliveTickerFactoryForTest(func(time.Duration) (<-chan time.Time, func()) {
				select {
				case started <- struct{}{}:
				default:
				}
				return ticks, func() {}
			})
			defer restore()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(handlerDone)
				f.server.engine.ServeHTTP(w, r)
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(persistentPilotChat))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer open")
			req.Header.Set("Content-Type", "application/json")
			type result struct {
				resp *http.Response
				err  error
			}
			results := make(chan result, 1)
			go func() {
				resp, err := srv.Client().Do(req)
				results <- result{resp, err}
			}()
			if scenario != "all-stopped" {
				var timer persistentPilotTimer
				select {
				case timer = <-clock.timers:
				case <-ctx.Done():
					t.Fatal("request did not wait for route recovery")
				}
				if got := timer.at.Sub(start); got != 300*time.Second || sends.Load() != 1 {
					t.Fatalf("first timer should be the 300s dwell alarm: wait=%v sends=%d", got, sends.Load())
				}
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal("native persistent retry wait did not start a downstream heartbeat")
				}
				ticks <- start.Add(10 * time.Second)
				r := <-results
				if r.err != nil {
					t.Fatal(r.err)
				}
				defer r.resp.Body.Close()
				reader := bufio.NewReader(r.resp.Body)
				assertHeartbeat := func() {
					t.Helper()
					line, err := reader.ReadString('\n')
					blank, errBlank := reader.ReadString('\n')
					if line != ": keep-alive\n" || blank != "\n" || err != nil || errBlank != nil || sends.Load() != 1 {
						t.Fatalf("expected a flushed comment before any retry: line=%q blank=%q errors=%v/%v sends=%d", line, blank, err, errBlank, sends.Load())
					}
				}
				assertHeartbeat()
				clock.moveTo(timer.at)
				close(timer.fire)
				select {
				case timer = <-clock.timers:
				case <-ctx.Done():
					t.Fatal("dwell alarm did not resume waiting")
				}
				if got := timer.at.Sub(start); got != 360*time.Second || sends.Load() != 1 {
					t.Fatalf("dwell alarm must not authorize a send: wait=%v sends=%d", got, sends.Load())
				}
				clock.moveTo(start.Add(310 * time.Second))
				ticks <- clock.Now()
				assertHeartbeat()
				if scenario == "cancel" {
					cancel()
					select {
					case <-handlerDone:
					case <-time.After(2 * time.Second):
						t.Fatal("request did not exit on disconnect")
					}
					if sends.Load() != 1 {
						t.Fatal("canceled request retried")
					}
					return
				}
				clock.moveTo(timer.at)
				close(timer.fire)
				body, err := io.ReadAll(reader)
				if err != nil || r.resp.StatusCode != http.StatusOK || sends.Load() != 2 || !strings.Contains(string(body), "recovered-after-cooldown") || !strings.Contains(string(body), "[DONE]") {
					t.Fatalf("recovery: status=%d sends=%d err=%v body=%s", r.resp.StatusCode, sends.Load(), err, body)
				}
				return
			}

			r := <-results
			if r.err != nil {
				t.Fatal(r.err)
			}
			defer r.resp.Body.Close()
			body, err := io.ReadAll(r.resp.Body)
			if err != nil || r.resp.StatusCode != http.StatusServiceUnavailable || sends.Load() != 1 || !strings.Contains(string(body), "no_available_route") || strings.Contains(string(body), ": keep-alive") {
				t.Fatalf("stopped routes must fail before committing SSE: status=%d sends=%d err=%v body=%s", r.resp.StatusCode, sends.Load(), err, body)
			}
			select {
			case <-started:
				t.Fatal("stopped route started a heartbeat timer")
			default:
			}
		})
	}
}
