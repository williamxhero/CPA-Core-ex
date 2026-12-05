package api

// fork-requirement: CORE-07

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

const pilotResponsesPath = "/v1/responses"
const pilotResponsesBody = `{"model":"gpt-6.2-sol","stream":true,"input":"PAYLOAD"}`

func pilotWaiter(ctx context.Context, f *inventoryHarness, key, text string) (context.Context, <-chan *httptest.ResponseRecorder) {
	ctx = coreauth.WithFreshRequestBudget(ctx)
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		servePersistentPilot(ctx, f, w, pilotResponsesPath, setPilotFixtureField(pilotResponsesBody, "input", text), key)
		done <- w
	}()
	return ctx, done
}

func awaitPilotWaitTrace(t *testing.T, guard, request context.Context, f *inventoryHarness, done <-chan *httptest.ResponseRecorder, field string) string {
	t.Helper()
	for {
		select {
		case r := <-done:
			t.Fatalf("request returned before waiting for %s: %d %s", field, r.Code, r.Body)
		case <-guard.Done():
			t.Fatalf("request %q never waited for %s", coreauth.RoutingTraceID(request), field)
		default:
		}
		if id := coreauth.RoutingTraceID(request); id != "" {
			trace := readSchedulingTraceForTest(t, f, id)
			if ojson.Get(trace, "last_recovery_wait."+field).Bool() {
				return trace
			}
		}
		runtime.Gosched()
	}
}

func assertPilotBackpressure(t *testing.T, guard context.Context, f *inventoryHarness, done <-chan *httptest.ResponseRecorder, reason string) {
	t.Helper()
	r := awaitPilotResult(t, guard, done)
	trace := awaitPilotTerminalTrace(t, guard, f, r.Header().Get("X-Request-ID"))
	if r.Code != http.StatusServiceUnavailable || !strings.Contains(r.Body.String(), `"code":"local_backpressure"`) ||
		ojson.Get(trace, "retry_stop_reason").String() != reason || ojson.Get(trace, "send_count").Int() != 0 {
		t.Fatalf("wrong backpressure: %d %s %s", r.Code, r.Body, trace)
	}
}

func TestProviderSchedulingPersistentPilotBoundedWaiters(t *testing.T) {
	// max-waiters does not reject a second caller. Both requests run.
	guard, stop := context.WithTimeout(t.Context(), 9*time.Second)
	defer stop()
	var attempts atomic.Int32
	f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, newManualPersistentPilotClock(), 4,
		"    persistent-retry: {max-waiters: 1, max-waiters-per-caller: 1}\n", func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			payload, _ := io.ReadAll(r.Body)
			text := ojson.GetBytes(payload, "input.0.content.0.text").String()
			persistentPilotStart(w, "resp-"+text)
			persistentPilotSucceed(w, "result-"+text)
		})
	useUniformProviderRetry(t, f, 0, 1, 0, 0)
	_, first := pilotWaiter(guard, f, "open", "active-CANARY")
	_, second := pilotWaiter(guard, f, "second-pilot", "other-CANARY")
	for _, done := range []<-chan *httptest.ResponseRecorder{first, second} {
		w := awaitPilotResult(t, guard, done)
		if w.Code != http.StatusOK || strings.Contains(w.Body.String(), "local_backpressure") {
			t.Fatalf("waiter config rejected a request: %d %s", w.Code, w.Body)
		}
	}
	if attempts.Load() != 2 {
		t.Fatalf("sends=%d, want 2", attempts.Load())
	}
}

func TestProviderSchedulingPersistentPilotAdmittedRequestSurvivesFailedProbeWithFullQueue(t *testing.T) {
	// A same-provider cooldown wait is not dropped when another request arrives,
	// and that arrival does not join the wait.
	guard, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	live, cancel := context.WithCancel(t.Context())
	defer cancel()
	clock := newManualPersistentPilotClock()
	var sends atomic.Int32
	f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, 4,
		"    persistent-retry: {jitter-percent: 0, max-waiters: 1, max-waiters-per-caller: 1}\n",
		func(w http.ResponseWriter, _ *http.Request) {
			if sends.Add(1) == 1 {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			persistentPilotStart(w, "resp-later")
			persistentPilotSucceed(w, "result-later")
		})
	useUniformProviderRetry(t, f, 1, 1, 0, 0)
	_, a := pilotWaiter(live, f, "open", "original-A")
	timer := awaitPilotTimer(t, guard, clock, a)
	if timer.at.Sub(clock.Now()) != time.Second || sends.Load() != 1 {
		t.Fatalf("wait=%v sends=%d", timer.at.Sub(clock.Now()), sends.Load())
	}
	bCtx, stopB := context.WithTimeout(guard, time.Second)
	_, b := pilotWaiter(bCtx, f, "second-pilot", "new-B")
	select {
	case <-clock.timers:
		t.Fatal("second request joined the cooldown")
	case w := <-b:
		if w.Code == http.StatusOK || sends.Load() != 1 {
			t.Fatalf("second request sent during the wait: %d sends=%d", w.Code, sends.Load())
		}
	case <-bCtx.Done():
		t.Fatal("second request blocked")
	}
	stopB()
	select {
	case w := <-a:
		t.Fatalf("in-flight request was dropped: %d %s", w.Code, w.Body)
	default:
	}
	cancel()
	awaitPilotResult(t, guard, a)
	if sends.Load() != 1 {
		t.Fatalf("canceled request sent again: %d", sends.Load())
	}
}

func TestProviderSchedulingPersistentPilotQueueOrder(t *testing.T) {
	// There is no pilot FIFO queue. Overlapping requests are not rejected for
	// waiter capacity, and a busy slot does not grant a later request a turn.
	guard, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	release := make(chan struct{})
	defer close(release)
	var sends atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, newManualPersistentPilotClock(), func(w http.ResponseWriter, r *http.Request) {
		if sends.Add(1) == 1 {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		persistentPilotStart(w, "resp-ok")
		persistentPilotSucceed(w, "result-ok")
	})
	useUniformProviderRetry(t, f, 0, 1, 0, 0)
	_, active := pilotWaiter(guard, f, "open", "working")
	waitUntil := time.After(2 * time.Second)
	for sends.Load() == 0 {
		select {
		case <-waitUntil:
			t.Fatal("first request never reached upstream")
		default:
			runtime.Gosched()
		}
	}
	otherCtx, stopOther := context.WithTimeout(guard, time.Second)
	_, other := pilotWaiter(otherCtx, f, "second-pilot", "young")
	w := awaitPilotResult(t, otherCtx, other)
	stopOther()
	if w.Code == http.StatusOK || strings.Contains(w.Body.String(), "local_backpressure") || sends.Load() != 1 {
		t.Fatalf("busy slot queued or sent: status=%d sends=%d body=%s", w.Code, sends.Load(), w.Body)
	}
	release <- struct{}{}
	first := awaitPilotResult(t, guard, active)
	if first.Code != http.StatusOK || !strings.Contains(first.Body.String(), "result-ok") {
		t.Fatalf("first request did not finish: %d %s", first.Code, first.Body)
	}
}
