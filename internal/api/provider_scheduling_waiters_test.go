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

func TestProviderSchedulingPersistentPilotAdmittedRequestSurvivesFullQueue(t *testing.T) {
	guard, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	clock := newManualPersistentPilotClock()
	var sends atomic.Int32
	f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", 1, clock, 1,
		"    persistent-retry: {jitter-percent: 0, max-waiters: 1, max-waiters-per-caller: 1}\n",
		func(w http.ResponseWriter, _ *http.Request) {
			if sends.Add(1) <= 2 {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			persistentPilotStart(w, "resp-later")
			persistentPilotSucceed(w, "result-later")
		})
	useUniformProviderRetry(t, f, 0, 1, 0, 2)
	_, a := pilotWaiter(guard, f, "open", "original-A")
	first := awaitPilotTimer(t, guard, clock, a)
	_, b := pilotWaiter(guard, f, "second-pilot", "new-B")
	assertPilotBackpressure(t, guard, f, b, "total_waiter_capacity")
	clock.moveTo(first.at)
	close(first.fire)
	second := awaitPilotTimer(t, guard, clock, a)
	if sends.Load() != 2 || second.at.Sub(clock.Now()) != 2*time.Second {
		t.Fatalf("failed probe lost its waiter: sends=%d wait=%s", sends.Load(), second.at.Sub(clock.Now()))
	}
	clock.moveTo(second.at)
	close(second.fire)
	w := awaitPilotResult(t, guard, a)
	if w.Code != http.StatusOK || sends.Load() != 3 || !strings.Contains(w.Body.String(), "result-later") {
		t.Fatalf("admitted request did not recover: %d sends=%d %s", w.Code, sends.Load(), w.Body)
	}
}

func TestProviderSchedulingPersistentPilotQueueOrder(t *testing.T) {
	guard, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	release := make(chan struct{})
	seen := make(chan string, 3)
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, newManualPersistentPilotClock(), func(w http.ResponseWriter, r *http.Request) {
		payload, _ := io.ReadAll(r.Body)
		label := ojson.GetBytes(payload, "input.0.content.0.text").String()
		seen <- label
		if label == "working" {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		persistentPilotStart(w, "resp-ok")
		persistentPilotSucceed(w, "result-"+label)
	})
	_, active := pilotWaiter(guard, f, "open", "working")
	requireNext := func(want string) {
		t.Helper()
		select {
		case got := <-seen:
			if got != want {
				t.Fatalf("upstream received %q, want %q", got, want)
			}
		case <-guard.Done():
			t.Fatalf("upstream never received %q", want)
		}
	}
	requireNext("working")
	olderCtx, older := pilotWaiter(guard, f, "open", "older")
	awaitPilotWaitTrace(t, guard, olderCtx, f, older, "capacity_pending")
	youngerCtx, younger := pilotWaiter(guard, f, "second-pilot", "younger")
	awaitPilotWaitTrace(t, guard, youngerCtx, f, younger, "capacity_pending")
	close(release)
	requireNext("older")
	requireNext("younger")
	for _, done := range []<-chan *httptest.ResponseRecorder{active, older, younger} {
		if w := awaitPilotResult(t, guard, done); w.Code != http.StatusOK {
			t.Fatalf("request did not finish: %d %s", w.Code, w.Body)
		}
	}
}
