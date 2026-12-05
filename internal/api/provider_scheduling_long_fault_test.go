package api

// fork-requirement: CORE-07

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v8/sdk/access"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
	log "github.com/sirupsen/logrus"
)

func TestProviderSchedulingPersistentPilotTwoHourCadence(t *testing.T) {
	// The 1s/2s/4s/300s ladder is gone. A two-hour same-provider cooldown still
	// keeps the original request open across unrelated traffic, and cancel
	// still ends it without another send.
	clock := newManualPersistentPilotClock()
	start := clock.Now()
	guard, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sends := make(chan time.Time, 8)
	f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, 1,
		fmt.Sprintf("    persistent-retry: {jitter-percent: 0}\n    caller-funding: {%x: []}\n", sha256.Sum256([]byte(sdkaccess.DefaultAccessProviderName+"\x00second-pilot"))), func(w http.ResponseWriter, r *http.Request) {
			payload, _ := io.ReadAll(r.Body)
			if ojson.GetBytes(payload, "model").String() != persistentPilotModel {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			sends <- clock.Now()
			w.WriteHeader(http.StatusBadGateway)
		})
	useUniformProviderRetry(t, f, 1, 7200, 0, 0)
	rec := httptest.NewRecorder()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		servePersistentPilot(ctx, f, rec, "/v1/chat/completions", persistentPilotChat, "open")
		done <- rec
	}()
	select {
	case got := <-sends:
		if !got.Equal(start) {
			t.Fatalf("first send at %v, want the start", got.Sub(start))
		}
	case <-guard.Done():
		t.Fatal("missing first send")
	}
	timer := awaitPilotTimer(t, guard, clock, done)
	if timer.at.Sub(start) != 7200*time.Second {
		t.Fatalf("cooldown wait = %v, want 7200s", timer.at.Sub(start))
	}
	for range 270 {
		ctlCtx, stopCtl := context.WithTimeout(guard, time.Second)
		ctl := httptest.NewRecorder()
		servePersistentPilot(ctlCtx, f, ctl, "/v1/chat/completions", strings.ReplaceAll(persistentPilotChat, persistentPilotModel, "pilot-control-model"), "second-pilot")
		stopCtl()
		if ctl.Code == 0 || ctl.Code == http.StatusOK {
			t.Fatalf("unrelated request blocked or succeeded during the wait: %d", ctl.Code)
		}
	}
	select {
	case got := <-sends:
		t.Fatalf("extra send during the two-hour wait: %v", got.Sub(start))
	case r := <-done:
		t.Fatalf("original request stopped during unrelated traffic: %s", r.Body)
	default:
	}
	cancel()
	awaitPilotResult(t, guard, done)
	select {
	case <-sends:
		t.Fatal("canceled request sent again")
	default:
	}
}

func TestProviderSchedulingPersistentPilotTransientConfigAndWireHint(t *testing.T) {
	// n=2 stays on the provider for two retries. The wait is the larger of
	// Retry-After and the 3s minimum, including a hint past the old 30s ceiling.
	// The request stops after 1+n calls.
	clock := newManualPersistentPilotClock()
	guard, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sends := make(chan struct{}, 8)
	hints := []string{"", "60", "12"}
	count := 0
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, _ *http.Request) {
		if count < len(hints) && hints[count] != "" {
			w.Header().Set("Retry-After", hints[count])
		}
		count++
		sends <- struct{}{}
		w.WriteHeader(http.StatusBadGateway)
	})
	useUniformProviderRetry(t, f, 2, 3, 30, 0)
	rec := httptest.NewRecorder()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		servePersistentPilot(ctx, f, rec, "/v1/chat/completions", persistentPilotChat, "open")
		done <- rec
	}()
	for i, seconds := range []int{3, 60} {
		select {
		case <-sends:
		case w := <-done:
			t.Fatalf("request ended before send %d: %d %s", i+1, w.Code, w.Body)
		case <-guard.Done():
			t.Fatalf("missing send %d", i+1)
		}
		timer := awaitPilotTimer(t, guard, clock, done)
		got := timer.at.Sub(clock.Now())
		want := time.Duration(seconds) * time.Second
		// Retry-After is measured from the wall clock, which moves a few
		// milliseconds while the manual clock stays put.
		if got > want || want-got > 50*time.Millisecond {
			t.Fatalf("after send %d: retry delay = %v, want %s", i+1, got, want)
		}
		clock.moveTo(timer.at)
		close(timer.fire)
	}
	select {
	case <-sends:
	case <-guard.Done():
		t.Fatal("missing send 3")
	}
	w := awaitPilotResult(t, guard, done)
	if w.Code != http.StatusBadGateway || count != 3 {
		t.Fatalf("status=%d sends=%d body=%s", w.Code, count, w.Body)
	}
	cancel()
	select {
	case <-sends:
		t.Fatal("request retried after the provider budget")
	default:
	}
}

func TestProviderSchedulingPersistentPilotStopsWhenLastRouteClosesAfter502(t *testing.T) {
	for _, scenario := range []string{"manual_disabled", "quota_exhausted"} {
		t.Run(scenario, func(t *testing.T) {
			clock := newManualPersistentPilotClock()
			guard, stop := context.WithTimeout(t.Context(), 7*time.Second)
			defer stop()
			var sends atomic.Int32
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, _ *http.Request) {
				if sends.Add(1) == 1 {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				persistentPilotStart(w, "unexpected-resend")
				persistentPilotSucceed(w, "must-not-resend")
			})
			useUniformProviderRetry(t, f, 1, 3, 0, 0)
			done := startPilotRequest(guard, f, "/v1/chat/completions", persistentPilotChat)
			timer := awaitPilotTimer(t, guard, clock, done)
			if got := timer.at.Sub(clock.Now()); got != 3*time.Second || sends.Load() != 1 {
				t.Fatalf("after 502: wait=%v sends=%d", got, sends.Load())
			}
			if scenario == "manual_disabled" {
				updatePilotAuth(t, f, t.Name()+"/primary", func(a *coreauth.Auth) {
					a.Disabled, a.Status = true, coreauth.StatusDisabled
					a.Metadata = map[string]any{coreauth.DisableCauseMetadataKey: "manual"}
				})
			} else {
				gate := func(context.Context, *coreauth.Auth, string) error { return &executor.InferenceAdmissionError{} }
				f.manager.SetInferenceAdmissionInspector(gate, func(ctx context.Context, a *coreauth.Auth, model string) (*resource.QuotaGateEvidence, error) {
					return &resource.QuotaGateEvidence{Window: "primary", WindowSeconds: 18000, ObservedAtMS: clock.Now().UnixMilli(), RecheckAtMS: clock.Now().Add(time.Hour).UnixMilli()}, gate(ctx, a, model)
				})
				f.manager.NotifyInferenceAdmissionChanged()
			}
			clock.moveTo(timer.at)
			close(timer.fire)
			w := awaitPilotResult(t, guard, done)
			if sends.Load() != 1 || w.Code == http.StatusOK || strings.Contains(w.Body.String(), "must-not-resend") {
				t.Fatalf("closed route was attempted again: status=%d sends=%d body=%s", w.Code, sends.Load(), w.Body)
			}
		})
	}
}

type pilotAlarmLog struct {
	mu     sync.Mutex
	events []string
}

func (l *pilotAlarmLog) Levels() []log.Level { return []log.Level{log.InfoLevel, log.WarnLevel} }
func (l *pilotAlarmLog) Fire(e *log.Entry) error {
	if event, _ := e.Data["event"].(string); event == "pilot_route_fault" || event == "pilot_route_resolved" {
		l.mu.Lock()
		l.events = append(l.events, event)
		l.mu.Unlock()
	}
	return nil
}
func (l *pilotAlarmLog) snapshot() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.events, ",")
}

func capturePilotAlarms(t *testing.T) *pilotAlarmLog {
	t.Helper()
	logger := log.StandardLogger()
	hook := &pilotAlarmLog{}
	prior := logger.ReplaceHooks(make(log.LevelHooks))
	t.Cleanup(func() { logger.ReplaceHooks(prior) })
	logger.AddHook(hook)
	return hook
}

func TestProviderSchedulingPersistentPilotTwoFaultRecoveries(t *testing.T) {
	// Probe backoff, jitter, and route alarms no longer change the wait.
	// n=2 uses the same 1s cooldown twice, then stops.
	hook := capturePilotAlarms(t)
	guard, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	clock := newManualPersistentPilotClock()
	var sends atomic.Int32
	f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, 4,
		"    persistent-retry: {jitter-percent: 0}\n", func(w http.ResponseWriter, _ *http.Request) {
			sends.Add(1)
			w.WriteHeader(http.StatusBadGateway)
		})
	useUniformProviderRetry(t, f, 2, 1, 0, 0)
	done := startPilotRequest(guard, f, "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"original"}`)
	for i := 1; i <= 2; i++ {
		timer := awaitPilotTimer(t, guard, clock, done)
		if timer.at.Sub(clock.Now()) != time.Second || sends.Load() != int32(i) {
			t.Fatalf("retry %d: wait=%v sends=%d", i, timer.at.Sub(clock.Now()), sends.Load())
		}
		if hook.snapshot() != "" {
			t.Fatalf("pilot alarm fired: %s", hook.snapshot())
		}
		clock.moveTo(timer.at)
		close(timer.fire)
	}
	w := awaitPilotResult(t, guard, done)
	if w.Code != http.StatusBadGateway || sends.Load() != 3 || hook.snapshot() != "" {
		t.Fatalf("status=%d sends=%d alarms=%s body=%s", w.Code, sends.Load(), hook.snapshot(), w.Body)
	}
}

func TestProviderSchedulingPersistentPilotLongHintDwellAndCancel(t *testing.T) {
	// A Retry-After inside the ceiling is the whole wait. There is no 300s
	// dwell before it, and cancelling that wait does not send again.
	hook := capturePilotAlarms(t)
	guard, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clock := newManualPersistentPilotClock()
	start := clock.Now()
	var sends atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, _ *http.Request) {
		if sends.Add(1) == 1 {
			w.Header().Set("Retry-After", "7200")
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		persistentPilotStart(w, "resp-from-new-caller")
		persistentPilotSucceed(w, "still-live")
	})
	useUniformProviderRetry(t, f, 1, 60, 8000, 0)
	_, a := pilotWaiter(ctx, f, "open", "abandoned-A")
	retry := awaitPilotTimer(t, guard, clock, a)
	wait := retry.at.Sub(start)
	if sends.Load() != 1 || wait > 7200*time.Second || 7200*time.Second-wait > time.Second || hook.snapshot() != "" {
		t.Fatalf("wait=%v sends=%d alarms=%s", wait, sends.Load(), hook.snapshot())
	}
	bCtx, stopB := context.WithTimeout(guard, time.Second)
	_, b := pilotWaiter(bCtx, f, "second-pilot", "abandoned-B")
	select {
	case <-clock.timers:
		t.Fatal("a second request joined the in-flight Retry-After")
	case w := <-b:
		if w.Code == http.StatusOK || sends.Load() != 1 {
			t.Fatalf("second request sent during the wait: %d sends=%d", w.Code, sends.Load())
		}
	case <-bCtx.Done():
		t.Fatal("second request blocked on the in-flight wait")
	}
	stopB()
	cancel()
	awaitPilotResult(t, guard, a)
	if sends.Load() != 1 {
		t.Fatal("canceled request sent again")
	}
	clock.moveTo(start.Add(3 * time.Hour))
	freshCtx, cancelFresh := context.WithCancel(t.Context())
	defer cancelFresh()
	_, fresh := pilotWaiter(freshCtx, f, "open", "fresh")
	w := awaitPilotResult(t, guard, fresh)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "still-live") || sends.Load() != 2 || hook.snapshot() != "" {
		t.Fatalf("wrong post-cancel state: %d %d %s %s", w.Code, sends.Load(), hook.snapshot(), w.Body)
	}
}

func TestProviderSchedulingPilotLiveCadenceReload(t *testing.T) {
	// Reloading persistent-retry probe-backoff does not change the wait.
	// The wait is the shared cooldown.
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	clock := newManualPersistentPilotClock()
	f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, 1, "    persistent-retry: {probe-backoff: [3s, 5s, 7s, 9s], jitter-percent: 0}\n", func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(502)
	})
	useUniformProviderRetry(t, f, 1, 3, 0, 0)
	_, done := pilotWaiter(ctx, f, "open", "cadence")
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	reloadPilotSetting(t, ctx, f, "[3s, 5s", "[4s, 5s")
	release <- struct{}{}
	timer := awaitPilotTimer(t, ctx, clock, done)
	if timer.at.Sub(clock.Now()) != 3*time.Second {
		t.Fatalf("timer=%v, want the 3s cooldown", timer.at.Sub(clock.Now()))
	}
	cancel()
	awaitPilotResult(t, t.Context(), done)
}

func reloadPilotSetting(t *testing.T, ctx context.Context, f *inventoryHarness, old, next string) {
	t.Helper()
	path := f.server.configFilePath
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if errWrite := os.WriteFile(path, []byte(strings.Replace(string(raw), old, next, 1)), 0600); errWrite != nil {
		t.Fatal(errWrite)
	}
	cfg, errLoad := config.LoadConfig(path)
	if errLoad != nil {
		t.Fatal(errLoad)
	}
	if !f.manager.ApplyConfigWithCooldownStateStore(ctx, cfg, nil) || !f.server.UpdateClientsContext(ctx, cfg) {
		t.Fatal("reload failed")
	}
}

func TestProviderSchedulingPilotWaiterCapacityReload(t *testing.T) {
	// max-waiters is accepted and does not reject or queue a second request.
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var sends atomic.Int32
	f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, newManualPersistentPilotClock(), 4, "    persistent-retry: {max-waiters: 4, max-waiters-per-caller: 2}\n", func(w http.ResponseWriter, _ *http.Request) {
		sends.Add(1)
		w.WriteHeader(502)
	})
	useUniformProviderRetry(t, f, 0, -1, 0, 0)
	active := startPilotRequest(ctx, f, "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"admitted"}`)
	waiting := startPilotRequest(ctx, f, "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"waiting"}`)
	first := awaitPilotResult(t, ctx, active)
	second := awaitPilotResult(t, ctx, waiting)
	reloadPilotSetting(t, ctx, f, "max-waiters-per-caller: 2", "max-waiters-per-caller: 1")
	third := callPersistentPilot(ctx, f, "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"after-reload"}`)
	if first.Code != http.StatusBadGateway || second.Code != http.StatusBadGateway || third.Code != http.StatusBadGateway || sends.Load() != 3 ||
		strings.Contains(first.Body.String()+second.Body.String()+third.Body.String(), "local_backpressure") {
		t.Fatalf("waiter config changed the requests: %d %d %d sends=%d", first.Code, second.Code, third.Code, sends.Load())
	}
	cancel()
}

func TestProviderSchedulingPersistentPilotRollbackOnYAMLReload(t *testing.T) {
	guard, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	clock := newManualPersistentPilotClock()
	var sends atomic.Int32
	f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, 1,
		"    persistent-retry: {probe-backoff: [3s, 5s, 7s, 9s], jitter-percent: 0}\n", func(w http.ResponseWriter, _ *http.Request) {
			sends.Add(1)
			w.WriteHeader(http.StatusBadGateway)
		})
	useUniformProviderRetry(t, f, 0, -1, 0, 0)
	call := func(body string) *httptest.ResponseRecorder {
		return awaitPilotResult(t, guard, startPilotRequest(guard, f, "/v1/chat/completions", body))
	}
	w := call(persistentPilotChat)
	if w.Code != http.StatusBadGateway || sends.Load() != 1 {
		t.Fatalf("first request: %d sends=%d %s", w.Code, sends.Load(), w.Body)
	}
	// The model list does not change the retry. The other registered model
	// gets the same single send.
	w = call(setPilotFixtureField(persistentPilotChat, "model", "pilot-control-model"))
	if w.Code != http.StatusBadGateway || sends.Load() != 2 {
		t.Fatalf("control model diverged: %d sends=%d %s", w.Code, sends.Load(), w.Body)
	}
	path := f.server.configFilePath
	raw, errRead := os.ReadFile(path)
	if errRead != nil {
		t.Fatal(errRead)
	}
	updated := strings.ReplaceAll(string(raw), "persistent-retry-models: [gpt-6.2-sol]", "persistent-retry-models: []")
	if updated == string(raw) {
		t.Fatal("rollback fixture did not remove the model")
	}
	if errWrite := os.WriteFile(path, []byte(updated), 0600); errWrite != nil {
		t.Fatal(errWrite)
	}
	cfg, errLoad := config.LoadConfig(path)
	if errLoad != nil {
		t.Fatal(errLoad)
	}
	// Apply the parsed config through the same public Core and server entry
	// points used by the service reload path (no watcher timing dependency).
	if !f.manager.ApplyConfigWithCooldownStateStore(guard, cfg, nil) || !f.server.UpdateClientsContext(guard, cfg) {
		t.Fatal("could not apply rollback YAML")
	}
	w = call(persistentPilotChat)
	if w.Code != http.StatusBadGateway || sends.Load() != 3 {
		t.Fatalf("clearing persistent-retry-models changed the retry: %d sends=%d %s", w.Code, sends.Load(), w.Body)
	}
}

type pilotCloseBarrier struct {
	io.ReadCloser
	entered chan<- struct{}
	release <-chan struct{}
}

func (b pilotCloseBarrier) Close() error {
	err := b.ReadCloser.Close()
	close(b.entered)
	<-b.release
	return err
}

func TestProviderSchedulingPersistentPilotCanceledProbeTeardown(t *testing.T) {
	// Cancelling an open upstream attempt still finishes the client while
	// transport Close is blocked. The next request is its own send.
	for _, beforeHeaders := range []bool{false, true} {
		name := "raw-sse-body-close"
		if beforeHeaders {
			name = "provider-not-returned"
		}
		t.Run(name, func(t *testing.T) {
			guard, stop := context.WithTimeout(t.Context(), 8*time.Second)
			defer stop()
			ctxA, cancelA := context.WithCancel(t.Context())
			defer cancelA()
			var sends atomic.Int32
			probe := make(chan struct{})
			closing, release := make(chan struct{}), make(chan struct{})
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, newManualPersistentPilotClock(), func(w http.ResponseWriter, r *http.Request) {
				switch sends.Add(1) {
				case 1:
					if !beforeHeaders {
						persistentPilotStart(w, "resp-probe")
						io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"probe\"}\n\n")
						w.(http.Flusher).Flush()
					}
					close(probe)
					select {
					case <-r.Context().Done():
					case <-guard.Done():
					}
				default:
					persistentPilotStart(w, "resp-B")
					persistentPilotSucceed(w, "only-B")
				}
			})
			defer close(release)
			transport := http.DefaultTransport.(*http.Transport).Clone()
			defer transport.CloseIdleConnections()
			var trips atomic.Int32
			if !beforeHeaders {
				f.manager.SetRoundTripperProvider(gateFixedTransport{rt: testRoundTripper(func(r *http.Request) (*http.Response, error) {
					n := trips.Add(1)
					resp, err := transport.RoundTrip(r)
					if n == 1 && err == nil {
						resp.Body = pilotCloseBarrier{resp.Body, closing, release}
					}
					return resp, err
				})})
			}
			path := "/v1/responses"
			body := `{"model":"gpt-6.2-sol","stream":true,"input":"hello"}`
			a := startPilotRequest(ctxA, f, path, body)
			select {
			case <-probe:
			case <-guard.Done():
				t.Fatal("attempt didn't reach the real upstream")
			}
			cancelA()
			if !beforeHeaders {
				select {
				case <-closing:
				case <-guard.Done():
					t.Fatal("teardown didn't reach its transport barrier")
				}
				awaitPilotResult(t, guard, a)
				select {
				case release <- struct{}{}:
				case <-guard.Done():
					t.Fatal("cannot release the transport barrier")
				}
			} else {
				awaitPilotResult(t, guard, a)
			}
			if sends.Load() != 1 {
				t.Fatalf("cancel dispatched another send: %d", sends.Load())
			}
			w := callPersistentPilot(guard, f, path, body)
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "only-B") || sends.Load() != 2 {
				t.Fatalf("next request did not complete its own send: %d %d %s", w.Code, sends.Load(), w.Body)
			}
		})
	}
}
