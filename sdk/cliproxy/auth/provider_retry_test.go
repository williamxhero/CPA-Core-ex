package auth

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

type providerRetryLog struct {
	mu    sync.Mutex
	order []string
}

func (l *providerRetryLog) add(id string) {
	l.mu.Lock()
	l.order = append(l.order, id)
	l.mu.Unlock()
}

func (l *providerRetryLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.order))
	copy(out, l.order)
	return out
}

// providerRetryScriptExecutor records credential order. A positive remaining
// failure count returns 502; onCall, when set, decides the error instead.
type providerRetryScriptExecutor struct {
	provider string
	log      *providerRetryLog

	mu            sync.Mutex
	failRemaining map[string]int
	calls         map[string]int
	onCall        func(authID string, call int) error
}

type providerRetryBusinessExecutor struct {
	providerRetryScriptExecutor
}

func (e *providerRetryBusinessExecutor) Execute(ctx context.Context, auth *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	cliproxyexecutor.MarkUpstreamAttempt(ctx)
	if err := cliproxyexecutor.MarkBusinessUpstreamAttempt(ctx); err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return e.providerRetryScriptExecutor.Execute(ctx, auth, req, opts)
}

func (e *providerRetryScriptExecutor) Identifier() string { return e.provider }

func (e *providerRetryScriptExecutor) Execute(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return e.next(auth)
}

func (e *providerRetryScriptExecutor) ExecuteStream(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	return nil, &Error{HTTPStatus: 500, Message: "not used"}
}

func (e *providerRetryScriptExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) {
	return auth, nil
}

func (e *providerRetryScriptExecutor) CountTokens(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return e.next(auth)
}

func (e *providerRetryScriptExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, nil
}

func (e *providerRetryScriptExecutor) next(auth *Auth) (cliproxyexecutor.Response, error) {
	e.mu.Lock()
	if e.calls == nil {
		e.calls = make(map[string]int)
	}
	e.calls[auth.ID]++
	call := e.calls[auth.ID]
	onCall := e.onCall
	remaining := e.failRemaining[auth.ID]
	if remaining > 0 {
		e.failRemaining[auth.ID]--
	}
	e.mu.Unlock()
	if e.log != nil {
		e.log.add(auth.ID)
	}
	if onCall != nil {
		if err := onCall(auth.ID, call); err != nil {
			return cliproxyexecutor.Response{}, err
		}
		return cliproxyexecutor.Response{Payload: []byte(auth.ID)}, nil
	}
	if remaining > 0 {
		return cliproxyexecutor.Response{}, &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
	}
	return cliproxyexecutor.Response{Payload: []byte(auth.ID)}, nil
}

func disableTransientCooldown(t *testing.T) {
	t.Helper()
	prev := transientErrorCooldownSeconds.Load()
	SetTransientErrorCooldownSeconds(-1)
	t.Cleanup(func() { transientErrorCooldownSeconds.Store(prev) })
}

func setTransientCooldownSeconds(t *testing.T, seconds int) {
	t.Helper()
	prev := transientErrorCooldownSeconds.Load()
	SetTransientErrorCooldownSeconds(seconds)
	t.Cleanup(func() { transientErrorCooldownSeconds.Store(prev) })
}

func registerProviderRetryAuth(t *testing.T, manager *Manager, auth *Auth, model string) {
	t.Helper()
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("register %s: %v", auth.ID, err)
	}
}

func requireCallOrder(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("calls = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("calls = %v, want %v", got, want)
		}
	}
}

// requireNearWaits allows a small undershoot. A trusted Retry-After is the
// remaining time until a wall-clock deadline, so a few hundred microseconds
// can elapse before the gate records it.
func requireNearWaits(t *testing.T, got []time.Duration, want ...time.Duration) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("waits = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] > want[i] || want[i]-got[i] > 5*time.Millisecond {
			t.Fatalf("waits = %v, want %v", got, want)
		}
	}
}

func repeatIDs(id string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = id
	}
	return out
}

func newProviderRetryManager(n, upstreamLimit, maxCredentials int, maxInterval time.Duration) *Manager {
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{ProviderTransientRetries: n})
	manager.SetRetryConfig(upstreamLimit, maxInterval, maxCredentials)
	return manager
}

func TestExecuteProviderRetry_N2Limit0_SucceedsOnThirdCallWithoutNextProvider(t *testing.T) {
	const model = "provider-retry-n2-early-success"
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	disableTransientCooldown(t)

	providerA := "provider-retry-a"
	providerB := "provider-retry-b"
	authA := &Auth{ID: "auth-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "auth-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	for _, auth := range []*Auth{authA, authB} {
		registerProviderRetryAuth(t, manager, auth, model)
	}
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerA, log: log, failRemaining: map[string]int{authA.ID: 2}})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log, failRemaining: map[string]int{}})

	resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if got := string(resp.Payload); got != authA.ID {
		t.Fatalf("payload = %q, want %q", got, authA.ID)
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID, authA.ID})
}

func TestProviderRetryExampleTable(t *testing.T) {
	type entry struct {
		name string
		call func(*Manager, context.Context, []string, cliproxyexecutor.Request) (cliproxyexecutor.Response, error)
	}
	entries := []entry{
		{name: "execute", call: func(m *Manager, ctx context.Context, providers []string, req cliproxyexecutor.Request) (cliproxyexecutor.Response, error) {
			return m.Execute(ctx, providers, req, cliproxyexecutor.Options{})
		}},
		{name: "count", call: func(m *Manager, ctx context.Context, providers []string, req cliproxyexecutor.Request) (cliproxyexecutor.Response, error) {
			return m.ExecuteCount(ctx, providers, req, cliproxyexecutor.Options{})
		}},
	}
	cases := []struct {
		name    string
		n       int
		limit   int
		single  bool
		failA   int
		failB   int
		sweeps  int
		perA    int
		perB    int
		wantErr bool
		parsed  bool
	}{
		{name: "n0-limit0", n: 0, limit: 0, failA: 5, failB: 5, sweeps: 1, perA: 1, perB: 1, wantErr: true},
		{name: "n2-limit0", n: 2, limit: 0, failA: 9, failB: 9, sweeps: 1, perA: 3, perB: 3, wantErr: true},
		{name: "n2-limit1", n: 2, limit: 1, failA: 9, failB: 9, sweeps: 2, perA: 3, perB: 3, wantErr: true},
		{name: "n2-limit2", n: 2, limit: 2, failA: 9, failB: 9, sweeps: 3, perA: 3, perB: 3, wantErr: true},
		{name: "n0-limit1", n: 0, limit: 1, failA: 9, failB: 9, sweeps: 2, perA: 1, perB: 1, wantErr: true},
		{name: "single-n2-limit0", n: 2, limit: 0, single: true, failA: 9, sweeps: 1, perA: 3, wantErr: true},
		{name: "default-n6-limit0", limit: 0, failA: 20, failB: 20, sweeps: 1, perA: 7, perB: 7, wantErr: true, parsed: true},
	}
	for _, entry := range entries {
		t.Run(entry.name, func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					disableTransientCooldown(t)
					model := strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
					var manager *Manager
					if tc.parsed {
						cfg, err := internalconfig.ParseConfigBytes([]byte("port: 8317\n"))
						if err != nil {
							t.Fatal(err)
						}
						if cfg.ProviderTransientRetries != 6 {
							t.Fatalf("parsed default = %d, want 6", cfg.ProviderTransientRetries)
						}
						manager = NewManager(nil, &FillFirstSelector{}, nil)
						manager.SetConfig(cfg)
						manager.SetRetryConfig(tc.limit, time.Hour, 0)
					} else {
						manager = newProviderRetryManager(tc.n, tc.limit, 0, time.Hour)
					}
					providerA := model + "-a"
					providerB := model + "-b"
					authA := &Auth{ID: model + "-auth-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
					authB := &Auth{ID: model + "-auth-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
					registerProviderRetryAuth(t, manager, authA, model)
					log := &providerRetryLog{}
					manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerA, log: log, failRemaining: map[string]int{authA.ID: tc.failA}})
					providers := []string{providerA}
					if !tc.single {
						registerProviderRetryAuth(t, manager, authB, model)
						manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log, failRemaining: map[string]int{authB.ID: tc.failB}})
						providers = append(providers, providerB)
					}
					_, err := entry.call(manager, context.Background(), providers, cliproxyexecutor.Request{Model: model})
					if tc.wantErr && err == nil {
						t.Fatal("expected terminal error")
					}
					if !tc.wantErr && err != nil {
						t.Fatal(err)
					}
					var want []string
					for sweep := 0; sweep < tc.sweeps; sweep++ {
						want = append(want, repeatIDs(authA.ID, tc.perA)...)
						if !tc.single {
							want = append(want, repeatIDs(authB.ID, tc.perB)...)
						}
					}
					requireCallOrder(t, log.snapshot(), want)
				})
			}
		})
	}
}

func TestExecuteProviderRetry_SameCredentialWaitPrefersRetryAfter(t *testing.T) {
	pinQuotaCoolingEnabled(t)
	cases := []struct {
		name     string
		min      time.Duration
		hint     time.Duration
		ceiling  time.Duration
		wantWait []time.Duration
	}{
		// Positive Retry-After is the whole wait, even when the same-credential cooldown is longer.
		{name: "retry-after-2-min-10", min: 10 * time.Second, hint: 2 * time.Second, ceiling: time.Second, wantWait: []time.Duration{2 * time.Second}},
		{name: "retry-after-60-min-5", min: 5 * time.Second, hint: 60 * time.Second, ceiling: time.Second, wantWait: []time.Duration{60 * time.Second}},
		{name: "no-header-min-3", min: 3 * time.Second, ceiling: 0, wantWait: []time.Duration{3 * time.Second}},
		{name: "no-header-min-5", min: 5 * time.Second, ceiling: 0, wantWait: []time.Duration{5 * time.Second}},
		{name: "min-0-no-header", min: 0, ceiling: 0},
		{name: "min-0-retry-after-2", min: 0, hint: 2 * time.Second, ceiling: 0, wantWait: []time.Duration{2 * time.Second}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The legacy unset cooldown is one minute. Same-credential waits must not use it.
			setTransientCooldownSeconds(t, 0)
			clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))}
			model := strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
			manager := newProviderRetryManager(1, 0, 0, tc.ceiling)
			manager.SetMinRetryInterval(tc.min)
			manager.SetContinuityClockForTest(clock)
			providerA := model + "-a"
			providerB := model + "-b"
			authA := &Auth{ID: model + "-auth-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
			authB := &Auth{ID: model + "-auth-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
			registerProviderRetryAuth(t, manager, authA, model)
			registerProviderRetryAuth(t, manager, authB, model)
			log := &providerRetryLog{}
			var callsA int
			manager.RegisterExecutor(&providerRetryScriptExecutor{
				provider: providerA,
				log:      log,
				onCall: func(string, int) error {
					callsA++
					if callsA == 1 {
						if tc.hint > 0 {
							return &retryAfterStatusError{status: http.StatusBadGateway, message: "bad gateway", retryAfter: tc.hint}
						}
						return &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
					}
					return nil
				},
			})
			manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
			resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
			if err != nil {
				t.Fatalf("Execute() error = %v after %d calls %v", err, callsA, log.snapshot())
			}
			if string(resp.Payload) != authA.ID {
				t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authA.ID, log.snapshot())
			}
			requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID})
			requireNearWaits(t, clock.waits(), tc.wantWait...)
		})
	}
}

func TestExecuteProviderRetry_DisableCoolingZerosSameCredentialWait(t *testing.T) {
	pinQuotaCoolingEnabled(t)
	t.Run("auth-override", func(t *testing.T) {
		assertDisableCoolingSameCredentialWait(t, true, false)
	})
	t.Run("global", func(t *testing.T) {
		assertDisableCoolingSameCredentialWait(t, false, true)
	})
	t.Run("retry-after-still-waited", func(t *testing.T) {
		setTransientCooldownSeconds(t, 0)
		clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))}
		model := "provider-retry-disable-cooling-hint"
		manager := newProviderRetryManager(1, 0, 0, 0)
		manager.SetMinRetryInterval(10 * time.Second)
		manager.SetContinuityClockForTest(clock)
		providerA := model + "-a"
		providerB := model + "-b"
		authA := &Auth{
			ID:         model + "-auth-a",
			Provider:   providerA,
			Status:     StatusActive,
			Attributes: map[string]string{"priority": "100"},
			Metadata:   map[string]any{"disable_cooling": true},
		}
		authB := &Auth{ID: model + "-auth-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
		registerProviderRetryAuth(t, manager, authA, model)
		registerProviderRetryAuth(t, manager, authB, model)
		log := &providerRetryLog{}
		var callsA int
		manager.RegisterExecutor(&providerRetryScriptExecutor{
			provider: providerA,
			log:      log,
			onCall: func(string, int) error {
				callsA++
				if callsA == 1 {
					return &retryAfterStatusError{status: http.StatusBadGateway, message: "bad gateway", retryAfter: 2 * time.Second}
				}
				return nil
			},
		})
		manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
		resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
		if err != nil {
			t.Fatalf("Execute() error = %v calls %v", err, log.snapshot())
		}
		if string(resp.Payload) != authA.ID {
			t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authA.ID, log.snapshot())
		}
		requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID})
		requireNearWaits(t, clock.waits(), 2*time.Second)
	})
}

func assertDisableCoolingSameCredentialWait(t *testing.T, authOverride, global bool) {
	t.Helper()
	setTransientCooldownSeconds(t, 0)
	clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))}
	model := strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
	const retries = 2
	manager := newProviderRetryManager(retries, 0, 0, 0)
	if global {
		manager.SetConfig(&internalconfig.Config{ProviderTransientRetries: retries, DisableCooling: true})
	}
	manager.SetMinRetryInterval(10 * time.Second)
	manager.SetContinuityClockForTest(clock)
	providerA := model + "-a"
	providerB := model + "-b"
	authA := &Auth{ID: model + "-auth-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	if authOverride {
		authA.Metadata = map[string]any{"disable_cooling": true}
	}
	authB := &Auth{ID: model + "-auth-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	var callsA int
	manager.RegisterExecutor(&providerRetryScriptExecutor{
		provider: providerA,
		log:      log,
		onCall: func(string, int) error {
			callsA++
			if callsA <= retries {
				return &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
			}
			return nil
		},
	})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
	resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatalf("Execute() error = %v calls %v", err, log.snapshot())
	}
	if string(resp.Payload) != authA.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authA.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), repeatIDs(authA.ID, retries+1))
	if got := clock.waits(); len(got) != 0 {
		t.Fatalf("waits = %v, want none", got)
	}
}

func TestExecuteProviderRetry_SoleProviderKeepsSameCredentialWait(t *testing.T) {
	pinQuotaCoolingEnabled(t)
	setTransientCooldownSeconds(t, 0)
	clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))}
	model := "provider-retry-sole-provider"
	manager := newProviderRetryManager(1, 0, 0, 0)
	manager.SetMinRetryInterval(3 * time.Second)
	manager.SetContinuityClockForTest(clock)
	providerA := model + "-a"
	authA := &Auth{ID: model + "-auth-a", Provider: providerA, Status: StatusActive}
	registerProviderRetryAuth(t, manager, authA, model)
	log := &providerRetryLog{}
	var callsA int
	manager.RegisterExecutor(&providerRetryScriptExecutor{
		provider: providerA,
		log:      log,
		onCall: func(string, int) error {
			callsA++
			if callsA == 1 {
				return &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
			}
			return nil
		},
	})
	resp, err := manager.Execute(context.Background(), []string{providerA}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatalf("Execute() error = %v calls %v", err, log.snapshot())
	}
	if string(resp.Payload) != authA.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authA.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID})
	if got := clock.waits(); len(got) != 1 || got[0] != 3*time.Second {
		t.Fatalf("waits = %v, want 3s same-credential cooldown", got)
	}
}

func TestExecuteProviderRetry_SoleCredentialAcrossSweeps(t *testing.T) {
	for _, tc := range []struct {
		name     string
		limit    int
		disabled bool
		enforced bool
		want     time.Duration
	}{
		{name: "finite", limit: 1, want: 3 * time.Second},
		{name: "unlimited-disabled", limit: -1, disabled: true},
		{name: "enforced-finite", limit: 1, enforced: true, want: 3 * time.Second},
		{name: "enforced-unlimited-disabled", limit: -1, enforced: true, disabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setTransientCooldownSeconds(t, 0)
			const provider = "sweep-wait"
			model := provider + "-" + tc.name
			manager := newProviderRetryManager(0, tc.limit, 0, time.Second)
			if tc.enforced {
				cfg := *manager.runtimeConfigSnapshot()
				cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
				manager.SetConfig(&cfg)
			}
			manager.SetMinRetryInterval(3 * time.Second)
			clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Now())}
			manager.SetContinuityClockForTest(clock)
			auth := &Auth{ID: model, Provider: provider, Status: StatusActive, Metadata: map[string]any{"disable_cooling": tc.disabled}}
			registerProviderRetryAuth(t, manager, auth, model)
			log := &providerRetryLog{}
			manager.RegisterExecutor(&providerRetryBusinessExecutor{
				providerRetryScriptExecutor{provider: provider, log: log, failRemaining: map[string]int{auth.ID: 1}},
			})

			ctx := WithRequestBudget(t.Context())
			if _, err := manager.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); err != nil {
				t.Fatal(err)
			}
			if RequestBudgetEnforced(ctx) != tc.enforced {
				t.Fatalf("request budget enforcement = %v, want %v", RequestBudgetEnforced(ctx), tc.enforced)
			}
			requireCallOrder(t, log.snapshot(), []string{auth.ID, auth.ID})
			if tc.want > 0 {
				requireNearWaits(t, clock.waits(), tc.want)
			} else {
				requireNearWaits(t, clock.waits())
			}
		})
	}
}

func pinQuotaCoolingEnabled(t *testing.T) {
	t.Helper()
	previous := quotaCooldownDisabled.Load()
	SetQuotaCooldownDisabled(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(previous) })
}

func TestExecuteProviderRetry_Transient503UsesSameCredentialWait(t *testing.T) {
	setTransientCooldownSeconds(t, 0)
	clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))}
	model := "provider-retry-503-min"
	manager := newProviderRetryManager(1, 0, 0, time.Second)
	manager.SetMinRetryInterval(5 * time.Second)
	manager.SetContinuityClockForTest(clock)
	providerA := model + "-a"
	providerB := model + "-b"
	authA := &Auth{ID: model + "-auth-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: model + "-auth-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	var callsA int
	manager.RegisterExecutor(&providerRetryScriptExecutor{
		provider: providerA,
		log:      log,
		onCall: func(string, int) error {
			callsA++
			if callsA == 1 {
				return &retryAfterStatusError{status: http.StatusServiceUnavailable, message: "unavailable", retryAfter: 60 * time.Second}
			}
			return nil
		},
	})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
	resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatalf("Execute() error = %v calls %v", err, log.snapshot())
	}
	if string(resp.Payload) != authA.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authA.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID})
	requireNearWaits(t, clock.waits(), 60*time.Second)
}

func TestRearmSameProviderCredentialHonorsWireDeadlineAtProducerExit(t *testing.T) {
	const model = "pilot-test"
	for _, tc := range []struct {
		source string
		want   time.Duration
	}{
		{"retry_after", time.Minute},
		{"local_backoff", time.Minute - 500*time.Microsecond},
	} {
		t.Run(tc.source, func(t *testing.T) {
			ctx := WithRequestBudget(t.Context())
			requestBudgetFromContext(ctx).persistentRetry = true
			m := NewManager(nil, nil, nil)
			clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Now())}
			m.SetContinuityClockForTest(clock)
			auth, err := m.Register(ctx, &Auth{ID: "pilot-retry", Provider: "codex", Status: StatusActive})
			if err != nil {
				t.Fatal(err)
			}
			route := m.scheduledRouteIdentity(auth, model)
			m.providerSchedulingUse.backoff = map[string]persistentRouteBackoff{
				route: {at: clock.Now().Add(time.Minute), source: tc.source},
			}
			gate := newProviderRetryGate(1, time.Second)
			gate.routeModel = model
			remaining := time.Minute - 500*time.Microsecond
			gate.noteTransient(auth.ID, &remaining)
			tried := map[string]struct{}{auth.ID: {}, route: {}}
			again, err := m.rearmSameProviderCredential(ctx, gate, tried, model)
			if !again || err != nil || len(tried) != 0 {
				t.Fatalf("again=%v err=%v tried=%v", again, err, tried)
			}
			if waits := clock.waits(); len(waits) != 1 || waits[0] != tc.want {
				t.Fatalf("waits=%v, want one wait of %s", waits, tc.want)
			}
		})
	}
}

func TestRearmSameProviderCredentialCanceledContextDoesNotRearm(t *testing.T) {
	disableTransientCooldown(t)
	manager := NewManager(nil, nil, nil)
	const authID = "rearm-cancel-auth"
	gate := newProviderRetryGate(1, time.Hour)
	gate.lock = authID
	tried := map[string]struct{}{authID: {}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	again, err := manager.rearmSameProviderCredential(ctx, gate, tried, "model")
	if again || err != context.Canceled {
		t.Fatalf("again=%v err=%v, want false and context.Canceled", again, err)
	}
	if _, ok := tried[authID]; !ok {
		t.Fatal("canceled context removed the tried credential")
	}
	if gate.released || gate.bypassLimit || gate.onlyAuthID != "" {
		t.Fatalf("canceled context rearmed the gate: released=%v bypass=%v pin=%q", gate.released, gate.bypassLimit, gate.onlyAuthID)
	}
}

func TestProviderRetryTraceDoesNotExhaustLongRetryAfter(t *testing.T) {
	setTransientCooldownSeconds(t, 0)
	model := "provider-retry-after-waited"
	manager := newProviderRetryManager(1, 0, 0, 3*time.Second)
	manager.SetMinRetryInterval(0)
	cfg := &internalconfig.Config{ProviderTransientRetries: 1}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingShadow
	manager.SetConfig(cfg)
	clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))}
	manager.SetContinuityClockForTest(clock)
	providerA := model + "-a"
	providerB := model + "-b"
	authA := &Auth{ID: model + "-auth-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: model + "-auth-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{
		provider: providerA,
		log:      log,
		onCall: func(string, int) error {
			return &retryAfterStatusError{status: http.StatusBadGateway, message: "bad gateway", retryAfter: 10 * time.Second}
		},
	})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
	ctx := WithRequestBudget(WithProviderSchedulingCaller(context.Background(), "fixture", "retry-after"))
	id := manager.StartRoutingTrace(ctx, model, model)
	if id == "" {
		t.Fatal("routing trace was not started")
	}
	resp, err := manager.Execute(ctx, []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if string(resp.Payload) != authB.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authB.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authA.ID, authB.ID})
	requireNearWaits(t, clock.waits(), 10*time.Second)
	trace, ok := manager.RoutingTrace(id)
	if !ok {
		t.Fatal("routing trace missing")
	}
	if trace.ProviderSwitchReason == "provider_retry_after_exceeded" {
		t.Fatalf("long Retry-After exhausted the provider: %+v", trace)
	}
	if trace.ProviderSwitchReason != providerSwitchRetriesExhausted {
		t.Fatalf("switch reason = %q, want %s", trace.ProviderSwitchReason, providerSwitchRetriesExhausted)
	}
}

func TestExecuteProviderRetry_SameProviderSiblingRetriesSameCredential(t *testing.T) {
	setTransientCooldownSeconds(t, 0)
	clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))}
	model := "provider-retry-sibling-same-cred"
	manager := newProviderRetryManager(2, 0, 0, 0)
	manager.SetMinRetryInterval(5 * time.Second)
	manager.SetContinuityClockForTest(clock)
	provider := "provider-retry-siblings"
	high := &Auth{ID: "sibling-high", Provider: provider, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	low := &Auth{ID: "sibling-low", Provider: provider, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, high, model)
	registerProviderRetryAuth(t, manager, low, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{
		provider: provider,
		log:      log,
		onCall: func(id string, call int) error {
			if id == high.ID && call <= 3 {
				return &retryAfterStatusError{status: http.StatusBadGateway, message: "bad gateway", retryAfter: 60 * time.Second}
			}
			return nil
		},
	})
	resp, err := manager.Execute(context.Background(), []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if string(resp.Payload) != low.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, low.ID, log.snapshot())
	}
	// 1+n=3 same-credential transient attempts, then the sibling key.
	requireCallOrder(t, log.snapshot(), []string{high.ID, high.ID, high.ID, low.ID})
	requireNearWaits(t, clock.waits(), 60*time.Second, 60*time.Second)
}

func TestExecuteProviderRetry_DifferentCredentialAfterExhaustDoesNotWait(t *testing.T) {
	setTransientCooldownSeconds(t, 0)
	clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))}
	model := "provider-retry-different-credential"
	// n=0: first transient failure releases the stay and moves to the sibling
	// without a same-credential wait.
	manager := newProviderRetryManager(0, 0, 0, 0)
	manager.SetMinRetryInterval(5 * time.Second)
	manager.SetContinuityClockForTest(clock)
	provider := "provider-retry-siblings-n0"
	high := &Auth{ID: "sibling-n0-high", Provider: provider, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	low := &Auth{ID: "sibling-n0-low", Provider: provider, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, high, model)
	registerProviderRetryAuth(t, manager, low, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{
		provider: provider,
		log:      log,
		onCall: func(id string, call int) error {
			if id == high.ID && call == 1 {
				return &retryAfterStatusError{status: http.StatusBadGateway, message: "bad gateway", retryAfter: 60 * time.Second}
			}
			return nil
		},
	})
	resp, err := manager.Execute(context.Background(), []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if string(resp.Payload) != low.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, low.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{high.ID, low.ID})
	if waits := clock.waits(); len(waits) != 0 {
		t.Fatalf("waits = %v, want none", waits)
	}
}

func TestExecuteProviderRetry_DifferentProviderDoesNotWait(t *testing.T) {
	setTransientCooldownSeconds(t, 0)
	clock := &recordingContinuityClock{base: newFakeContinuityClock(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))}
	model := "provider-retry-different-provider"
	manager := newProviderRetryManager(0, 0, 0, 0)
	manager.SetMinRetryInterval(5 * time.Second)
	manager.SetContinuityClockForTest(clock)
	providerA := model + "-a"
	providerB := model + "-b"
	authA := &Auth{ID: model + "-auth-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: model + "-auth-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{
		provider: providerA,
		log:      log,
		onCall: func(string, int) error {
			return &retryAfterStatusError{status: http.StatusBadGateway, message: "bad gateway", retryAfter: 60 * time.Second}
		},
	})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
	resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if string(resp.Payload) != authB.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authB.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authB.ID})
	if waits := clock.waits(); len(waits) != 0 {
		t.Fatalf("waits = %v, want none", waits)
	}
}

func TestExecuteProviderRetry_NonTransientDoesNotConsume(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		wantB  bool
		status int
	}{
		{name: "quota", err: &Error{HTTPStatus: http.StatusTooManyRequests, Message: `{"error":{"code":"insufficient_quota","message":"no credits"}}`}, wantB: true},
		{name: "401", err: &Error{HTTPStatus: http.StatusUnauthorized, Message: "unauthorized"}, wantB: true},
		{name: "402", err: &Error{HTTPStatus: http.StatusPaymentRequired, Message: "payment required"}, wantB: true},
		{name: "403", err: &Error{HTTPStatus: http.StatusForbidden, Message: "forbidden"}, wantB: true},
		{name: "400-invalid", err: &Error{HTTPStatus: http.StatusBadRequest, Message: "bad input"}, status: http.StatusBadRequest},
		{name: "scheduler-reject", err: wrapSchedulerRejectError(&Error{HTTPStatus: http.StatusBadGateway, Message: "rejected"}), wantB: true},
		{name: "admission", err: &cliproxyexecutor.InferenceAdmissionError{}, wantB: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			disableTransientCooldown(t)
			model := strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
			manager := newProviderRetryManager(5, 0, 0, time.Hour)
			providerA := model + "-a"
			providerB := model + "-b"
			authA := &Auth{ID: model + "-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
			authB := &Auth{ID: model + "-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
			registerProviderRetryAuth(t, manager, authA, model)
			registerProviderRetryAuth(t, manager, authB, model)
			log := &providerRetryLog{}
			manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerA, log: log, onCall: func(string, int) error { return tc.err }})
			manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
			resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
			got := log.snapshot()
			if !tc.wantB {
				if err == nil || statusCodeFromError(err) != tc.status {
					t.Fatalf("error = %v, want status %d", err, tc.status)
				}
				requireCallOrder(t, got, []string{authA.ID})
				return
			}
			if err != nil {
				t.Fatalf("Execute() error = %v, calls %v", err, got)
			}
			if string(resp.Payload) != authB.ID {
				t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authB.ID, got)
			}
			requireCallOrder(t, got, []string{authA.ID, authB.ID})
		})
	}
}

func TestExecuteProviderRetry_Plain429ConsumesSameProviderRetries(t *testing.T) {
	disableTransientCooldown(t)
	model := "provider-retry-plain-429"
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	providerA := model + "-a"
	providerB := model + "-b"
	authA := &Auth{ID: model + "-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: model + "-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerA, log: log, onCall: func(string, int) error {
		return &Error{HTTPStatus: http.StatusTooManyRequests, Message: "slow down"}
	}})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
	resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatalf("Execute() error = %v calls %v", err, log.snapshot())
	}
	if string(resp.Payload) != authB.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authB.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), append(repeatIDs(authA.ID, 3), authB.ID))
}

func TestExecuteProviderRetry_Empty404ConsumesSameCredentialRetries(t *testing.T) {
	disableTransientCooldown(t)
	model := "provider-retry-empty-404"
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	providerA := model + "-a"
	providerB := model + "-b"
	authA := &Auth{ID: model + "-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: model + "-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerA, log: log, onCall: func(string, int) error {
		return &Error{HTTPStatus: http.StatusNotFound, Message: ""}
	}})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
	resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatalf("Execute() error = %v calls %v", err, log.snapshot())
	}
	if string(resp.Payload) != authB.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authB.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), append(repeatIDs(authA.ID, 3), authB.ID))
}

func TestExecuteProviderRetry_CancelAndDisabledDoNotRetry(t *testing.T) {
	t.Run("cancel", func(t *testing.T) {
		disableTransientCooldown(t)
		model := "provider-retry-cancel"
		manager := newProviderRetryManager(5, 0, 0, time.Hour)
		providerA := model + "-a"
		providerB := model + "-b"
		authA := &Auth{ID: model + "-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
		authB := &Auth{ID: model + "-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
		registerProviderRetryAuth(t, manager, authA, model)
		registerProviderRetryAuth(t, manager, authB, model)
		log := &providerRetryLog{}
		ctx, cancel := context.WithCancel(context.Background())
		manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerA, log: log, onCall: func(string, int) error {
			cancel()
			return &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
		}})
		manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
		_, err := manager.Execute(ctx, []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
		if err == nil {
			t.Fatal("expected cancel")
		}
		requireCallOrder(t, log.snapshot(), []string{authA.ID})
	})
	t.Run("disabled", func(t *testing.T) {
		disableTransientCooldown(t)
		model := "provider-retry-disabled"
		manager := newProviderRetryManager(5, 0, 0, time.Hour)
		providerA := model + "-a"
		providerB := model + "-b"
		authA := &Auth{ID: model + "-a", Provider: providerA, Status: StatusDisabled, Disabled: true, Attributes: map[string]string{"priority": "100"}}
		authB := &Auth{ID: model + "-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
		registerProviderRetryAuth(t, manager, authA, model)
		registerProviderRetryAuth(t, manager, authB, model)
		log := &providerRetryLog{}
		manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerA, log: log, onCall: func(string, int) error {
			return &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
		}})
		manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
		resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if string(resp.Payload) != authB.ID {
			t.Fatalf("payload = %q, want %s", resp.Payload, authB.ID)
		}
		requireCallOrder(t, log.snapshot(), []string{authB.ID})
	})
}

func TestExecuteProviderRetry_MaxCredentialsCountsDistinctOnly(t *testing.T) {
	disableTransientCooldown(t)
	model := "provider-retry-distinct-credentials"
	manager := newProviderRetryManager(2, 0, 1, time.Hour)
	provider := "provider-retry-distinct"
	high := &Auth{ID: "distinct-high", Provider: provider, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	low := &Auth{ID: "distinct-low", Provider: provider, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, high, model)
	registerProviderRetryAuth(t, manager, low, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: provider, log: log, failRemaining: map[string]int{high.ID: 9, low.ID: 9}})
	_, err := manager.Execute(context.Background(), []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err == nil {
		t.Fatal("expected terminal error")
	}
	requireCallOrder(t, log.snapshot(), repeatIDs(high.ID, 3))
}

func TestExecuteProviderRetry_RebindOnNeverStaysOnProvider(t *testing.T) {
	disableTransientCooldown(t)
	model := "provider-retry-rebind-never"
	manager := NewManager(nil, nil, nil)
	manager.SetConfig(&internalconfig.Config{ProviderTransientRetries: 2})
	manager.SetUpstreamErrorRetryLimit(0)
	manager.SetRetryConfig(0, time.Hour, 0)
	affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &FillFirstSelector{},
		TTL:      time.Hour,
		RebindOn: SessionAffinityRebindOnNever,
	})
	t.Cleanup(affinity.Stop)
	manager.SetSelector(affinity)
	providerA := "provider-retry-rebind-a"
	providerB := "provider-retry-rebind-b"
	authA := &Auth{ID: "rebind-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "rebind-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	var armed bool
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerA, log: log, onCall: func(string, int) error {
		if armed {
			return &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
		}
		return nil
	}})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
	opts := cliproxyexecutor.Options{Headers: http.Header{"Session-Id": []string{"rebind-never-session"}}}
	resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, opts)
	if err != nil || string(resp.Payload) != authA.ID {
		t.Fatalf("bind = %q err=%v", resp.Payload, err)
	}
	armed = true
	log.order = nil
	_, err = manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, opts)
	if err == nil {
		t.Fatal("expected terminal error")
	}
	requireCallOrder(t, log.snapshot(), repeatIDs(authA.ID, 3))
}

func TestExecuteProviderRetry_InFlightKeepsStartingCount(t *testing.T) {
	disableTransientCooldown(t)
	model := "provider-retry-inflight"
	manager := newProviderRetryManager(2, 0, 0, time.Hour)
	providerA := "provider-retry-inflight-a"
	providerB := "provider-retry-inflight-b"
	authA := &Auth{ID: "inflight-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "inflight-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerA, log: log, onCall: func(_ string, call int) error {
		if call == 1 {
			manager.SetConfig(&internalconfig.Config{ProviderTransientRetries: 0})
		}
		if call < 3 {
			return &Error{HTTPStatus: http.StatusBadGateway, Message: "bad gateway"}
		}
		return nil
	}})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
	resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if string(resp.Payload) != authA.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authA.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), repeatIDs(authA.ID, 3))
	if got := manager.ProviderTransientRetries(); got != 0 {
		t.Fatalf("later reader = %d, want 0", got)
	}
}

func TestExecuteProviderRetry_EnforceMatchesLegacySweep(t *testing.T) {
	disableTransientCooldown(t)
	model := "provider-retry-enforce"
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	cfg := &internalconfig.Config{ProviderTransientRetries: 2}
	cfg.Routing.ProviderScheduling.Mode = internalconfig.ProviderSchedulingEnforce
	manager.SetConfig(cfg)
	manager.SetUpstreamErrorRetryLimit(0)
	manager.SetRetryConfig(0, time.Hour, 0)
	providerA := "provider-retry-enforce-a"
	providerB := "provider-retry-enforce-b"
	authA := &Auth{ID: "enforce-a", Provider: providerA, Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "enforce-b", Provider: providerB, Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerA, log: log, failRemaining: map[string]int{authA.ID: 2}})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: providerB, log: log})
	resp, err := manager.Execute(context.Background(), []string{providerA, providerB}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatalf("Execute() error = %v calls %v", err, log.snapshot())
	}
	if string(resp.Payload) != authA.ID {
		t.Fatalf("payload = %q, want %s; calls %v", resp.Payload, authA.ID, log.snapshot())
	}
	requireCallOrder(t, log.snapshot(), repeatIDs(authA.ID, 3))
}

func TestExecuteProviderRetry_RequestRetryStillAddsSweepsWhenNIsZero(t *testing.T) {
	disableTransientCooldown(t)
	model := "provider-retry-request-retry"
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{ProviderTransientRetries: 0})
	manager.SetRetryConfig(1, time.Hour, 0)
	provider := "provider-retry-request-retry"
	authA := &Auth{ID: "request-retry-a", Provider: provider, Status: StatusActive}
	registerProviderRetryAuth(t, manager, authA, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: provider, log: log, failRemaining: map[string]int{authA.ID: 9}})
	_, err := manager.Execute(context.Background(), []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err == nil {
		t.Fatal("expected terminal error")
	}
	requireCallOrder(t, log.snapshot(), repeatIDs(authA.ID, 2))
}

func TestExecuteProviderRetry_UnlimitedRequestRetryStopsOnSuccess(t *testing.T) {
	disableTransientCooldown(t)
	const model = "provider-retry-unlimited"
	manager := newProviderRetryManager(0, -1, 0, time.Hour)
	authA := &Auth{ID: "unlimited-a", Provider: "provider-retry-unlimited-a", Status: StatusActive}
	registerProviderRetryAuth(t, manager, authA, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: authA.Provider, log: log, failRemaining: map[string]int{authA.ID: 3}})
	if _, err := manager.Execute(context.Background(), []string{authA.Provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); err != nil {
		t.Fatal(err)
	}
	requireCallOrder(t, log.snapshot(), repeatIDs(authA.ID, 4))
}

func TestExecuteProviderRetry_TerminalCredentialIsNotReselected(t *testing.T) {
	disableTransientCooldown(t)
	const model = "provider-retry-terminal-reselect"
	manager := newProviderRetryManager(0, -1, 0, time.Hour)
	authA := &Auth{ID: "terminal-a", Provider: "provider-retry-terminal-a", Status: StatusActive, Attributes: map[string]string{"priority": "100"}}
	authB := &Auth{ID: "terminal-b", Provider: "provider-retry-terminal-b", Status: StatusActive, Attributes: map[string]string{"priority": "10"}}
	registerProviderRetryAuth(t, manager, authA, model)
	registerProviderRetryAuth(t, manager, authB, model)
	log := &providerRetryLog{}
	manager.RegisterExecutor(&providerRetryScriptExecutor{
		provider: authA.Provider,
		log:      log,
		onCall:   func(string, int) error { return &Error{HTTPStatus: http.StatusUnauthorized, Message: "nope"} },
	})
	manager.RegisterExecutor(&providerRetryScriptExecutor{provider: authB.Provider, log: log, failRemaining: map[string]int{authB.ID: 2}})
	if _, err := manager.Execute(context.Background(), []string{authA.Provider, authB.Provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); err != nil {
		t.Fatal(err)
	}
	requireCallOrder(t, log.snapshot(), []string{authA.ID, authB.ID, authB.ID, authB.ID})
}

func TestReopenTransientRetryCredentialPreservesConcurrentCooldown(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	const authID, model = "retry-concurrent-cooldown-auth", "retry-concurrent-cooldown-model"
	registerProviderRetryAuth(t, manager, &Auth{ID: authID, Provider: "retry-concurrent-cooldown", Status: StatusActive}, model)
	observed, ok := manager.GetByID(authID)
	if !ok {
		t.Fatal("registered auth was not found")
	}
	concurrent := observed.Clone()
	concurrent.Status = StatusError
	concurrent.StatusMessage = "transient upstream error"
	concurrent.Unavailable = true
	concurrent.NextRetryAfter = time.Now().Add(time.Hour)
	if _, err := manager.Update(context.Background(), concurrent); err != nil {
		t.Fatalf("update auth with concurrent cooldown: %v", err)
	}
	if manager.reopenTransientRetryCredential(authID, observed.RegistrationEpoch, observed.Generation, model) {
		t.Fatal("reopened a credential after its shared generation changed")
	}
	current, ok := manager.GetByID(authID)
	if !ok {
		t.Fatal("auth disappeared after concurrent update")
	}
	if !current.Unavailable || !current.NextRetryAfter.After(time.Now()) {
		t.Fatalf("concurrent cooldown was cleared: unavailable=%v retry_after=%v", current.Unavailable, current.NextRetryAfter)
	}
}

type recordingContinuityClock struct {
	base *fakeContinuityClock
	mu   sync.Mutex
	seen []time.Duration
}

func (c *recordingContinuityClock) Now() time.Time { return c.base.Now() }

func (c *recordingContinuityClock) Wait(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	c.seen = append(c.seen, d)
	c.mu.Unlock()
	return c.base.Wait(ctx, d)
}

func (c *recordingContinuityClock) waits() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]time.Duration, len(c.seen))
	copy(out, c.seen)
	return out
}
