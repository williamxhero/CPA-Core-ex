package auth

import (
	"context"
	"net/http"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func newPersistentBackoffTest(t *testing.T, start time.Time) (*Manager, *fakeContinuityClock, *routeReservation, context.Context, func() RequestBudgetSnapshot) {
	t.Helper()
	clock := newFakeContinuityClock(start)
	m := NewManager(nil, nil, nil)
	m.SetConfig(&internalconfig.Config{})
	m.SetContinuityClockForTest(clock)
	ctx := WithFreshRequestBudget(t.Context())
	b := requestBudgetFromContext(ctx)
	b.mu.Lock()
	b.now = clock.Now
	b.mu.Unlock()
	r := &routeReservation{manager: m, persistentRoute: "route:persistent-test", ctx: ctx}
	return m, clock, r, ctx, func() RequestBudgetSnapshot {
		snapshot, _ := RequestBudgetSnapshotFromContext(ctx)
		return snapshot
	}
}

func TestPersistentRetryReservationReleasedBeforeRecheck(t *testing.T) {
	for _, temporary := range []bool{true, false} {
		name := "unchanged_local_failure"
		if temporary {
			name = "reservation_released"
		}
		t.Run(name, func(t *testing.T) {
			m, _, _, ctx, snapshot := newPersistentBackoffTest(t, time.Unix(1_800_000_000, 0))
			const resourceID = "fee222e4-6116-4cd5-9578-23265074d937"
			m.SetConfig(&internalconfig.Config{Routing: internalconfig.RoutingConfig{
				ProviderScheduling: internalconfig.ProviderSchedulingConfig{Resources: map[string]internalconfig.ProviderSchedulingResource{resourceID: {MaxConcurrent: 1}}},
			}})
			m.SetRetryConfig(1, 0, 1)
			m.RegisterExecutor(schedulerTestExecutor{provider: "codex"})
			a := &Auth{ID: t.Name(), Provider: "codex", Status: StatusActive, ResourceIdentity: &resource.Binding{Targets: []resource.Target{{ResourceID: resourceID}}}}
			if _, errRegister := m.Register(WithSkipPersist(ctx), a); errRegister != nil {
				t.Fatal(errRegister)
			}
			registry.GetGlobalRegistry().RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: persistentRetryPilotModel}})
			t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(a.ID) })
			b := requestBudgetFromContext(ctx)
			b.persistentRetry, b.persistentLimit, b.Attempts, b.UpstreamCategory = true, -1, 1, string(upstreamCategoryTransient)
			providers := []string{"codex"}
			req := executor.Request{Model: persistentRetryPilotModel}
			opts := executor.Options{Metadata: map[string]any{}}
			calls := 0
			result, err := runScheduledExecution(m, ctx, providers, req, opts, nil, func(ctx context.Context, opts executor.Options, _, _ int, _ *int) (string, error) {
				calls++
				if calls == 1 {
					return "", markUpstreamExecutionAttemptWithProvider(persistentTestFailure(), "codex")
				}
				if !temporary {
					return "", newNoAvailableRouteError(req.Model)
				}
				if calls == 2 {
					otherOpts := executor.Options{Metadata: map[string]any{}}
					if _, _, _, errPick := m.pickScheduledRoute(t.Context(), providers, req.Model, otherOpts, nil); errPick != nil {
						t.Fatal(errPick)
					}
					other := takeRouteReservation(otherOpts)
					if other == nil {
						t.Fatal("other request did not reserve the slot")
					}
					_, _, _, errPick := m.pickScheduledRoute(ctx, providers, req.Model, opts, nil)
					other.release()
					if _, ok := errPick.(scheduledUnavailablePick); !ok {
						t.Fatalf("expected temporary pick miss, got %v", errPick)
					}
					return "", errPick
				}
				return "recovered", nil
			})
			if temporary && (err != nil || result != "recovered" || calls != 3 || snapshot().Round != 1) {
				t.Fatalf("released slot did not recover in the same round: result=%q err=%v calls=%d accounting=%+v", result, err, calls, snapshot())
			}
			if !temporary && (err == nil || calls != 2 || snapshot().RetryStopReason != "local_dispatch_rejected") {
				t.Fatalf("unchanged local rejection must not retry: err=%v calls=%d accounting=%+v", err, calls, snapshot())
			}
		})
	}
}

func TestPersistentRetryCooldownExpiresBetweenPickAndRecheck(t *testing.T) {
	m, clock, _, ctx, snapshot := newPersistentBackoffTest(t, time.Now())
	m.RegisterExecutor(schedulerTestExecutor{provider: "codex"})
	a := &Auth{ID: t.Name(), Provider: "codex", Status: StatusActive, ModelStates: map[string]*ModelState{persistentRetryPilotModel: {Unavailable: true, NextRetryAfter: clock.Now().Add(time.Minute)}}}
	if _, err := m.Register(WithSkipPersist(ctx), a); err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(a.ID, "codex", []*registry.ModelInfo{{ID: persistentRetryPilotModel}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(a.ID) })
	b := requestBudgetFromContext(ctx)
	b.persistentRetry, b.persistentLimit = true, -1
	req := executor.Request{Model: persistentRetryPilotModel}
	providers := []string{"codex"}
	calls := 0
	_, err := runScheduledExecution(m, ctx, providers, req, executor.Options{Metadata: map[string]any{}}, nil, func(ctx context.Context, opts executor.Options, _, _ int, _ *int) (string, error) {
		calls++
		_, _, _, errPick := m.pickScheduledRoute(ctx, providers, req.Model, opts, nil)
		if calls == 1 {
			if _, ok := errPick.(scheduledUnavailablePick); !ok {
				t.Fatalf("expected cooldown miss, got %v", errPick)
			}
			clock.Advance(time.Minute)
		}
		if r := takeRouteReservation(opts); r != nil {
			r.release()
		}
		return "", errPick
	})
	if err != nil || calls != 2 || snapshot().ActiveWait != 0 {
		t.Fatalf("expiry without notification: calls=%d err=%v budget=%+v", calls, err, snapshot())
	}
}

func TestManagerPilotFirstSendAtCooldownEdge(t *testing.T) {
	m, upstream := setupForceMappingManager(t, "codex", "upstream-fixture", persistentRetryPilotModel)
	cfg := &internalconfig.Config{}
	cfg.Routing.ProviderScheduling = internalconfig.ProviderSchedulingConfig{Mode: "enforce", PersistentRetryModels: []string{persistentRetryPilotModel}}
	m.SetConfig(cfg)
	clock := newFakeContinuityClock(time.Now())
	m.SetContinuityClockForTest(clock)
	a, _ := m.GetByID("codex-force-mapping-auth")
	a.Unavailable = true
	a.NextRetryAfter = clock.Now().Add(time.Minute)
	a.ModelStates = map[string]*ModelState{persistentRetryPilotModel: {Unavailable: true, NextRetryAfter: a.NextRetryAfter}, "upstream-fixture": {Unavailable: true, NextRetryAfter: a.NextRetryAfter}}
	if _, errUpdate := m.Update(WithSkipPersist(t.Context()), a); errUpdate != nil {
		t.Fatal(errUpdate)
	}
	crossed := false
	ctx := WithSchedulingDecisionObserver(t.Context(), func(d SchedulingDecision) {
		if !crossed && d.Counts.Available == 0 {
			crossed = true
			clock.Advance(time.Minute)
		}
	})
	s, err := m.ExecuteStream(ctx, []string{"codex"}, executor.Request{Model: persistentRetryPilotModel}, executor.Options{Stream: true, SourceFormat: sdktranslator.FormatOpenAIResponse, Metadata: map[string]any{executor.RequestPathMetadataKey: "/v1/responses"}})
	if err != nil {
		t.Fatal(err)
	}
	for chunk := range s.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
	}
	if !crossed || len(upstream.StreamModels()) != 1 {
		t.Fatalf("crossed=%v upstream=%v", crossed, upstream.StreamModels())
	}
}

func TestManagerPilotFirstSendAtRecoveryCapacityEdge(t *testing.T) {
	for _, cross := range []bool{false, true} {
		name := "wait_for_timer"
		if cross {
			name = "threshold_between_pick_and_recheck"
		}
		t.Run(name, func(t *testing.T) {
			m, upstream := setupForceMappingManager(t, "codex", "upstream-fixture", persistentRetryPilotModel)
			const id = "fee222e4-6116-4cd5-9578-23265074d937"
			cfg := &internalconfig.Config{}
			cfg.Routing.ProviderScheduling = internalconfig.ProviderSchedulingConfig{Mode: "enforce", PersistentRetryModels: []string{persistentRetryPilotModel}, Resources: map[string]internalconfig.ProviderSchedulingResource{id: {MaxConcurrent: 3}}}
			m.SetConfig(cfg)
			clock := newFakeContinuityClock(time.Now().Add(-2 * time.Minute))
			m.SetContinuityClockForTest(clock)
			a, _ := m.GetByID("codex-force-mapping-auth")
			a.ResourceIdentity = &resource.Binding{Targets: []resource.Target{{ResourceID: id}}}
			if _, err := m.Update(WithSkipPersist(t.Context()), a); err != nil {
				t.Fatal(err)
			}
			providers := []string{"codex"}
			pick := func() *routeReservation {
				ctx := WithFreshRequestBudget(t.Context())
				b := requestBudgetFromContext(ctx)
				b.persistentRetry, b.persistentLimit, b.now = true, -1, clock.Now
				opts := executor.Options{Metadata: map[string]any{}}
				if _, _, _, err := m.pickScheduledRoute(ctx, providers, persistentRetryPilotModel, opts, nil); err != nil {
					t.Fatal(err)
				}
				return takeRouteReservation(opts)
			}
			fault := pick()
			fault.notePersistentFailure(fault.ctx, persistentTestFailure())
			fault.release()
			clock.Advance(2 * time.Second)
			for range 3 {
				success := pick()
				success.completePersistentProbe()
				success.release()
			}
			// Fill both validation slots. Neither holder returns a result or wakes the new request.
			for range 2 {
				hold := pick()
				defer hold.release()
			}
			edge := clock.Now().Add(time.Minute)
			clock.Advance(time.Minute - time.Millisecond)
			misses := 0
			ctx := WithSchedulingDecisionObserver(t.Context(), func(d SchedulingDecision) {
				if d.Counts.Available == 0 {
					misses++
					if cross && misses == 1 {
						clock.Advance(time.Millisecond)
					}
				}
			})
			s, err := m.ExecuteStream(ctx, providers, executor.Request{Model: persistentRetryPilotModel}, executor.Options{Stream: true, SourceFormat: sdktranslator.FormatOpenAIResponse, Metadata: map[string]any{executor.RequestPathMetadataKey: "/v1/responses"}})
			if err != nil {
				t.Fatal(err)
			}
			for chunk := range s.Chunks {
				if chunk.Err != nil {
					t.Fatal(chunk.Err)
				}
			}
			if misses != 1 || !clock.Now().Equal(edge) || len(upstream.StreamModels()) != 1 {
				t.Fatalf("misses=%d time relative to threshold=%s sends=%v", misses, clock.Now().Sub(edge), upstream.StreamModels())
			}
		})
	}
}

func persistentTestFailure() error {
	return &Error{HTTPStatus: http.StatusBadGateway, Message: "temporary upstream rejection"}
}

func assertPersistentStepWait(t *testing.T, wait, base time.Duration) {
	t.Helper()
	if wait < base || wait > base+base/5 {
		t.Fatalf("wait = %v, want the %v step with up to 20%% jitter", wait, base)
	}
}

func assertPersistentBaseWait(t *testing.T, wait time.Duration) {
	t.Helper()
	assertPersistentStepWait(t, wait, time.Second)
}

func attachPersistentTestProbe(m *Manager, r *routeReservation) {
	m.providerSchedulingUse.mu.Lock()
	state := m.providerSchedulingUse.backoff[r.persistentRoute]
	state.probe = r
	r.faultGeneration = state.generation
	m.providerSchedulingUse.pilotInUse = map[string]int{r.persistentRoute: 1}
	m.providerSchedulingUse.backoff[r.persistentRoute] = state
	m.providerSchedulingUse.mu.Unlock()
}

func persistentBackoffEntry(m *Manager, routeID string) bool {
	m.providerSchedulingUse.mu.Lock()
	defer m.providerSchedulingUse.mu.Unlock()
	_, ok := m.providerSchedulingUse.backoff[routeID]
	return ok
}

func TestPersistentRouteBackoffEscalatesForLiveRoute(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	m, clock, r, ctx, snapshot := newPersistentBackoffTest(t, start)
	live := map[string]struct{}{r.persistentRoute: {}}

	r.notePersistentFailure(ctx, persistentTestFailure())
	assertPersistentBaseWait(t, snapshot().UpstreamRetryAt.Sub(start))

	clock.Advance(2 * time.Second)
	m.providerSchedulingUse.mu.Lock()
	m.providerSchedulingUse.pruneStalePersistentBackoffLocked(live, clock.Now())
	m.providerSchedulingUse.mu.Unlock()
	r.notePersistentFailure(ctx, persistentTestFailure())
	assertPersistentStepWait(t, snapshot().UpstreamRetryAt.Sub(clock.Now()), 2*time.Second)

	clock.Advance(3 * time.Second)
	m.providerSchedulingUse.mu.Lock()
	m.providerSchedulingUse.pruneStalePersistentBackoffLocked(live, clock.Now())
	m.providerSchedulingUse.mu.Unlock()
	r.notePersistentFailure(ctx, persistentTestFailure())
	assertPersistentStepWait(t, snapshot().UpstreamRetryAt.Sub(clock.Now()), 4*time.Second)
}

type persistentRetryHint struct {
	error
	after time.Duration
}

func (e persistentRetryHint) RetryAfter() *time.Duration { return &e.after }
func (e persistentRetryHint) Unwrap() error              { return e.error }

func TestPersistentRouteBackoffUsesConfiguredTransientCooldownAndUpstreamHint(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	m, clock, r, ctx, snapshot := newPersistentBackoffTest(t, start)
	cfg := &internalconfig.Config{}
	cfg.TransientErrorCooldownSeconds = 3
	m.SetConfig(cfg)
	for i := range 12 {
		r.notePersistentFailure(ctx, persistentTestFailure())
		if got := snapshot().UpstreamRetryAt.Sub(clock.Now()); got != 3*time.Second {
			t.Fatalf("failure %d: wait = %v, want 3s", i+1, got)
		}
		clock.Advance(3 * time.Second)
	}
	for _, hint := range []time.Duration{time.Second, 6 * time.Minute} {
		r.notePersistentFailure(ctx, persistentRetryHint{persistentTestFailure(), hint})
		state := snapshot()
		if got := state.UpstreamRetryAt.Sub(clock.Now()); got != hint || state.UpstreamRetrySource != "retry_after" {
			t.Fatalf("hint %v: wait = %v, source = %q", hint, got, state.UpstreamRetrySource)
		}
		clock.Advance(hint)
	}
}

func TestPersistentRouteBackoffDropsStaleRouteEntry(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	m, clock, r, ctx, _ := newPersistentBackoffTest(t, start)
	r.notePersistentFailure(ctx, persistentTestFailure())
	clock.Advance(2 * time.Second)
	m.providerSchedulingUse.mu.Lock()
	m.providerSchedulingUse.pruneStalePersistentBackoffLocked(map[string]struct{}{}, clock.Now())
	m.providerSchedulingUse.mu.Unlock()
	if persistentBackoffEntry(m, r.persistentRoute) {
		t.Fatal("elapsed entry for a route outside the candidate pool was kept")
	}
}

func TestPersistentRouteBackoffKeepsLiveElapsedEntry(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	m, clock, r, ctx, _ := newPersistentBackoffTest(t, start)
	r.notePersistentFailure(ctx, persistentTestFailure())
	clock.Advance(2 * time.Second)
	m.providerSchedulingUse.mu.Lock()
	m.providerSchedulingUse.pruneStalePersistentBackoffLocked(map[string]struct{}{r.persistentRoute: {}}, clock.Now())
	m.providerSchedulingUse.mu.Unlock()
	if !persistentBackoffEntry(m, r.persistentRoute) {
		t.Fatal("live route lost its half-open probe window")
	}
}

func TestPersistentRouteBackoffKeepsPendingProbeEntry(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	m, clock, r, ctx, _ := newPersistentBackoffTest(t, start)
	r.notePersistentFailure(ctx, persistentTestFailure())
	attachPersistentTestProbe(m, r)
	clock.Advance(2 * time.Second)
	m.providerSchedulingUse.mu.Lock()
	m.providerSchedulingUse.pruneStalePersistentBackoffLocked(map[string]struct{}{}, clock.Now())
	m.providerSchedulingUse.mu.Unlock()
	if !persistentBackoffEntry(m, r.persistentRoute) {
		t.Fatal("pending probe entry was pruned")
	}
}

func TestPersistentRouteBackoffReleasesProbeIntoVerification(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	m, clock, r, ctx, _ := newPersistentBackoffTest(t, start)
	r.notePersistentFailure(ctx, persistentTestFailure())
	attachPersistentTestProbe(m, r)

	clock.Advance(2 * time.Second)
	r.completePersistentProbe()
	r.release()
	state := m.providerSchedulingUse.backoff[r.persistentRoute]
	if state.probe != nil || state.successes != 1 || state.slotLimit() != 1 {
		t.Fatal("completed probe did not enter serial verification")
	}
}
