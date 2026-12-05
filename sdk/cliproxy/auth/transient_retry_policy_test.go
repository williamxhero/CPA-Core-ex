package auth

import (
	"net/http"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func TestConfiguredTransientRetryIntervalAndSelectionCooldown(t *testing.T) {
	const provider, model, id = "codex", "transient-policy-model", "transient-policy-auth"
	ctx := t.Context()
	m := NewManager(nil, nil, nil)
	old := transientErrorCooldownSeconds.Load()
	t.Cleanup(func() { transientErrorCooldownSeconds.Store(old) })
	cfg := &internalconfig.Config{}
	cfg.TransientErrorCooldownSeconds = 3
	m.SetConfig(cfg)
	SetTransientErrorCooldownSeconds(3)
	m.SetRetryConfig(10, time.Second, 0)
	m.SetUpstreamErrorRetryLimit(-1)
	m.RegisterExecutor(&mockCustomErrorExecutor{identifier: provider})
	registerQuotaSelectionModel(t, provider, model, id)
	registerQuotaSelectionAuths(t, m, &Auth{ID: id, Provider: provider})
	retry := func(err error) (time.Duration, bool) {
		return m.shouldRetryAfterErrorWithAttempted(ctx, executor.Options{}, err, 0, []string{provider}, model, time.Second, -1, -1, nil)
	}
	cause := &Error{HTTPStatus: http.StatusBadGateway, Message: "temporary upstream rejection"}
	t.Run("actual upstream failure", func(t *testing.T) {
		if wait, ok := retry(cause); !ok || wait != 3*time.Second {
			t.Fatalf("unhinted 502 wait = %v, retry = %t", wait, ok)
		}
		for _, hint := range []time.Duration{time.Second, 6 * time.Minute} {
			if wait, ok := retry(persistentRetryHint{cause, hint}); !ok || wait != hint {
				t.Fatalf("hint %v: wait = %v, retry = %t", hint, wait, ok)
			}
		}
	})
	t.Run("new request waits for transient route", func(t *testing.T) {
		for _, hint := range []time.Duration{0, 6 * time.Minute} {
			result := Result{AuthID: id, Provider: provider, Model: model, Error: cause}
			want := 3 * time.Second
			if hint > 0 {
				result.RetryAfter = &hint
				want = hint
			}
			m.MarkResult(ctx, result)
			_, err := m.SelectAuth(ctx, provider, model, executor.Options{})
			if err == nil {
				t.Fatal("SelectAuth succeeded during cooldown")
			}
			wait, ok := retry(err)
			if !ok || wait <= want-time.Second || wait > want {
				t.Fatalf("hint %v: cold route wait = %v, retry = %t; selector error: %v", hint, wait, ok, err)
			}
		}
	})
	t.Run("no eligible route stops", func(t *testing.T) {
		if _, err := m.Update(ctx, &Auth{ID: id, Provider: provider, Disabled: true, Status: StatusDisabled}); err != nil {
			t.Fatal(err)
		}
		_, err := m.SelectAuth(ctx, provider, model, executor.Options{})
		if err == nil {
			t.Fatal("SelectAuth succeeded for a disabled route")
		}
		if wait, ok := retry(err); ok {
			t.Fatalf("disabled route retried after %v", wait)
		}
		if wait, ok := m.retryAfterSelectionFailure(ctx, executor.Options{}, err, cause, 1, []string{provider}, model, time.Second, -1, -1, nil); ok {
			t.Fatalf("previous 502 revived disabled route after %v", wait)
		}
	})
}
