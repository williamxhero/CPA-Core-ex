package api

// fork-requirement: CORE-07
// fork-requirement: CORE-08
// fork-requirement: CORE-21

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/redisqueue"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	runtimeexecutor "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v8/sdk/access"
	fileauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/resource"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

const persistentPilotModel = "gpt-6.2-sol"
const persistentPilotPrimaryResource = "fee222e4-6116-4cd5-9578-23265074d937"
const persistentPilotChat = `{"model":"gpt-6.2-sol","stream":true,"messages":[{"role":"user","content":"hello"}]}`

type persistentPilotClock interface {
	Now() time.Time
	Wait(context.Context, time.Duration) error
}

func newPersistentPilotHTTP(t *testing.T, allowlist string, retries int, clock persistentPilotClock, upstream http.HandlerFunc, options ...ServerOption) *inventoryHarness {
	t.Helper()
	return newConfiguredPersistentPilotHTTP(t, allowlist, retries, clock, 1, "", upstream, options...)
}

func newConfiguredPersistentPilotHTTP(t *testing.T, allowlist string, retries int, clock persistentPilotClock, slots int, pilotYAML string, upstream http.HandlerFunc, options ...ServerOption) *inventoryHarness {
	t.Helper()
	return newPersistentPilotHTTPWithYAML(t, allowlist, retries, clock, slots, 1, pilotYAML, upstream, options...)
}

func newPersistentPilotHTTPWithYAML(t *testing.T, allowlist string, retries int, clock persistentPilotClock, slots, credentials int, pilotYAML string, upstream http.HandlerFunc, options ...ServerOption) *inventoryHarness {
	t.Helper()
	t.Setenv("MANAGEMENT_PASSWORD", "")
	caller := sha256.Sum256([]byte(sdkaccess.DefaultAccessProviderName + "\x00open"))
	other := sha256.Sum256([]byte(sdkaccess.DefaultAccessProviderName + "\x00second-pilot"))
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	yaml := fmt.Sprintf(`access:
  api-keys: [open, second-pilot, outside-pilot]
management:
  secret-key: test-password
oauth:
  auth-dir: %q
multimedia:
  disable-image-generation: true
routing:
  retry:
    max-retry-credentials: %d
    request-retry: %d
    provider-transient-retries: 0
  provider-scheduling:
    mode: enforce
    models: [gpt-6.2-sol, pilot-control-model]
    callers: [%x, %x]
    persistent-retry-models: %s
    resources:
      %q: {funding: subscription, max-concurrent: %d}
%s`, filepath.ToSlash(filepath.Join(dir, "auth")), credentials, retries, caller, other, allowlist, persistentPilotPrimaryResource, slots, pilotYAML)
	if errWrite := os.WriteFile(path, []byte(yaml), 0600); errWrite != nil {
		t.Fatal(errWrite)
	}
	cfg, errLoad := config.LoadConfig(path)
	if errLoad != nil {
		t.Fatal(errLoad)
	}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.SetConfig(cfg) // Same initial snapshot as the service builder.
	manager.SetContinuityClockForTest(clock)
	manager.RegisterExecutor(runtimeexecutor.NewCodexExecutor(cfg))
	s := NewServer(cfg, manager, sdkaccess.NewManager(), path, options...)
	f := &inventoryHarness{t: t, server: s, manager: manager}
	t.Cleanup(func() {
		if errStop := s.Stop(context.Background()); errStop != nil {
			t.Error(errStop)
		}
	})
	addPersistentPilotCodex(t, f, "primary", "20", upstream)
	return f
}

// useUniformProviderRetry installs the same-provider count, the same-credential
// minimum wait, and the outer sweep limit. A positive cooldownSeconds is the
// same-credential cooldown when cooling is enabled and Retry-After is absent.
// maxIntervalSeconds remains only the between-round ceiling. It does not cap
// Retry-After and it does not add a local wait. persistent-retry-* keys already
// in the file stay parsed and do not change this count or wait.
func useUniformProviderRetry(t *testing.T, f *inventoryHarness, n, cooldownSeconds, maxIntervalSeconds, upstreamLimit int) {
	t.Helper()
	cfg := f.server.cfg.CloneForRuntime()
	cfg.ProviderTransientRetries = n
	if cooldownSeconds > 0 {
		cfg.MinRetryInterval = cooldownSeconds
	}
	f.manager.SetConfig(cfg)
	ceiling := time.Duration(0)
	if maxIntervalSeconds > 0 {
		ceiling = time.Duration(maxIntervalSeconds) * time.Second
	}
	f.manager.SetRetryConfig(cfg.RequestRetry, ceiling, cfg.MaxRetryCredentials)
	floor := time.Duration(0)
	if cooldownSeconds > 0 {
		floor = time.Duration(cooldownSeconds) * time.Second
	}
	f.manager.SetMinRetryInterval(floor)
	f.manager.SetUpstreamErrorRetryLimit(upstreamLimit)
	coreauth.SetTransientErrorCooldownSeconds(cooldownSeconds)
	t.Cleanup(func() { coreauth.SetTransientErrorCooldownSeconds(0) })
}

func addPersistentPilotCodex(t *testing.T, f *inventoryHarness, name, priority string, upstream http.HandlerFunc) string {
	t.Helper()
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/responses" {
			t.Errorf("unexpected upstream request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		upstream(w, r)
	}))
	t.Cleanup(target.Close)
	id := t.Name() + "/" + name
	a := &coreauth.Auth{ID: id, Provider: "codex", Status: coreauth.StatusActive,
		Attributes: map[string]string{"base_url": target.URL, "api_key": "test-CANARY", "priority": priority}}
	if name == "primary" {
		a.ResourceIdentity = &resource.Binding{Targets: []resource.Target{{ResourceID: persistentPilotPrimaryResource}}}
	}
	if _, err := f.manager.Register(coreauth.WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: persistentPilotModel}, {ID: "pilot-control-model"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	return id
}

func callPersistentPilot(ctx context.Context, f *inventoryHarness, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	servePersistentPilot(ctx, f, w, path, body, "open")
	return w
}

func servePersistentPilot(ctx context.Context, f *inventoryHarness, w http.ResponseWriter, path, body, key string) {
	r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)).WithContext(ctx)
	r.Header.Set("Authorization", "Bearer "+key)
	r.Header.Set("Content-Type", "application/json")
	f.server.engine.ServeHTTP(w, r)
}

func persistentPilotStart(w http.ResponseWriter, id string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	writePilotEvent(w, `{"type":"response.created","response":{"created_at":1712345678,"status":"in_progress"}}`, "response.id", id)
	writePilotEvent(w, `{"type":"response.in_progress","response":{"status":"in_progress"}}`, "response.id", id)
	w.(http.Flusher).Flush()
}

func persistentPilotFail(w http.ResponseWriter, id string) {
	writePilotEvent(w, `{"type":"response.failed","response":{"status":"failed","error":{"code":"upstream_unavailable","message":"RAW-FAILURE-CANARY"}}}`, "response.id", id)
}

func persistentPilotSucceed(w http.ResponseWriter, text string) {
	persistentPilotSucceedWithID(w, "resp-success", text)
}

func persistentPilotSucceedWithID(w http.ResponseWriter, id, text string) {
	writePilotEvent(w, `{"type":"response.output_text.delta","output_index":0,"content_index":0}`, "delta", text)
	writePilotEvent(w, `{"type":"response.completed","response":{"status":"completed","output":[]}}`, "response.id", id)
}

func writePilotEvent(w http.ResponseWriter, fixture, path, value string) {
	fmt.Fprintf(w, "data: %s\n\n", setPilotFixtureField(fixture, path, value))
}

func setPilotFixtureField(fixture, path, value string) string {
	doc := ojson.NewDocString(fixture)
	_ = doc.Set(path, value)
	return doc.String()
}

func pilotFixtureWithContent(fixture, text string) string {
	path := "input"
	if ojson.Get(fixture, "messages").Exists() {
		path = "messages.0.content"
	}
	return setPilotFixtureField(fixture, path, text)
}

type pilotCloseErrorBody struct{ io.ReadCloser }

func (body pilotCloseErrorBody) Close() error {
	if errClose := body.ReadCloser.Close(); errClose != nil {
		return errClose
	}
	return fmt.Errorf("raw upstream cleanup: CLOSE-CANARY")
}

func TestProviderSchedulingPersistentPilotCleanupCapture(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	logger := log.StandardLogger()
	hooks := logger.ReplaceHooks(log.LevelHooks{})
	hook := logtest.NewLocal(logger)
	t.Cleanup(func() { logger.ReplaceHooks(hooks) })
	logs := t.TempDir()
	var sends atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, newProviderBudgetClock(time.Now(), false), func(w http.ResponseWriter, _ *http.Request) {
		sends.Add(1)
		persistentPilotStart(w, "resp-preamble-CANARY")
		writePilotEvent(w, `{"type":"response.failed","response":{"error":{"message":"BODY-CANARY"}}}`, "response.error.code", "thinking_signature_invalid")
	}, WithRequestLoggerFactory(func(*config.Config, string) logging.RequestLogger {
		return logging.NewFileRequestLogger(true, logs, logs, 10)
	}))
	transport := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(transport.CloseIdleConnections)
	f.manager.SetRoundTripperProvider(gateFixedTransport{rt: testRoundTripper(func(r *http.Request) (*http.Response, error) {
		resp, errRoundTrip := transport.RoundTrip(r)
		if errRoundTrip == nil {
			resp.Body = pilotCloseErrorBody{resp.Body}
		}
		return resp, errRoundTrip
	})})
	w := callPersistentPilot(ctx, f, "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"PAYLOAD-CANARY"}`)
	if sends.Load() != 1 {
		t.Fatalf("cleanup replayed the request: status=%d sends=%d body=%s", w.Code, sends.Load(), w.Body)
	}
	var closeReported bool
	for _, entry := range hook.AllEntries() {
		closeReported = closeReported || entry.Message == "Codex response body close failed"
		if strings.Contains(entry.Message+fmt.Sprint(entry.Data), "CANARY") {
			t.Fatal("cleanup leaked canary material into application logs")
		}
	}
	if !closeReported {
		t.Fatal("body close failure was not reported")
	}
}

func TestProviderSchedulingPersistentPilotTimesOutBeforeBusinessOutput(t *testing.T) {
	for _, buffering := range []bool{false, true} {
		t.Run(fmt.Sprint(buffering), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			started, release := make(chan struct{}), make(chan struct{})
			var sends atomic.Int32
			yaml := fmt.Sprintf("upstream:\n  codex: {stream-bootstrap-buffering: %t, stream-bootstrap-timeout: 20ms}\n", buffering)
			f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, newProviderBudgetClock(time.Now(), false), 1, yaml, func(w http.ResponseWriter, req *http.Request) {
				sends.Add(1)
				persistentPilotStart(w, "resp-slow")
				close(started)
				select {
				case <-release:
					persistentPilotSucceedWithID(w, "resp-slow", "slow-response-delivered")
				case <-req.Context().Done():
				}
			})
			result := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				result <- callPersistentPilot(ctx, f, "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"slow"}`)
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("upstream did not start")
			}
			if buffering {
				w := awaitPilotResult(t, ctx, result)
				if sends.Load() != 1 || w.Code != http.StatusGatewayTimeout || !strings.Contains(w.Body.String(), "upstream_unavailable") {
					t.Fatalf("buffered Codex stream did not time out: status=%d sends=%d body=%s", w.Code, sends.Load(), w.Body)
				}
				return
			}
			select {
			case w := <-result:
				t.Fatalf("established stream was closed by bootstrap timer: %d %s", w.Code, w.Body)
			case <-time.After(60 * time.Millisecond):
			}
			close(release)
			w := awaitPilotResult(t, ctx, result)
			if sends.Load() != 1 || w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "slow-response-delivered") {
				t.Fatalf("established stream did not finish: status=%d sends=%d body=%s", w.Code, sends.Load(), w.Body)
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotCodexOverloadRetryTiming(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		code     string
		httpHint string
		wantWait time.Duration
	}{
		{name: "502 event hint uses local interval", status: 502, code: "server_is_overloaded", wantWait: 3 * time.Second},
		{name: "503 event hint uses local interval", status: 503, code: "server_is_overloaded", wantWait: 3 * time.Second},
		{name: "503 HTTP hint wins", status: 503, code: "server_is_overloaded", httpHint: "42", wantWait: 42 * time.Second},
		{name: "other 502 HTTP hint wins", status: 502, code: "upstream_unavailable", httpHint: "42", wantWait: 42 * time.Second},
		{name: "429 HTTP hint wins", status: 429, code: "rate_limit_exceeded", httpHint: "42", wantWait: 42 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newProviderBudgetClock(time.Now(), true)
			var attempts atomic.Int32
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, func(w http.ResponseWriter, _ *http.Request) {
				if attempts.Add(1) == 1 {
					if tc.httpHint != "" {
						w.Header().Set("Retry-After", tc.httpHint)
					}
					persistentPilotStart(w, "resp-overloaded")
					fmt.Fprintf(w, `data: {"type":"error","status":%d,"error":{"code":%q,"message":"Overloaded","headers":{"retry-after":"366","retry-after-ms":"366000"}}}`+"\n\n", tc.status, tc.code)
					return
				}
				persistentPilotStart(w, "resp-recovered")
				persistentPilotSucceed(w, "overload recovered")
			})
			useUniformProviderRetry(t, f, 1, 3, 0, -1)
			w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
			trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "overload recovered") ||
				attempts.Load() != 2 || ojson.Get(trace, "send_count").Int() != 2 {
				t.Fatalf("status=%d attempts=%d body=%s trace=%s", w.Code, attempts.Load(), w.Body, trace)
			}
			var waited time.Duration
			for len(clock.waits) > 0 {
				waited += <-clock.waits
			}
			// The 429's shared credential cooldown can include wall-clock time
			// elapsed between the fake clock initialization and the first send.
			if waited < tc.wantWait || waited > tc.wantWait+time.Second {
				t.Fatalf("waited=%v, want near %v", waited, tc.wantWait)
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotDeadlineBeforeRecovery(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), false)
	var attempts atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.Header().Set("Retry-After", "42")
		persistentPilotStart(w, "resp-failed-deadline")
		persistentPilotFail(w, "resp-failed-deadline")
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	w := callPersistentPilot(ctx, f, "/v1/chat/completions", persistentPilotChat)
	trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
	if w.Code != 502 || attempts.Load() != 1 || len(clock.waits) != 0 || ojson.Get(trace, "send_count").Int() != 1 {
		t.Fatalf("recovery crossed deadline: status=%d sends=%d body=%s trace=%s", w.Code, attempts.Load(), w.Body, trace)
	}
}

func TestProviderSchedulingPersistentPilotCommittedOutput(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), true)
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, func(w http.ResponseWriter, _ *http.Request) {
		persistentPilotStart(w, "resp-delivered")
		fmt.Fprint(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"already delivered\"}\n\n")
		w.(http.Flusher).Flush()
		persistentPilotFail(w, "resp-delivered")
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	w := callPersistentPilot(ctx, f, "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"hello"}`)
	trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
	if strings.Contains(w.Body.String()+trace, "CANARY") ||
		ojson.Get(trace, "midstream_recovery_mode").String() != "text_continue" ||
		!ojson.Get(trace, "output_committed").Bool() ||
		ojson.Get(trace, "retry_stop_reason").String() == "output_committed" ||
		ojson.Get(trace, "provider_calls.0.calls").Int() < 2 {
		t.Fatalf("committed text should record text_continue recovery: status=%d body=%s trace=%s", w.Code, w.Body, trace)
	}
}

func TestProviderSchedulingPersistentPilotHostedOutput(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), true)
	var attempts atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) > 1 {
			persistentPilotStart(w, "resp-success")
			persistentPilotSucceed(w, "should-never-replay")
			return
		}
		persistentPilotStart(w, "resp-failed-hosted")
		fmt.Fprint(w, "data: {\"type\":\"response.web_search_call.in_progress\",\"item_id\":\"ws-hosted\"}\n\n")
		persistentPilotFail(w, "resp-failed-hosted")
	})
	w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
	trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
	if w.Code != 502 || attempts.Load() != 1 || len(clock.waits) != 0 || strings.Contains(w.Body.String(), "resp-failed-hosted") ||
		strings.Contains(w.Body.String(), "should-never-replay") || ojson.Get(trace, "send_count").Int() != 1 {
		t.Fatalf("hosted tool could be replayed: status=%d sends=%d body=%s trace=%s", w.Code, attempts.Load(), w.Body, trace)
	}
}

func TestProviderSchedulingPersistentPilotPreambleCap(t *testing.T) {
	for _, tc := range []struct {
		name      string
		path      string
		input     string
		buffering bool
		preamble  string
	}{
		{
			name: "Chat buffered line cap", path: "/v1/chat/completions", input: persistentPilotChat,
			buffering: true,
			preamble:  strings.Repeat("event: keepalive\ndata: {\"type\":\"keepalive\"}\n\n", 60),
		},
		{
			name: "Chat unbuffered line cap", path: "/v1/chat/completions", input: persistentPilotChat,
			preamble: strings.Repeat(": upstream keepalive\n", 60),
		},
		{
			name: "Responses buffered byte cap within a split event", path: "/v1/responses",
			input:     "{\"model\":\"gpt-6.2-sol\",\"stream\":true,\"input\":\"hello\"}",
			buffering: true,
			preamble: "data: {\"type\":\"response.in_progress\",\"response\":{\"id\":\"resp-original\",\"status\":\"in_progress\"},\"padding\":\"" +
				strings.Repeat("x", 1<<20) +
				"\",\ndata: \"marker\":\"split-event-preserved\"}\n\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newProviderBudgetClock(time.Now(), true)
			var attempts atomic.Int32
			yaml := fmt.Sprintf("upstream:\n  codex: {stream-bootstrap-buffering: %t}\n", tc.buffering)
			f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, 1, yaml,
				func(w http.ResponseWriter, _ *http.Request) {
					attempts.Add(1)
					persistentPilotStart(w, "resp-original")
					fmt.Fprint(w, tc.preamble)
					persistentPilotSucceedWithID(w, "resp-original", "completed-after-preamble")
				})
			useUniformProviderRetry(t, f, 6, 3, 3, -1)
			w := callPersistentPilot(t.Context(), f, tc.path, tc.input)
			trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
			if w.Code != http.StatusOK || attempts.Load() != 1 || ojson.Get(trace, "send_count").Int() != 1 ||
				ojson.Get(trace, "retry_stop_reason").String() != "" || !strings.Contains(w.Body.String(), "completed-after-preamble") {
				t.Fatalf("status=%d sends=%d response_bytes=%d trace=%s", w.Code, attempts.Load(), w.Body.Len(), trace)
			}
			if tc.path == "/v1/responses" {
				raw := w.Body.String()
				created := strings.Index(raw, "\"type\":\"response.created\"")
				metadata := strings.Index(raw, "split-event-preserved")
				completed := strings.Index(raw, "\"type\":\"response.completed\"")
				if created < 0 || metadata <= created || completed <= metadata {
					t.Fatalf("Responses events missing or out of order: created=%d split=%d completed=%d", created, metadata, completed)
				}
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotRetryAfterLongPreamble(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		endpoint, payload               string
		hostedTool, reasoningBeforeTool bool
	}{
		{name: "chat retries temporary overload", endpoint: "/v1/chat/completions", payload: persistentPilotChat},
		{name: "responses retries temporary overload", endpoint: "/v1/responses", payload: `{"model":"gpt-6.2-sol","stream":true,"input":"hello"}`},
		{name: "stop after hosted tool", endpoint: "/v1/chat/completions", payload: persistentPilotChat, hostedTool: true},
		{name: "stop after reasoning then hosted tool", endpoint: "/v1/chat/completions", payload: persistentPilotChat, hostedTool: true, reasoningBeforeTool: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newProviderBudgetClock(time.Now(), true)
			var attempts atomic.Int32
			f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, 1,
				"upstream:\n  codex: {stream-bootstrap-buffering: true}\n",
				func(w http.ResponseWriter, _ *http.Request) {
					if attempts.Add(1) > 1 {
						persistentPilotStart(w, "resp-retry")
						persistentPilotSucceedWithID(w, "resp-retry", "recovered-after-preamble")
						return
					}
					persistentPilotStart(w, "resp-first")
					fmt.Fprint(w, strings.Repeat(": upstream keepalive\n", 60))
					if tc.reasoningBeforeTool {
						fmt.Fprint(w, "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"thinking\"}\n\n")
					}
					if tc.hostedTool {
						fmt.Fprint(w, "data: {\"type\":\"response.web_search_call.in_progress\",\"item_id\":\"ws-hosted\"}\n\n")
					}
					fmt.Fprint(w, "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"server_is_overloaded\",\"message\":\"Server is overloaded\",\"headers\":{\"retry-after\":\"366\"}}}}\n\n")
				})
			useUniformProviderRetry(t, f, 6, 3, 3, -1)
			w := callPersistentPilot(t.Context(), f, tc.endpoint, tc.payload)
			trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
			if tc.hostedTool {
				if attempts.Load() != 1 || len(clock.waits) != 0 ||
					!ojson.Get(trace, "replay_unsafe").Bool() || strings.Contains(w.Body.String(), "recovered-after-preamble") {
					t.Fatalf("hosted-tool safety was lost: status=%d sends=%d body=%s trace=%s", w.Code, attempts.Load(), w.Body, trace)
				}
				return
			}
			if w.Code != http.StatusOK || attempts.Load() != 2 || len(clock.waits) != 1 ||
				ojson.Get(trace, "send_count").Int() != 2 || !strings.Contains(w.Body.String(), "recovered-after-preamble") {
				t.Fatalf("temporary failure did not recover: status=%d sends=%d waits=%d body=%s trace=%s",
					w.Code, attempts.Load(), len(clock.waits), w.Body, trace)
			}
			if wait := <-clock.waits; wait != 3*time.Second {
				t.Fatalf("same-credential cooldown = %v, want 3s", wait)
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotCancelDuringWait(t *testing.T) {
	clock := newManualPersistentPilotClock()
	var attempts atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			http.Error(w, "temporary overload", http.StatusBadGateway)
			return
		}
		persistentPilotStart(w, "resp-failed-cancel")
		persistentPilotSucceed(w, "must-not-send")
	})
	useUniformProviderRetry(t, f, 1, 60, 0, 0)
	guard, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(guard)
	defer cancel()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- callPersistentPilot(ctx, f, "/v1/chat/completions", persistentPilotChat) }()
	select {
	case <-clock.timers:
	case <-guard.Done():
		t.Fatal("request did not enter the same-credential cooldown")
	}
	if attempts.Load() != 1 {
		t.Fatalf("cooldown wait already retried: sends=%d", attempts.Load())
	}
	cancel()
	select {
	case w := <-done:
		if attempts.Load() != 1 || strings.Contains(w.Body.String(), "must-not-send") {
			t.Fatalf("canceled wait dispatched: sends=%d body=%s", attempts.Load(), w.Body)
		}
	case <-guard.Done():
		t.Fatal("canceled wait did not terminate")
	}
}

type persistentPilotTimer struct {
	at   time.Time
	fire chan struct{}
}

type manualPersistentPilotClock struct {
	now    atomic.Pointer[time.Time]
	timers chan persistentPilotTimer
}

func newManualPersistentPilotClock() *manualPersistentPilotClock {
	c := &manualPersistentPilotClock{timers: make(chan persistentPilotTimer)}
	c.moveTo(time.Now())
	return c
}

func (c *manualPersistentPilotClock) Now() time.Time     { return *c.now.Load() }
func (c *manualPersistentPilotClock) moveTo(t time.Time) { c.now.Store(&t) }
func (c *manualPersistentPilotClock) Wait(ctx context.Context, d time.Duration) error {
	timer := persistentPilotTimer{at: c.Now().Add(d), fire: make(chan struct{})}
	select {
	case c.timers <- timer:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-timer.fire:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func awaitPilotTimer(t *testing.T, ctx context.Context, clock *manualPersistentPilotClock, done <-chan *httptest.ResponseRecorder) persistentPilotTimer {
	t.Helper()
	select {
	case timer := <-clock.timers:
		return timer
	case w := <-done:
		t.Fatalf("original request returned before its route recovered: %d %s", w.Code, w.Body)
	case <-ctx.Done():
		t.Fatal("request did not reach a recovery wait")
	}
	return persistentPilotTimer{}
}

func awaitPilotResult(t *testing.T, ctx context.Context, done <-chan *httptest.ResponseRecorder) *httptest.ResponseRecorder {
	t.Helper()
	select {
	case w := <-done:
		return w
	case <-ctx.Done():
		t.Fatal("request did not finish")
		return nil
	}
}

// Responses can finish writing its completed frame before the execution
// goroutine publishes the final accounting. Observe the protected receipt
// until both sides have finished, without sleeping or changing request time.
func awaitPilotTerminalTrace(t *testing.T, ctx context.Context, f *inventoryHarness, id string) string {
	t.Helper()
	for {
		trace := readSchedulingTraceForTest(t, f, id)
		if ojson.Get(trace, "terminal").Exists() {
			return trace
		}
		if ctx.Err() != nil {
			t.Fatalf("missing terminal accounting for %q: %s", id, trace)
		}
		runtime.Gosched()
	}
}

func startPilotRequest(ctx context.Context, f *inventoryHarness, path, body string) <-chan *httptest.ResponseRecorder {
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- callPersistentPilot(ctx, f, path, body) }()
	return done
}

func TestProviderSchedulingPersistentPilotHalfOpenRelease(t *testing.T) {
	for _, tc := range []struct{ name, path, body string }{
		{"chat", "/v1/chat/completions", persistentPilotChat},
		{"responses", "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"hello"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newManualPersistentPilotClock()
			var attempts atomic.Int32
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			f := newConfiguredPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, 1,
				"    persistent-retry: {jitter-percent: 0}\n", func(w http.ResponseWriter, r *http.Request) {
					n := attempts.Add(1)
					if n == 1 {
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					payload, err := io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("reading upstream request: %v", err)
						return
					}
					text := ojson.GetBytes(payload, "input.0.content.0.text").String()
					if text != "request-A" || n != 2 {
						t.Errorf("unexpected upstream call %d for %q", n, text)
					}
					id := "resp-" + text
					persistentPilotStart(w, id)
					persistentPilotSucceedWithID(w, id, "result-"+text)
				})
			useUniformProviderRetry(t, f, 1, 1, 0, 0)
			a := startPilotRequest(ctx, f, tc.path, pilotFixtureWithContent(tc.body, "request-A"))
			timer := awaitPilotTimer(t, ctx, clock, a)
			if got := timer.at.Sub(clock.Now()); got != time.Second || attempts.Load() != 1 {
				t.Fatalf("cooldown wait = %v sends=%d", got, attempts.Load())
			}
			bRecorder := httptest.NewRecorder()
			bDone := make(chan *httptest.ResponseRecorder, 1)
			bCtx, cancelB := context.WithCancel(coreauth.WithFreshRequestBudget(ctx))
			defer cancelB()
			go func() {
				servePersistentPilot(bCtx, f, bRecorder, tc.path, pilotFixtureWithContent(tc.body, "request-B"), "open")
				bDone <- bRecorder
			}()
			bTimer := awaitPilotTimer(t, ctx, clock, bDone)
			if !bTimer.at.Equal(timer.at) || attempts.Load() != 1 {
				t.Fatalf("second request did not wait on the same recovery deadline: deadline=%v sends=%d", bTimer.at, attempts.Load())
			}
			cancelB()
			wB := awaitPilotResult(t, ctx, bDone)
			if attempts.Load() != 1 || strings.Contains(wB.Body.String(), "request-A") {
				t.Fatalf("canceled waiter affected the first request: sends=%d body=%s", attempts.Load(), wB.Body)
			}
			bID := coreauth.RoutingTraceID(bCtx)
			if bID == "" {
				t.Fatal("second request lost its request id")
			}
			r := httptest.NewRequest(http.MethodGet, "/v8/management/observability/routing/"+bID, nil)
			r.RemoteAddr = "127.0.0.1:1234"
			rec := httptest.NewRecorder()
			f.server.engine.ServeHTTP(rec, r)
			if rec.Code != http.StatusUnauthorized || strings.Contains(rec.Body.String(), "send_count") {
				t.Fatalf("trace readable without admin access: %d %s", rec.Code, rec.Body)
			}
			clock.moveTo(timer.at)
			close(timer.fire)
			w := awaitPilotResult(t, ctx, a)
			if w.Code != http.StatusOK || attempts.Load() != 2 || !strings.Contains(w.Body.String(), "result-request-A") || strings.Contains(w.Body.String(), "request-B") {
				t.Fatalf("first request did not finish its own retry: status=%d sends=%d body=%s", w.Code, attempts.Load(), w.Body)
			}
		})
	}
}

func updatePilotAuth(t *testing.T, f *inventoryHarness, id string, update func(*coreauth.Auth)) {
	t.Helper()
	for _, a := range f.manager.List() {
		if a.ID == id {
			update(a)
			if _, err := f.manager.Update(coreauth.WithSkipPersist(t.Context()), a); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Fatalf("missing upstream fixture %s", id)
}

// Chat correlation is independent of the provider scheduling rollout.
// A stream diagnostic trace observes SSE health for the same request ID; it is
// not provider-scheduling tracking, so an ordinary chat still counts as
// untracked when the only retained trace is diagnostic-only.
func ordinaryChatWithoutTrace(f *inventoryHarness, w *httptest.ResponseRecorder) bool {
	id := w.Header().Get("X-Request-ID")
	trace, tracked := f.manager.RoutingTrace(id)
	if tracked && trace.StreamDiagnostic && len(trace.Stages) == 0 {
		tracked = false
	}
	return id != "" && !tracked
}

func TestProviderSchedulingPersistentPilotFirstSendAfterOrdinaryCooldown(t *testing.T) {
	const path = "/v1/chat/completions"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	guard, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	clock := newManualPersistentPilotClock()
	// Compare the timer and the HTTP receipt on the same wall-clock basis.
	clock.moveTo(clock.Now().UTC())
	var sends atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, r *http.Request) {
		if sends.Add(1) == 1 {
			w.WriteHeader(http.StatusBadGateway) // No Retry-After and no quota signal.
			return
		}
		payload, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading upstream request: %v", err)
			return
		}
		text := ojson.GetBytes(payload, "input.0.content.0.text").String()
		id := "resp-" + text
		persistentPilotStart(w, id)
		persistentPilotSucceedWithID(w, id, "result-"+text)
	})
	ordinary := func() <-chan *httptest.ResponseRecorder {
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			w := httptest.NewRecorder()
			servePersistentPilot(ctx, f, w, path, persistentPilotChat, "outside-pilot")
			done <- w
		}()
		return done
	}
	useUniformProviderRetry(t, f, 0, 3, 0, 0)
	a := awaitPilotResult(t, guard, ordinary())
	if a.Code != http.StatusBadGateway || sends.Load() != 1 || a.Header().Get("Retry-After") != "" || !ordinaryChatWithoutTrace(f, a) {
		t.Fatalf("ordinary A did not return its unhinted 502: status=%d sends=%d headers=%v body=%s", a.Code, sends.Load(), a.Header(), a.Body)
	}
	// An ordinary caller arriving during the same cooldown must still fail fast.
	select {
	case <-clock.timers:
		t.Fatal("ordinary caller entered a pilot recovery wait")
	case w := <-ordinary():
		if w.Code != http.StatusServiceUnavailable || sends.Load() != 1 || !ordinaryChatWithoutTrace(f, w) {
			t.Fatalf("ordinary caller did not keep its legacy response: status=%d sends=%d headers=%v body=%s", w.Code, sends.Load(), w.Header(), w.Body)
		}
	case <-guard.Done():
		t.Fatal("ordinary caller did not fail fast during cooldown")
	}

	b := startPilotRequest(ctx, f, path, pilotFixtureWithContent(persistentPilotChat, "request-B"))
	timer := awaitPilotTimer(t, guard, clock, b)
	if sends.Load() != 1 {
		t.Fatalf("cooled route sent early: sends=%d", sends.Load())
	}
	clock.moveTo(timer.at.Add(time.Millisecond))
	close(timer.fire)
	w := awaitPilotResult(t, guard, b)
	if w.Code != http.StatusOK || sends.Load() != 2 || !strings.Contains(w.Body.String(), "result-request-B") {
		t.Fatalf("first eligible send after cooldown failed: status=%d sends=%d body=%s", w.Code, sends.Load(), w.Body)
	}
}

func TestProviderSchedulingPilotManagementDisableAfterTOS(t *testing.T) {
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 1, newProviderBudgetClock(time.Now(), false), func(http.ResponseWriter, *http.Request) { t.Error("disabled credential sent") })
	dir := t.TempDir()
	path := filepath.Join(dir, "fixture.json")
	if err := os.WriteFile(path, []byte(`{"type":"codex","disabled":true,"cpa_disable_cause":"tos_violation"}`), 0600); err != nil {
		t.Fatal(err)
	}
	store := fileauth.NewFileTokenStore()
	store.SetBaseDir(dir)
	f.manager.SetStore(store)
	reload := func() {
		entries, err := store.List(t.Context())
		if err != nil || len(entries) != 1 {
			t.Fatalf("load: %v (%d entries)", err, len(entries))
		}
		a := entries[0]
		a.ID = t.Name() + "/primary"
		if _, err := f.manager.Update(coreauth.WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
	}
	reload()
	updatePilotAuth(t, f, t.Name()+"/primary", func(a *coreauth.Auth) { a.LastError = &coreauth.Error{Code: "tos_violation"} })
	check := func(want string) {
		t.Helper()
		w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
		trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
		if w.Code != 503 || ojson.Get(trace, "send_count").Int() != 0 || !strings.Contains(trace, want) {
			t.Fatalf("want %s: %d %s", want, w.Code, trace)
		}
	}
	check("tos_violation")
	r := httptest.NewRequest(http.MethodPatch, "/v8/management/credentials/status", strings.NewReader(`{"name":"fixture.json","disabled":true}`))
	r.RemoteAddr = "127.0.0.1:1234"
	r.Header.Set("Authorization", "Bearer test-password")
	w := httptest.NewRecorder()
	f.server.engine.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("disable: %d %s", w.Code, w.Body)
	}
	check("manual_disabled")
	reload()
	check("manual_disabled")
}

func TestProviderSchedulingPilotReloadedDisableWithoutCause(t *testing.T) {
	for _, tc := range []struct{ name, body, stop string }{{"legacy", `{"type":"codex","disabled":true}`, "disabled"}, {"operational", `{"type":"codex","disabled":true,"cpa_disable_cause":"tos_violation"}`, "tos_violation"}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "fixture.json"), []byte(tc.body), 0600); err != nil {
				t.Fatal(err)
			}
			store := fileauth.NewFileTokenStore()
			store.SetBaseDir(dir)
			entries, err := store.List(t.Context())
			if err != nil || len(entries) != 1 {
				t.Fatalf("reload: count=%d err=%v", len(entries), err)
			}
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 1, newProviderBudgetClock(time.Now(), false), func(http.ResponseWriter, *http.Request) { t.Error("disabled credential sent") })
			a := entries[0]
			a.ID = t.Name() + "/primary"
			if _, errUpdate := f.manager.Update(coreauth.WithSkipPersist(t.Context()), a); errUpdate != nil {
				t.Fatal(errUpdate)
			}
			w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
			trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
			if w.Code != 503 || strings.Contains(trace, "manual_disabled") || !strings.Contains(trace, tc.stop) || ojson.Get(trace, "send_count").Int() != 0 {
				t.Fatalf("status=%d trace=%s", w.Code, trace)
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotFirstSendRecovery(t *testing.T) {
	const path = "/v1/chat/completions"
	for _, scenario := range []string{"trusted-hint", "healthy-backup", "backup-becomes-usable", "no-route", "operational-suspension", "ineligible-backup", "unscoped-quota"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
			defer stop()
			clock := newManualPersistentPilotClock()
			var primary, backup atomic.Int32
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, _ *http.Request) {
				if scenario == "unscoped-quota" && primary.Add(1) == 1 {
					w.WriteHeader(http.StatusTooManyRequests)
					fmt.Fprint(w, `{"error":{"type":"usage_limit_reached","message":"You've hit your usage limit.","resets_in_seconds":300}}`)
					return
				}
				if scenario == "unscoped-quota" {
					persistentPilotStart(w, "resp-quota-recovered")
					persistentPilotSucceed(w, "quota-envelope-first-send")
					return
				}
				w.Header().Set("Retry-After", "300")
				primary.Add(1)
				w.WriteHeader(http.StatusBadGateway)
			})
			finish := func() *httptest.ResponseRecorder {
				t.Helper()
				done := startPilotRequest(ctx, f, path, persistentPilotChat)
				select {
				case <-clock.timers:
					t.Fatal("request opened a recovery timer")
				case w := <-done:
					return w
				case <-ctx.Done():
					t.Fatal("request waited instead of returning")
				}
				return nil
			}
			prime := finish()
			if scenario == "unscoped-quota" {
				if prime.Code != http.StatusTooManyRequests || primary.Load() != 1 {
					t.Fatalf("429 was retried: status=%d sends=%d body=%s", prime.Code, primary.Load(), prime.Body)
				}
				return
			}
			if prime.Code != http.StatusBadGateway || primary.Load() != 1 {
				t.Fatalf("prime send: status=%d sends=%d body=%s", prime.Code, primary.Load(), prime.Body)
			}
			primaryID := t.Name() + "/primary"
			switch scenario {
			case "no-route":
				updatePilotAuth(t, f, primaryID, func(a *coreauth.Auth) {
					a.Disabled = true
					a.Metadata = map[string]any{coreauth.DisableCauseMetadataKey: "manual"}
				})
				w := finish()
				trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
				if w.Code != http.StatusServiceUnavailable || primary.Load() != 1 || ojson.Get(trace, "send_count").Int() != 0 || ojson.Get(trace, "terminal.code").String() != "no_available_route" {
					t.Fatalf("disabled route was sent: status=%d sends=%d trace=%s", w.Code, primary.Load(), trace)
				}
			case "operational-suspension":
				updatePilotAuth(t, f, primaryID, func(a *coreauth.Auth) {
					a.Disabled, a.Status = true, coreauth.StatusDisabled
					a.LastError = &coreauth.Error{Code: "tos_violation", HTTPStatus: http.StatusForbidden}
				})
				w := finish()
				trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
				if w.Code != http.StatusServiceUnavailable || primary.Load() != 1 || strings.Contains(trace, "manual_disabled") || !strings.Contains(trace, "tos_violation") || ojson.Get(trace, "send_count").Int() != 0 {
					t.Fatalf("wrong suspension evidence: status=%d sends=%d trace=%s", w.Code, primary.Load(), trace)
				}
			case "healthy-backup", "backup-becomes-usable":
				id := addPersistentPilotCodex(t, f, "backup", "10", func(w http.ResponseWriter, _ *http.Request) {
					backup.Add(1)
					persistentPilotStart(w, "resp-success")
					persistentPilotSucceed(w, "backup-result")
				})
				if scenario == "backup-becomes-usable" {
					updatePilotAuth(t, f, id, func(a *coreauth.Auth) { a.Disabled = true })
					updatePilotAuth(t, f, id, func(a *coreauth.Auth) { a.Disabled = false; a.Status = coreauth.StatusActive })
				}
				w := finish()
				if w.Code != http.StatusOK || primary.Load() != 1 || backup.Load() != 1 || !strings.Contains(w.Body.String(), "backup-result") {
					t.Fatalf("healthy backup was not used immediately: status=%d primary=%d backup=%d body=%s", w.Code, primary.Load(), backup.Load(), w.Body)
				}
			case "ineligible-backup":
				id := addPersistentPilotCodex(t, f, "backup", "10", func(w http.ResponseWriter, _ *http.Request) {
					backup.Add(1)
					persistentPilotStart(w, "resp-success")
					persistentPilotSucceed(w, "backup-result")
				})
				registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "pilot-control-model"}})
				w := finish()
				if w.Code == http.StatusOK || primary.Load() != 1 || backup.Load() != 0 {
					t.Fatalf("ineligible backup was used: status=%d primary=%d backup=%d body=%s", w.Code, primary.Load(), backup.Load(), w.Body)
				}
			default:
				w := finish()
				if w.Code == http.StatusOK || primary.Load() != 1 {
					t.Fatalf("Retry-After opened another send: status=%d sends=%d body=%s", w.Code, primary.Load(), w.Body)
				}
			}
		})
	}
}

func waitForPilotEvent(t *testing.T, ctx context.Context, f *inventoryHarness, path, event string) <-chan *httptest.ResponseRecorder {
	t.Helper()
	ctx = coreauth.WithFreshRequestBudget(ctx)
	done := startPilotRequest(ctx, f, path, persistentPilotChat)
	for {
		id := coreauth.RoutingTraceID(ctx)
		if id != "" {
			trace := readSchedulingTraceForTest(t, f, id)
			if ojson.Get(trace, "last_recovery_wait."+event).Bool() && ojson.Get(trace, "send_count").Int() == 0 && !ojson.Get(trace, "terminal").Exists() {
				return done
			}
		}
		select {
		case result := <-done:
			t.Fatalf("request did not wait for %s: %d %s", event, result.Code, result.Body)
		case <-ctx.Done():
			t.Fatalf("missing %s wait (request %q)", event, id)
		default:
			runtime.Gosched()
		}
	}
}

func TestProviderSchedulingPersistentPilotDeadlineWhileWaiting(t *testing.T) {
	clock := newManualPersistentPilotClock()
	var sends atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, _ *http.Request) {
		if sends.Add(1) == 1 {
			http.Error(w, "temporary overload", http.StatusBadGateway)
			return
		}
		persistentPilotSucceed(w, "must-not-send")
	})
	useUniformProviderRetry(t, f, 1, 3600, 0, 0)
	// A genuine request deadline, not a restriction inferred from Retry-After.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := startPilotRequest(ctx, f, "/v1/chat/completions", persistentPilotChat)
	select {
	case <-clock.timers:
	case <-ctx.Done():
		t.Fatal("request did not enter the same-credential cooldown")
	}
	w := awaitPilotResult(t, t.Context(), done)
	if sends.Load() != 1 || strings.Contains(w.Body.String(), "must-not-send") {
		t.Fatalf("deadline retried the cooled credential: sends=%d body=%s", sends.Load(), w.Body)
	}
}

func TestProviderSchedulingPersistentPilotWaitsForCapacity(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	clock := newManualPersistentPilotClock()
	entered, release := make(chan struct{}), make(chan struct{})
	var sends atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, r *http.Request) {
		if sends.Add(1) == 1 {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		persistentPilotStart(w, "resp-success")
		persistentPilotSucceed(w, "capacity-available")
	})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	path := "/v1/chat/completions"
	a := startPilotRequest(ctx, f, path, persistentPilotChat)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("A never entered upstream")
	}
	b := waitForPilotEvent(t, ctx, f, path, "capacity_pending")
	if sends.Load() != 1 {
		t.Fatalf("second request sent while the slot was full: sends=%d", sends.Load())
	}
	unblock()
	for _, done := range []<-chan *httptest.ResponseRecorder{a, b} {
		w := awaitPilotResult(t, ctx, done)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "capacity-available") {
			t.Fatalf("request did not finish after the slot was released: status=%d body=%s", w.Code, w.Body)
		}
	}
	if sends.Load() != 2 {
		t.Fatalf("upstream sends=%d, want one per client request", sends.Load())
	}
}

func TestProviderSchedulingPersistentPilotRefreshLogsOpaqueCredential(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	logger := log.StandardLogger()
	level, hooks := logger.GetLevel(), logger.ReplaceHooks(log.LevelHooks{})
	hook := logtest.NewLocal(logger)
	logger.SetLevel(log.DebugLevel)
	t.Cleanup(func() { logger.SetLevel(level); logger.ReplaceHooks(hooks) })
	var sends, renewals atomic.Int32
	usePilotRefreshIssuer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/oauth/token" {
			t.Errorf("unexpected issuer path %s", r.URL.Path)
		}
		renewals.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":"invalid_grant","error_description":"GRANT-CANARY"}`)
	})
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 1, newProviderBudgetClock(time.Now(), false), func(w http.ResponseWriter, _ *http.Request) {
		sends.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, `{"error":{"code":"token_expired","message":"UPSTREAM-CANARY"}}`)
	})
	const file = "FILE-CANARY@example.test.json"
	primary, ok := f.manager.GetByID(t.Name() + "/primary")
	if !ok {
		t.Fatal("missing primary credential")
	}
	updatePilotAuth(t, f, primary.ID, func(a *coreauth.Auth) { a.Disabled = true })
	primary.ID, primary.Index, primary.FileName = file, "", file
	delete(primary.Attributes, "api_key")
	primary.Metadata = map[string]any{"type": "codex", "access_token": "ACCESS-CANARY", "refresh_token": "REFRESH-CANARY"}
	if _, errRegister := f.manager.Register(coreauth.WithSkipPersist(ctx), primary); errRegister != nil {
		t.Fatal(errRegister)
	}
	registry.GetGlobalRegistry().RegisterClient(file, "codex", []*registry.ModelInfo{{ID: persistentPilotModel}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(file) })
	transport := http.DefaultTransport
	http.DefaultTransport = testRoundTripper(func(r *http.Request) (*http.Response, error) {
		resp, err := transport.RoundTrip(r)
		if err == nil && r.URL.Path == "/oauth/token" {
			resp.Body = pilotCloseErrorBody{resp.Body}
		}
		return resp, err
	})
	t.Cleanup(func() { http.DefaultTransport = transport })
	hook.Reset() // Observe the request and refresh, not fixture registration.
	w := callPersistentPilot(ctx, f, "/v1/chat/completions", persistentPilotChat)
	trace := awaitPilotTerminalTrace(t, ctx, f, w.Header().Get("X-Request-ID"))
	if w.Code != 502 || sends.Load() != 1 || renewals.Load() != 1 || ojson.Get(trace, "send_count").Int() != 1 ||
		strings.Contains(w.Body.String()+trace, "CANARY") {
		t.Fatalf("wrong refresh result: status=%d sends=%d renewals=%d trace=%s", w.Code, sends.Load(), renewals.Load(), trace)
	}
	var correlated bool
	for _, entry := range hook.AllEntries() {
		if strings.Contains(entry.Message, "refresh") && entry.Data["credential_ref"] != nil {
			correlated = true
		}
		blob := entry.Message + fmt.Sprint(entry.Data)
		for _, secret := range []string{"ACCESS-CANARY", "REFRESH-CANARY", "GRANT-CANARY", "UPSTREAM-CANARY", "CLOSE-CANARY"} {
			if strings.Contains(blob, secret) {
				t.Fatalf("credential refresh leaked %s into application logs", secret)
			}
		}
	}
	if !correlated {
		t.Fatal("missing opaque credential reference in refresh logs")
	}
}

func usePilotRefreshIssuer(t *testing.T, handler http.HandlerFunc) {
	t.Helper()
	issuer, network := quotaTLS(t, handler)
	transport := issuer.Client().Transport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig.ServerName = "chatgpt.com"
	transport.DialContext = func(ctx context.Context, protocol, addr string) (net.Conn, error) {
		if addr != "auth.openai.com:443" {
			return (&net.Dialer{}).DialContext(ctx, protocol, addr)
		}
		return network.DialContext(ctx, protocol, addr)
	}
	previous := http.DefaultTransport
	http.DefaultTransport = transport
	t.Cleanup(func() { http.DefaultTransport = previous; transport.CloseIdleConnections() })
}

func TestProviderSchedulingPersistentPilotWaitsForActualRefresh(t *testing.T) {
	for _, outcome := range []string{"renewed", "invalid-grant"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
			defer stop()
			clock := newManualPersistentPilotClock()
			entered, release := make(chan struct{}), make(chan struct{})
			var inference, renewals atomic.Int32
			usePilotRefreshIssuer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/oauth/token" || renewals.Add(1) != 1 {
					t.Error("unexpected OAuth request")
					w.WriteHeader(500)
					return
				}
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return
				}
				if outcome == "invalid-grant" {
					w.WriteHeader(400)
					fmt.Fprint(w, `{"error":"invalid_grant","error_description":"GRANT-CANARY"}`)
					return
				}
				fmt.Fprint(w, `{"access_token":"renewed-CANARY","refresh_token":"new-grant-CANARY","expires_in":3600}`)
			})
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, r *http.Request) {
				inference.Add(1)
				if r.Header.Get("Authorization") != "Bearer renewed-CANARY" {
					t.Error("sent inference without the renewed token")
				}
				persistentPilotStart(w, "resp-success")
				persistentPilotSucceed(w, "renewal-available")
			})
			id := t.Name() + "/primary"
			updatePilotAuth(t, f, id, func(a *coreauth.Auth) {
				delete(a.Attributes, "api_key")
				a.Metadata = map[string]any{"type": "codex", "access_token": "expired-CANARY", "refresh_token": "old-grant-CANARY", "expired": time.Now().Add(-time.Hour).Format(time.RFC3339)}
			})
			// Before a job is running, expiry (even with a scheduled due time)
			// neither admits an execution nor supplies an event to wait on.
			path := "/v1/chat/completions"
			if w := callPersistentPilot(ctx, f, path, persistentPilotChat); w.Code != 503 || inference.Load() != 0 {
				t.Fatalf("expired credential unexpectedly dispatched: %d %s", w.Code, w.Body)
			}
			f.manager.StartAutoRefresh(ctx, time.Millisecond)
			defer f.manager.StopAutoRefresh()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("real OAuth exchange never entered")
			}
			during := waitForPilotEvent(t, ctx, f, path, "refresh_pending")
			if inference.Load() != 0 {
				t.Fatalf("sent inference before the refresh completed: sends=%d", inference.Load())
			}
			close(release)
			w := awaitPilotResult(t, ctx, during)
			if renewals.Load() != 1 || strings.Contains(w.Body.String(), "GRANT-CANARY") || strings.Contains(w.Body.String(), "expired-CANARY") {
				t.Fatalf("wrong refresh resolution: status=%d sends=%d renewals=%d body=%s", w.Code, inference.Load(), renewals.Load(), w.Body)
			}
			if outcome == "invalid-grant" {
				if w.Code != http.StatusServiceUnavailable || inference.Load() != 0 {
					t.Fatalf("unusable credential was sent: status=%d sends=%d body=%s", w.Code, inference.Load(), w.Body)
				}
				return
			}
			if w.Code != http.StatusOK || inference.Load() != 1 {
				t.Fatalf("renewed credential was not used: status=%d sends=%d body=%s", w.Code, inference.Load(), w.Body)
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotPreferBackupWithFiniteBudget(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), true)
	var primary, backup atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 1, clock, func(w http.ResponseWriter, _ *http.Request) {
		primary.Add(1)
		persistentPilotStart(w, "resp-primary-failed")
		persistentPilotFail(w, "resp-primary-failed")
	})
	addPersistentPilotCodex(t, f, "backup", "10", func(w http.ResponseWriter, _ *http.Request) {
		backup.Add(1)
		persistentPilotStart(w, "resp-success")
		persistentPilotSucceed(w, "available-backup")
	})
	w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
	if w.Code != 200 || primary.Load() != 1 || backup.Load() != 1 || len(clock.waits) != 0 || !strings.Contains(w.Body.String(), "available-backup") || strings.Contains(w.Body.String(), "resp-primary-failed") {
		t.Fatalf("expected one additional send to the available backup without waiting: %d primary=%d backup=%d waits=%d %s", w.Code, primary.Load(), backup.Load(), len(clock.waits), w.Body)
	}
}

func TestProviderSchedulingPersistentPilotFiniteSameRouteBudget(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), true)
	var attempts atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 1, clock, func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) > 2 {
			persistentPilotStart(w, "resp-success")
			persistentPilotSucceed(w, "outside-budget")
			return
		}
		persistentPilotStart(w, "resp-failed-budget")
		persistentPilotFail(w, "resp-failed-budget")
	})
	w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
	trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
	// One extra round allows a second send even with no same-round retry.
	if w.Code != 502 || attempts.Load() != 2 || len(clock.waits) != 1 || ojson.Get(trace, "send_count").Int() != 2 ||
		strings.Contains(w.Body.String(), "outside-budget") {
		t.Fatalf("expected exactly one additional send: status=%d sends=%d body=%s trace=%s", w.Code, attempts.Load(), w.Body, trace)
	}
}

func TestProviderSchedulingPilotCompatibilityFallbackHonorsCredentialLimit(t *testing.T) {
	var primary, compat atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 1, newProviderBudgetClock(time.Now(), true), func(w http.ResponseWriter, _ *http.Request) {
		if primary.Add(1) == 1 {
			http.Error(w, "temporary", 502)
			return
		}
		persistentPilotStart(w, "resp-primary")
		persistentPilotSucceed(w, "primary-recovered")
	})
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { compat.Add(1); http.Error(w, "unexpected fallback", 502) }))
	t.Cleanup(target.Close)
	const provider = "openai-compatibility"
	id := t.Name() + "/compat"
	f.manager.RegisterExecutor(runtimeexecutor.NewOpenAICompatExecutor(provider, f.server.cfg))
	_, err := f.manager.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{ID: id, Provider: provider, Status: coreauth.StatusActive, Attributes: map[string]string{"api_key": "fixture", "base_url": target.URL, "compat_name": provider, "priority": "10"}, Metadata: map[string]any{"request_retry": 0}})
	if err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(id, provider, []*registry.ModelInfo{{ID: persistentPilotModel}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	w := callPersistentPilot(ctx, f, "/v1/chat/completions", persistentPilotChat)
	if compat.Load() != 0 {
		t.Fatalf("ineligible credential was sent: compat=%d primary=%d status=%d", compat.Load(), primary.Load(), w.Code)
	}
	trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
	if primary.Load() != 2 || w.Code != http.StatusOK || ojson.Get(trace, "round").Int() != 1 || !strings.Contains(w.Body.String(), "primary-recovered") {
		t.Fatalf("eligible credential did not recover in the next round: primary=%d status=%d body=%s trace=%s", primary.Load(), w.Code, w.Body, trace)
	}
}

func TestProviderSchedulingPersistentPilotExplicitBudgetOverridesCredentialRetry(t *testing.T) {
	for _, limit := range []int{-1, 1} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			clock := newProviderBudgetClock(time.Now(), true)
			var sends atomic.Int32
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", limit, clock, func(w http.ResponseWriter, _ *http.Request) {
				if sends.Add(1) <= 2 {
					http.Error(w, "temporary failure", http.StatusBadGateway)
					return
				}
				persistentPilotStart(w, "resp-recovered")
				persistentPilotSucceedWithID(w, "resp-recovered", "recovered-after-two")
			})
			a, ok := f.manager.GetByID(t.Name() + "/primary")
			if !ok {
				t.Fatal("missing primary credential")
			}
			a.Metadata = map[string]any{"request_retry": 0}
			if _, errUpdate := f.manager.Update(coreauth.WithSkipPersist(t.Context()), a); errUpdate != nil {
				t.Fatal(errUpdate)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			w := callPersistentPilot(ctx, f, "/v1/chat/completions", persistentPilotChat)
			trace := awaitPilotTerminalTrace(t, ctx, f, w.Header().Get("X-Request-ID"))
			// Neither an unlimited sweep cap nor a finite one adds sends when n=0
			// and the failure has no trusted recovery wait.
			gotResult := strings.Contains(w.Body.String(), "recovered-after-two")
			if w.Code != 502 || gotResult || sends.Load() != 1 ||
				ojson.Get(trace, "send_count").Int() != 1 {
				t.Fatalf("wrong budget outcome: status=%d sends=%d body=%s trace=%s", w.Code, sends.Load(), w.Body, trace)
			}
		})
	}
}

func TestProviderSchedulingPilotUnscopedQuotaFrameStatus(t *testing.T) {
	for _, path := range []string{"status_code", "error.status_code"} {
		t.Run(path, func(t *testing.T) {
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, newProviderBudgetClock(time.Now(), true), func(w http.ResponseWriter, _ *http.Request) {
				persistentPilotStart(w, "resp-hidden")
				doc := ojson.NewDocString(`{"type":"response.failed","error":{"type":"usage_limit_reached","message":"RAW-CANARY"}}`)
				_ = doc.Set(path, 502)
				fmt.Fprintf(w, "data: %s\n\n", doc.String())
			})
			w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
			trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
			if w.Code != 429 || strings.Contains(w.Body.String()+trace, "CANARY") {
				t.Fatalf("status=%d body=%s trace=%s", w.Code, w.Body, trace)
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotTerminalRateLimitBudget(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), true)
	var attempts atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		persistentPilotStart(w, "resp-failed-429")
		fmt.Fprint(w, "data: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp-failed-429\",\"status\":\"failed\",\"error\":{\"status\":429,\"message\":\"RAW-FAILURE-CANARY\"}}}\n\n")
	})
	w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
	raw := w.Body.String()
	if w.Code != 429 || attempts.Load() != 1 || len(clock.waits) != 0 || ojson.Get(raw, "error.code").String() != "rate_limit_exceeded" || strings.Contains(raw, "CANARY") {
		t.Fatalf("wrong structured 429 terminal: status=%d sends=%d body=%s", w.Code, attempts.Load(), raw)
	}
	diag := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
	if ojson.Get(diag, "send_count").Int() != 1 || strings.Contains(diag, "CANARY") {
		t.Fatalf("incorrect routing trace: %s", diag)
	}
}

func TestProviderSchedulingPersistentPilotMatchedRuleRateLimitPacesRetry(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), true)
	var attempts atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			persistentPilotStart(w, "resp-failed-matched-rule")
			fmt.Fprint(w, "data: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp-failed-matched-rule\",\"status\":\"failed\",\"error\":{\"status\":429,\"message\":\"MATCHED-LIMIT-CANARY\"}}}\n\n")
			return
		}
		persistentPilotStart(w, "resp-success")
		persistentPilotSucceed(w, "recovered-matched-rule")
	})
	authID := t.Name() + "/primary"
	for _, a := range f.manager.List() {
		if a.ID != authID {
			continue
		}
		a.Metadata = map[string]any{"request_scoped_errors": []config.RequestScopedErrorRule{{
			Status: http.StatusTooManyRequests,
			Match:  []string{"MATCHED-LIMIT-CANARY"},
			Action: coreauth.RequestScopedActionContinue,
		}}}
		if _, err := f.manager.Update(coreauth.WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
		break
	}
	w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
	raw := w.Body.String()
	if w.Code != http.StatusOK || attempts.Load() != 2 || len(clock.waits) != 1 || strings.Contains(raw, "MATCHED-LIMIT-CANARY") || !strings.Contains(raw, "recovered-matched-rule") {
		t.Fatalf("matched-rule 429 recovery: status=%d sends=%d waits=%d body=%s", w.Code, attempts.Load(), len(clock.waits), raw)
	}
}

func assertPersistentPilotStepWait(t *testing.T, wait, base time.Duration) {
	t.Helper()
	if wait < base || wait > base+base/4 {
		t.Fatalf("wait = %v, want the %v step with up to 25%% jitter", wait, base)
	}
}

func TestProviderSchedulingPersistentPilotQuotaEvidenceControlsRetry(t *testing.T) {
	const quotaBody = `{"error":{"type":"usage_limit_reached","message":"You've hit your usage limit.","resets_in_seconds":3600}}`
	for _, tc := range []struct {
		name         string
		body         string
		status       int
		legacy       bool
		recover      bool
		wantStatus   int
		wantSends    int32
		wantWaits    int
		wantCategory string
		wantStop     string
		wantSource   string
	}{
		{name: "bare 429", body: `{"error":{"message":"temporary upstream rejection"}}`, status: 429, recover: true, wantStatus: 200, wantSends: 2, wantWaits: 1},
		{name: "unscoped quota 429", body: quotaBody, status: 429, wantStatus: 429, wantSends: 1},
		{name: "unscoped quota on 502", body: quotaBody, status: 502, wantStatus: 429, wantSends: 1},
		{name: "legacy quota 429", body: quotaBody, status: 429, legacy: true, wantStatus: 429, wantSends: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newProviderBudgetClock(time.Now(), true)
			var attempts atomic.Int32
			allowlist := "[gpt-6.2-sol]"
			if tc.legacy {
				allowlist = "[]"
			}
			f := newPersistentPilotHTTP(t, allowlist, -1, clock, func(w http.ResponseWriter, _ *http.Request) {
				n := attempts.Add(1)
				if tc.recover && n > 1 {
					persistentPilotStart(w, "resp-success")
					persistentPilotSucceed(w, "recovered-without-quota-authority")
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			})
			ctx, cancel := context.WithTimeout(coreauth.WithRequestBudget(t.Context()), 10*time.Second)
			defer cancel()
			w := callPersistentPilot(ctx, f, "/v1/chat/completions", persistentPilotChat)
			trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
			if w.Code != tc.wantStatus || attempts.Load() != tc.wantSends || len(clock.waits) != tc.wantWaits || ojson.Get(trace, "send_count").Int() != int64(tc.wantSends) ||
				strings.Contains(w.Body.String(), "recovered-without-quota-authority") != tc.recover {
				t.Fatalf("unexpected retry pacing: status=%d sends=%d waits=%d body=%s trace=%s", w.Code, attempts.Load(), len(clock.waits), w.Body, trace)
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotTerminalEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, code, stop, public string
		status                   int
		local                    bool
	}{
		{"local validation", "", "local_validation", "invalid_request", 400, true},
		{"upstream validation", "invalid_value", "upstream_validation", "invalid_request", 400, false},
		{"upstream safety policy", "content_policy_violation", "upstream_policy", "upstream_policy", 400, false},
		{"route permission", "permission_denied", "route_permission_denied", "route_permission_denied", 502, false},
		{"credential revoked", "token_revoked", "credential_revoked", "credential_revoked", 502, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newProviderBudgetClock(time.Now(), true)
			var sends atomic.Int32
			logs := t.TempDir()
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, func(w http.ResponseWriter, _ *http.Request) {
				if sends.Add(1) > 1 {
					persistentPilotStart(w, "resp-success")
					persistentPilotSucceed(w, "not-allowed")
					return
				}
				persistentPilotStart(w, "resp-hidden-CANARY")
				writePilotEvent(w, `{"type":"response.failed","response":{"error":{"message":"UPSTREAM-CANARY"}}}`, "response.error.code", tc.code)
			}, WithRequestLoggerFactory(func(*config.Config, string) logging.RequestLogger {
				return logging.NewFileRequestLogger(true, logs, logs, 10)
			}))
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			input := `{"model":"gpt-6.2-sol","stream":true,"input":"PAYLOAD-CANARY"}`
			if tc.local {
				input = `{"model":"gpt-6.2-sol","stream":true,"input":"PAYLOAD-CANARY","previous_response_id":"resp_ag_compact_123"}`
			}
			w := callPersistentPilot(ctx, f, "/v1/responses", input)
			trace := awaitPilotTerminalTrace(t, ctx, f, w.Header().Get("X-Request-ID"))
			wantSends := int32(1)
			if tc.local {
				wantSends = 0
			}
			if w.Code != tc.status || sends.Load() != wantSends || len(clock.waits) != 0 ||
				ojson.Get(trace, "send_count").Int() != int64(wantSends) || strings.Contains(w.Body.String(), "not-allowed") {
				t.Fatalf("wrong terminal: status=%d sends=%d body=%s trace=%s", w.Code, sends.Load(), w.Body, trace)
			}
			_ = logs
		})
	}
}

var pilotValidationClients = []struct {
	name, path, input string
}{
	{"responses", "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"PAYLOAD-CANARY"}`},
	{"chat", "/v1/chat/completions", persistentPilotChat},
}

func TestProviderSchedulingPilotValidationUpstreamCode(t *testing.T) {
	for _, client := range pilotValidationClients {
		t.Run(client.name, func(t *testing.T) {
			testPilotValidationUpstreamCode(t, client.path, client.input)
		})
	}
}

func testPilotValidationUpstreamCode(t *testing.T, path, input string) {
	t.Helper()
	for _, tc := range []struct {
		code, evidence, public, stop, message string
	}{
		{"invalid_prompt", "invalid_prompt", "invalid_request", "upstream_validation", "The upstream rejected this request."},
		{"invalid_value", "invalid_value", "invalid_request", "upstream_validation", "The upstream rejected this request."},
		{"unsupported_value", "unsupported_value", "invalid_request", "upstream_validation", "The upstream rejected this request."},
		{"context_length_exceeded", "context_length_exceeded", "invalid_request", "upstream_validation", "The input exceeds the model's context or size limit. Shorten it and try again."},
		{"context_too_large", "context_too_large", "invalid_request", "upstream_validation", "The input exceeds the model's context or size limit. Shorten it and try again."},
		{"message_too_big", "message_too_big", "invalid_request", "upstream_validation", "The input exceeds the model's context or size limit. Shorten it and try again."},
		{" message_too_big ", "", "invalid_request", "upstream_validation", "The upstream rejected this request."},
		{"MESSAGE_TOO_BIG", "", "invalid_request", "upstream_validation", "The upstream rejected this request."},
		{"string_above_max_length", "string_above_max_length", "invalid_request", "upstream_validation", "The input exceeds the model's context or size limit. Shorten it and try again."},
		{"previous_response_not_found", "previous_response_not_found", "invalid_request", "upstream_validation", "The upstream rejected this request."},
		{"invalid_encrypted_content", "invalid_encrypted_content", "invalid_request", "upstream_validation", "The upstream rejected this request."},
		{"thinking_signature_invalid", "thinking_signature_invalid", "invalid_request", "upstream_validation", "The upstream rejected this request."},
		{"UNKNOWN-CANARY", "", "upstream_policy", "upstream_policy", "The upstream's policy rejected this request."},
		{"", "", "upstream_policy", "upstream_policy", "The upstream's policy rejected this request."},
	} {
		transports := []string{"HTTP", "SSE"}
		if strings.EqualFold(strings.TrimSpace(tc.code), "message_too_big") {
			transports = append(transports, "SSE-top-level")
		}
		for _, transport := range transports {
			name := tc.code
			switch name {
			case "UNKNOWN-CANARY":
				name = "policy-unknown"
			case "":
				name = "policy-unstructured"
			}
			t.Run(transport+"/"+name, func(t *testing.T) {
				clock := newProviderBudgetClock(time.Now(), true)
				var sends atomic.Int32
				f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, func(w http.ResponseWriter, _ *http.Request) {
					sends.Add(1)
					kind := "invalid_request_error"
					if tc.public == "upstream_policy" {
						kind = "image_generation_user_error"
					}
					body := ojson.NewDocString(`{"error":{"message":"RAW-CANARY invalid_encrypted_content"}}`)
					_ = body.Set("error.type", kind)
					if tc.code != "" {
						_ = body.Set("error.code", tc.code)
					}
					if transport == "HTTP" {
						w.WriteHeader(http.StatusBadRequest)
						_, _ = w.Write(body.Bytes())
						return
					}
					persistentPilotStart(w, "resp-CANARY")
					if transport == "SSE-top-level" {
						_, _ = fmt.Fprintf(w, "data: {\"type\":\"error\",\"error_type\":%q,\"code\":%q,\"message\":\"RAW-CANARY\"}\n\n", kind, tc.code)
						return
					}
					_, _ = fmt.Fprintf(w, "data: {\"type\":\"response.failed\",\"response\":%s}\n\n", body.Bytes())
				})
				w, trace, event := callPilotValidationWithEvidence(t, f, path, input)
				body := w.Body.String()
				// Known validation codes stay terminal: one send, no same-provider retry.
				if sends.Load() != 1 || len(clock.waits) != 0 || ojson.Get(trace, "send_count").Int() != 1 || w.Code == http.StatusOK && strings.Contains(body, "resp-recovered") {
					t.Fatalf("validation was retried: status=%d sends=%d body=%s trace=%s event=%s", w.Code, sends.Load(), body, trace, event)
				}
			})
		}
	}
}

func TestProviderSchedulingPilotValidationWithoutStructuredCode(t *testing.T) {
	for _, client := range pilotValidationClients {
		for _, tc := range []struct {
			name, codeField string
		}{
			{"non-string", `,"code":["invalid_encrypted_content"]`},
			{"unknown", `,"code":"UNKNOWN-CANARY"`},
			{"missing", ""},
			{"plain-text", ""},
		} {
			for _, transport := range []string{"HTTP", "SSE"} {
				if tc.name == "plain-text" && transport == "SSE" {
					continue
				}
				t.Run(client.name+"/"+transport+"/"+tc.name, func(t *testing.T) {
					clock := newProviderBudgetClock(time.Now(), true)
					var sends atomic.Int32
					raw := "RAW-CANARY invalid_encrypted_content"
					if tc.name == "non-string" {
						raw = "RAW-CANARY"
					}
					f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 1, clock, func(w http.ResponseWriter, _ *http.Request) {
						if sends.Add(1) > 1 {
							persistentPilotStart(w, "resp-recovered")
							persistentPilotSucceed(w, "validation-recovered")
							return
						}
						if tc.name == "plain-text" {
							http.Error(w, raw, http.StatusBadRequest)
							return
						}
						body := fmt.Sprintf(`{"error":{"type":"invalid_request_error","message":%q%s}}`, raw, tc.codeField)
						if transport == "HTTP" {
							w.Header().Set("Content-Type", "application/json")
							w.WriteHeader(http.StatusBadRequest)
							_, _ = fmt.Fprint(w, body)
							return
						}
						persistentPilotStart(w, "resp-CANARY")
						_, _ = fmt.Fprintf(w, "data: {\"type\":\"response.failed\",\"response\":%s}\n\n", body)
					})
					w, trace, event := callPilotValidationWithEvidence(t, f, client.path, client.input)
					body := w.Body.String()
					// An unstructured 400 is not a same-provider retry.
					if sends.Load() != 1 || len(clock.waits) != 0 ||
						strings.Contains(body, "validation-recovered") || ojson.Get(trace, "send_count").Int() != 1 {
						t.Fatalf("wrong recovery: status=%d sends=%d waits=%d body=%s trace=%s event=%s", w.Code, sends.Load(), len(clock.waits), body, trace, event)
					}
				})
			}
		}
	}
}

func callPilotValidationWithEvidence(t *testing.T, f *inventoryHarness, path, input string) (*httptest.ResponseRecorder, string, string) {
	t.Helper()
	prev := redisqueue.Enabled()
	redisqueue.SetEnabled(true)
	defer redisqueue.SetEnabled(prev)
	events, unsubscribe := redisqueue.SubscribeErrors()
	defer unsubscribe()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	w := callPersistentPilot(ctx, f, path, input)
	trace := awaitPilotTerminalTrace(t, ctx, f, w.Header().Get("X-Request-ID"))
	select {
	case payload := <-events:
		return w, trace, string(payload)
	case <-ctx.Done():
		t.Fatalf("missing error event: status=%d body=%s trace=%s", w.Code, w.Body, trace)
		return nil, "", ""
	}
}

func TestProviderSchedulingPilotMixedRouteDenialAtLimit(t *testing.T) {
	var a, b atomic.Int32
	f := newPersistentPilotHTTPWithYAML(t, "[gpt-6.2-sol]", 0, newProviderBudgetClock(time.Now(), true), 1, 2, "", func(w http.ResponseWriter, _ *http.Request) { a.Add(1); http.Error(w, "RAW-CANARY", 502) })
	addPersistentPilotCodex(t, f, "backup", "10", func(w http.ResponseWriter, _ *http.Request) {
		b.Add(1)
		http.Error(w, `{"error":{"code":"permission_denied","message":"RAW-CANARY"}}`, 403)
	})
	w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
	trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
	code := ojson.Get(w.Body.String(), "error.code").String()
	if w.Code != 502 || a.Load() != 1 || b.Load() != 1 || (code != "upstream_authentication_required" && code != "upstream_unavailable") || strings.Contains(trace+w.Body.String(), "CANARY") {
		t.Fatalf("status=%d sends=%d+%d body=%s trace=%s", w.Code, a.Load(), b.Load(), w.Body, trace)
	}
}

func TestProviderSchedulingCatalogDenialWaitsForCoolingPeer(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), true)
	var primary, backup atomic.Int32
	f := newPersistentPilotHTTPWithYAML(t, "[]", -1, clock, 1, 2, "", func(w http.ResponseWriter, _ *http.Request) {
		if primary.Add(1) == 1 {
			w.Header().Set("Retry-After", "1")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, `{"error":{"type":"invalid_request_error","code":"server_is_overloaded","param":"model","message":"RAW-CANARY"}}`)
			return
		}
		persistentPilotStart(w, "resp-recovered")
		persistentPilotSucceed(w, "primary-recovered")
	})
	addPersistentPilotCodex(t, f, "backup", "5", func(w http.ResponseWriter, _ *http.Request) {
		backup.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"type":"invalid_request_error","code":"model_not_in_accessible_catalog","param":"model","message":"RAW-CANARY"}}`)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	w := callPersistentPilot(ctx, f, "/v1/chat/completions", persistentPilotChat)
	trace := awaitPilotTerminalTrace(t, ctx, f, w.Header().Get("X-Request-ID"))
	if w.Code != http.StatusOK || primary.Load() != 2 || backup.Load() != 1 || len(clock.waits) != 1 || ojson.Get(trace, "round").Int() != 1 ||
		!strings.Contains(w.Body.String(), "primary-recovered") || strings.Contains(w.Body.String()+trace, "CANARY") {
		t.Fatalf("status=%d primary=%d backup=%d waits=%d body=%s trace=%s", w.Code, primary.Load(), backup.Load(), len(clock.waits), w.Body, trace)
	}
}

func TestProviderSchedulingCatalogDenialUsesReadyPeer(t *testing.T) {
	var primary, backup atomic.Int32
	f := newPersistentPilotHTTPWithYAML(t, "[]", -1, newProviderBudgetClock(time.Now(), true), 1, 2, "", func(w http.ResponseWriter, _ *http.Request) {
		primary.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"type":"invalid_request_error","code":"model_not_in_accessible_catalog","param":"model","message":"RAW-CANARY"}}`)
	})
	addPersistentPilotCodex(t, f, "backup", "5", func(w http.ResponseWriter, _ *http.Request) {
		backup.Add(1)
		persistentPilotStart(w, "resp-backup")
		persistentPilotSucceed(w, "backup-success")
	})
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	w := callPersistentPilot(ctx, f, "/v1/chat/completions", persistentPilotChat)
	if w.Code != http.StatusOK || primary.Load() != 1 || backup.Load() != 1 || !strings.Contains(w.Body.String(), "backup-success") {
		t.Fatalf("status=%d primary=%d backup=%d body=%s", w.Code, primary.Load(), backup.Load(), w.Body)
	}
}

func TestProviderSchedulingPersistentPilotStructuredFailureScope(t *testing.T) {
	for _, tc := range []struct {
		name, envelope, stop, result string
		status, wantStatus           int
		primary, backup              int32
		waits                        int
		primaryFailsFirst            bool
		credentials                  int
	}{
		{"model_denial_is_route_local", `{"error":{"type":"invalid_request_error","code":"model_not_found","param":"model","message":"RAW-CANARY"}}`, "route_model_unsupported", "route_model_unsupported", 404, 502, 1, 0, 0, false, 1},
		{"catalog_denial_is_route_local", `{"error":{"type":"invalid_request_error","code":"model_not_in_accessible_catalog","param":"model","message":"RAW-CANARY"}}`, "route_model_unsupported", "route_model_unsupported", 400, 502, 1, 0, 0, false, 1},
		{"explicit_overload_is_transient", `{"error":{"type":"invalid_request_error","code":"server_is_overloaded","param":"model","message":"RAW-CANARY"}}`, "", "primary-recovered", 503, 200, 2, 0, 1, false, 1},
		{"specific_validation_without_param_is_terminal", `{"error":{"type":"invalid_request_error","code":"string_above_max_length","param":null,"message":"RAW-CANARY"}}`, "upstream_validation", "invalid_request", 400, 400, 1, 0, 0, false, 1},
		{"unknown_code_with_param_remains_recoverable", `{"error":{"type":"invalid_request_error","code":"unknown_rejection","param":"model","message":"RAW-CANARY"}}`, "", "primary-recovered", 503, 200, 2, 0, 1, false, 1},
		{"route_rejection_cannot_open_another_round", `{"error":{"type":"permission_error","code":"permission_denied","message":"RAW-CANARY"}}`, "route_permission_denied", "route_permission_denied", 403, 502, 1, 1, 0, true, 1},
		{"same_round_rejection_does_not_discard_prior_transient", `{"error":{"type":"permission_error","code":"permission_denied","message":"RAW-CANARY"}}`, "", "primary-recovered", 403, 200, 2, 1, 1, true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newProviderBudgetClock(time.Now(), true)
			var primary, backup atomic.Int32
			reject := func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.envelope)
			}
			f := newPersistentPilotHTTPWithYAML(t, "[gpt-6.2-sol]", -1, clock, 1, tc.credentials, "", func(w http.ResponseWriter, _ *http.Request) {
				if primary.Add(1) == 1 {
					if tc.primaryFailsFirst {
						http.Error(w, "RAW-CANARY", http.StatusBadGateway)
					} else {
						reject(w)
					}
					return
				}
				persistentPilotStart(w, "resp-fresh-primary")
				persistentPilotSucceed(w, "primary-recovered")
			})
			if tc.backup > 0 {
				addPersistentPilotCodex(t, f, "backup", "10", func(w http.ResponseWriter, _ *http.Request) {
					if backup.Add(1) == 1 && tc.primaryFailsFirst {
						reject(w)
						return
					}
					persistentPilotStart(w, "resp-fresh-backup")
					persistentPilotSucceed(w, "backup-success")
				})
			}
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			w := callPersistentPilot(ctx, f, "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"fixture"}`)
			trace := awaitPilotTerminalTrace(t, ctx, f, w.Header().Get("X-Request-ID"))
			body := w.Body.String()
			sends, stop := ojson.Get(trace, "send_count").Int(), ojson.Get(trace, "retry_stop_reason").String()
			resultOK := strings.Contains(body, tc.result)
			if tc.wantStatus != http.StatusOK {
				resultOK = ojson.Get(body, "error.code").String() == tc.result
			}
			if w.Code != tc.wantStatus || primary.Load() != tc.primary || backup.Load() != tc.backup || len(clock.waits) != tc.waits ||
				sends != int64(tc.primary+tc.backup) || stop != tc.stop || !resultOK {
				t.Fatalf("status=%d primary=%d backup=%d waits=%d counted=%d stop=%q\nbody=%s\ntrace=%s", w.Code, primary.Load(), backup.Load(), len(clock.waits), sends, stop, body, trace)
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotUnclassifiedUpstreamRecovers(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func(*testing.T, http.ResponseWriter)
	}{
		{"ordinary-403", func(_ *testing.T, w http.ResponseWriter) { http.Error(w, "RAW-FAILURE-CANARY", 403) }},
		{"unrecognized-422", func(_ *testing.T, w http.ResponseWriter) {
			http.Error(w, `{"error":{"code":"unknown_rejection","message":"RAW-FAILURE-CANARY"}}`, 422)
		}},
		{"unknown-stream-failure", func(_ *testing.T, w http.ResponseWriter) {
			persistentPilotStart(w, "resp-hidden-CANARY")
			fmt.Fprint(w, "data: {\"type\":\"response.failed\",\"response\":{\"status_code\":403,\"error\":{\"code\":\"unrecognized\",\"message\":\"RAW-FAILURE-CANARY\"}}}\n\n")
		}},
		{"disconnected-after-preamble", func(t *testing.T, w http.ResponseWriter) {
			// An incomplete chunked HTTP response, not a terminal SSE event.
			persistentPilotStart(w, "resp-hidden-CANARY")
			conn, _, errHijack := w.(http.Hijacker).Hijack()
			if errHijack != nil {
				t.Error(errHijack)
				return
			}
			_ = conn.Close()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A disconnected producer may release its slot after the first
			// wait starts. Use the real wake signal and measure elapsed backoff:
			// a clock that jumps to the capacity alarm skips the release.
			var sends atomic.Int32
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, nil, func(w http.ResponseWriter, _ *http.Request) {
				if sends.Add(1) == 1 {
					tc.fail(t, w)
					return
				}
				persistentPilotStart(w, "resp-success")
				persistentPilotSucceed(w, "recovered-request")
			})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			w := callPersistentPilot(ctx, f, "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"PAYLOAD-CANARY"}`)
			trace := awaitPilotTerminalTrace(t, ctx, f, w.Header().Get("X-Request-ID"))
			body := w.Body.String()
			recover := tc.name == "disconnected-after-preamble"
			wantSends := int32(1)
			if recover {
				wantSends = 2
			}
			waitMS := ojson.Get(trace, "wait_ms").Int()
			if sends.Load() != wantSends || (recover && waitMS < 900) || (!recover && waitMS != 0) || strings.Contains(body, "recovered-request") != recover ||
				ojson.Get(trace, "send_count").Int() != int64(wantSends) || strings.Contains(body+trace, "CANARY") {
				t.Fatalf("wrong recovery outcome: status=%d sends=%d body=%s trace=%s", w.Code, sends.Load(), body, trace)
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotResponseStatusRateLimitRecovery(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), true)
	var attempts atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			persistentPilotStart(w, "resp-failed-envelope-429")
			fmt.Fprint(w, "data: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp-failed-envelope-429\",\"status\":\"failed\",\"error\":{\"status\":429,\"message\":\"RAW-FAILURE-CANARY\"}}}\n\n")
			return
		}
		persistentPilotStart(w, "resp-success")
		persistentPilotSucceed(w, "recovered-envelope-429")
	})
	ctx := coreauth.WithRequestBudget(t.Context())
	w := callPersistentPilot(ctx, f, "/v1/chat/completions", persistentPilotChat)
	raw := w.Body.String()
	if w.Code != http.StatusOK || attempts.Load() != 2 || len(clock.waits) != 1 || strings.Contains(raw, "CANARY") || !strings.Contains(raw, "recovered-envelope-429") {
		t.Fatalf("response-level 429 recovery: status=%d sends=%d waits=%d body=%s", w.Code, attempts.Load(), len(clock.waits), raw)
	}
}

func TestProviderSchedulingPersistentPilotResponsesRetryAfter(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), true)
	var attempts atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			w.Header().Set("Retry-After", "42")
			http.Error(w, "temporary overload", http.StatusBadGateway)
			return
		}
		persistentPilotStart(w, "resp-success")
		persistentPilotSucceed(w, "recovered-responses")
	})
	useUniformProviderRetry(t, f, 1, 60, 120, 0)
	w := callPersistentPilot(t.Context(), f, "/v1/responses", `{"model":"gpt-6.2-sol","stream":true,"input":"hello"}`)
	raw := w.Body.String()
	if w.Code != 200 || attempts.Load() != 2 || strings.Contains(raw, "resp-failed-long") ||
		strings.Count(raw, `"type":"response.created"`) != 1 || strings.Count(raw, `"type":"response.completed"`) != 1 || !strings.Contains(raw, "recovered-responses") {
		t.Fatalf("expected one coherent Responses stream: status=%d sends=%d body=%s", w.Code, attempts.Load(), raw)
	}
	select {
	case wait := <-clock.waits:
		if wait != 42*time.Second {
			t.Fatalf("same-credential wait = %v, want the HTTP Retry-After of 42s", wait)
		}
	default:
		t.Fatal("missing same-credential wait")
	}
}

func TestProviderSchedulingPersistentPilotChatIncident(t *testing.T) {
	for _, model := range []string{persistentPilotModel, "pilot-control-model"} {
		t.Run(model, func(t *testing.T) {
			var attempts atomic.Int32
			clock := newProviderBudgetClock(time.Now(), true)
			f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", -1, clock, func(w http.ResponseWriter, _ *http.Request) {
				n := attempts.Add(1)
				if n <= 3 {
					id := fmt.Sprintf("resp-failed-%d", n)
					persistentPilotStart(w, id)
					persistentPilotFail(w, id)
					return
				}
				persistentPilotStart(w, "resp-success")
				persistentPilotSucceed(w, "recovered-on-fourth")
			})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			w := callPersistentPilot(ctx, f, "/v1/chat/completions", setPilotFixtureField(persistentPilotChat, "model", model))
			raw := w.Body.String()
			if w.Code != http.StatusOK || attempts.Load() != 4 || len(clock.waits) != 3 || !strings.Contains(raw, "recovered-on-fourth") {
				t.Fatalf("model %s used a private retry cadence: status=%d sends=%d waits=%d body=%s", model, w.Code, attempts.Load(), len(clock.waits), raw)
			}
		})
	}
}

func TestProviderSchedulingPersistentPilotUnmatchedCaller(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), false)
	var attempts atomic.Int32
	f := newPersistentPilotHTTP(t, "[gpt-6.2-sol]", 0, clock, func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	w := httptest.NewRecorder()
	servePersistentPilot(ctx, f, w, "/v1/chat/completions", persistentPilotChat, "outside-pilot")
	if w.Code != http.StatusBadGateway || attempts.Load() != 1 || len(clock.waits) != 0 || !ordinaryChatWithoutTrace(f, w) {
		t.Fatalf("unmatched caller entered the pilot: status=%d sends=%d waits=%d body=%s", w.Code, attempts.Load(), len(clock.waits), w.Body)
	}
}

func TestProviderSchedulingPersistentPilotEmptyAllowlist(t *testing.T) {
	clock := newProviderBudgetClock(time.Now(), true)
	var attempts atomic.Int32
	f := newPersistentPilotHTTP(t, "[]", 1, clock, func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			persistentPilotStart(w, "resp-unlisted-failed")
			persistentPilotFail(w, "resp-unlisted-failed")
			return
		}
		persistentPilotStart(w, "resp-unlisted-success")
		persistentPilotSucceed(w, "recovered-with-legacy-empty-list")
	})
	w := callPersistentPilot(t.Context(), f, "/v1/chat/completions", persistentPilotChat)
	trace := readSchedulingTraceForTest(t, f, w.Header().Get("X-Request-ID"))
	if w.Code != http.StatusOK || attempts.Load() != 2 || len(clock.waits) != 1 || ojson.Get(trace, "round").Int() != 1 || !strings.Contains(w.Body.String(), "recovered-with-legacy-empty-list") {
		t.Fatalf("legacy empty model list changed recovery: status=%d sends=%d waits=%d body=%s trace=%s", w.Code, attempts.Load(), len(clock.waits), w.Body, trace)
	}
}
