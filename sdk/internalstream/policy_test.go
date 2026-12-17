package internalstream

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

var rejection = []byte(`{"error":{"type":"invalid_request_error","code":"unsupported_parameter","param":"stream"}}`)

func fixture() Route {
	return Route{Provider: "demo", Model: "model", Endpoint: "https://example.invalid/private", Identity: "identity-never-logged", Capability: "text", Protocol: "chat-completions", Compatible: true}
}
func TestRouteSelection(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Route, *Policy)
		want   string
	}{
		{"default", func(*Route, *Policy) {}, "aggregate"},
		{"manual", func(r *Route, p *Policy) { r.Legacy = []string{} }, "legacy_limit"},
		{"legacy", func(r *Route, p *Policy) { r.Legacy = []string{"model"} }, "aggregate"},
		{"native", func(r *Route, p *Policy) { r.Native = true }, "native"},
		{"existing", func(r *Route, p *Policy) { r.Existing = true }, "existing"},
		{"unknown", func(r *Route, p *Policy) { r.Compatible = false }, "incompatible"},
		{"off", func(r *Route, p *Policy) { p.Mode = "off"; p.Providers = map[string]Provider{"demo": {Mode: "auto"}} }, "disabled"},
		{"exclude", func(r *Route, p *Policy) {
			p.Providers = map[string]Provider{"demo": {ExcludeModels: []string{"model"}}}
		}, "excluded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, p := fixture(), Policy{}
			tc.change(&r, &p)
			d := Decide(WithPolicy(t.Context(), p, ""), r)
			if d.Reason != tc.want || d.Aggregate != (tc.want == "aggregate") || d.Idle != 300*time.Second {
				t.Fatal(d.Reason)
			}
		})
	}
}
func TestCompatibilityPersistence(t *testing.T) {
	dir := t.TempDir()
	ctx := WithPolicy(t.Context(), Policy{}, dir)
	now := time.Now().UTC().Add(-time.Hour)
	c := storeFor(dir)
	c.now = func() time.Time { return now }
	r := fixture()
	ctx = WithAttempt(ctx, false)
	if !Decide(ctx, r).Reject(400, rejection) || Finish(ctx, true, 1) != 400 || !CommitRejection(ctx) {
		t.Fatal("missed rejection")
	}
	raw, err := os.ReadFile(c.path)
	if err != nil || strings.Contains(string(raw), r.Identity) || strings.Contains(string(raw), "example.invalid") {
		t.Fatal("unsafe or missing cache")
	}
	stores.Delete(c.path)
	ctx = WithPolicy(t.Context(), Policy{}, dir)
	db := storeFor(dir)
	db.now = func() time.Time { return now.Add(23 * time.Hour) }
	if Decide(ctx, r).Reason != "cached" {
		t.Fatal("restart lost cache")
	}
	for i := 0; i < 6; i++ {
		other := r
		f := []*string{&other.Provider, &other.Endpoint, &other.Model, &other.Identity, &other.Protocol, &other.Capability}
		*f[i] += "-other"
		if !Decide(ctx, other).Aggregate {
			t.Fatalf("cache crossed scope %d", i)
		}
	}
	db.now = func() time.Time { return now.Add(24 * time.Hour) }
	if !Decide(ctx, r).Aggregate {
		t.Fatal("hit renewed TTL")
	}
	db.now = time.Now
	ctx = WithAttempt(ctx, false)
	if !Decide(ctx, r).Reject(422, rejection) || Finish(ctx, true, 1) != 422 || !CommitRejection(ctx) {
		t.Fatal("failed learning")
	}
	entries, _, dirty := Snapshot(dir)
	if dirty || len(entries) != 1 {
		t.Fatal(entries)
	}
	if err := Clear(dir, entries[0].ID); err != nil {
		t.Fatal(err)
	}
	stores.Delete(db.path)
	if !Decide(WithPolicy(t.Context(), Policy{}, dir), r).Aggregate {
		t.Fatal("clear not persisted")
	}
	if err := os.WriteFile(db.path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if len(newCache(db.path).data) != 0 {
		t.Fatal("corrupt cache accepted")
	}
}
func TestStrictEvidence(t *testing.T) {
	for _, s := range []int{401, 403, 429, 502, 503, 504} {
		if Decide(t.Context(), fixture()).Reject(s, rejection) {
			t.Fatal(s)
		}
	}
	for _, b := range []string{`{"error":{"code":"unsupported_parameter","param":"stream"},"response":{"usage":{"output_tokens":7}}}`, `{"error":{"code":"unsupported_parameter","param":"stream","param":"tools"}}`, `{"error":{"message":"unsupported stream"}}`, `{"error":{"code":"invalid_request_error","param":"stream"}}`, `{"error":{"code":"unsupported_parameter","param":"tools"}}`, `{"error":{"code":"unsupported_parameter","param":"stream","type":"insufficient_quota"}}`} {
		if Decide(t.Context(), fixture()).Reject(400, []byte(b)) {
			t.Fatal(b)
		}
	}
	ctx := WithAttempt(WithPolicy(context.Background(), Policy{}, t.TempDir()), false)
	d := Decide(ctx, fixture())
	Finish(ctx, true, 1)
	if d.Reject(400, rejection) || Reject(ctx, 400, rejection) {
		t.Fatal("late callback")
	}
}
func TestUsageMirrorsFinalReportOnce(t *testing.T) {
	dir := t.TempDir()
	base := WithPolicy(t.Context(), Policy{}, dir)
	for i := range 3 {
		ctx := WithAttempt(base, false)
		Decide(ctx, fixture())
		if i == 0 {
			ObserveUsage(ctx, 10, 2, 1, 5)
		}
		Finish(ctx, false, 1)
		if i != 2 {
			ObserveUsage(ctx, 10, 2, 1, 5)
		} else {
			ObserveUsage(ctx, 0, 0, 0, 0)
		}
	}
	_, s, _ := Snapshot(dir)
	if len(s) != 1 || s[0].Samples != 2 || s[0].Count != 3 || s[0].Input != 20 || s[0].Output != 4 || s[0].Reasoning != 2 || s[0].Cached != 10 {
		t.Fatal(s)
	}
}
func TestOptionOnlyThenStreamRejection(t *testing.T) {
	base := WithPolicy(t.Context(), Policy{}, t.TempDir())
	r := fixture()
	r.Protocol = "chat-completions"
	a := WithAttempt(base, false)
	option := []byte(`{"error":{"code":"unsupported_parameter","param":"stream_options"}}`)
	if !Decide(a, r).Reject(400, option) || Finish(a, true, 1) != 400 || !CommitRejection(a) {
		t.Fatal("option")
	}
	a = WithAttempt(base, false)
	d := Decide(a, r)
	if !d.Aggregate || d.IncludeUsage || d.Reject(400, option) || !d.Reject(400, rejection) || Finish(a, true, 1) != 400 || !CommitRejection(a) {
		t.Fatal("stream")
	}
	if Decide(base, r).Aggregate {
		t.Fatal("stream rejection ignored")
	}
}
func TestConcurrentLearning(t *testing.T) {
	dir := t.TempDir()
	ctx := WithPolicy(t.Context(), Policy{}, dir)
	var w sync.WaitGroup
	for i := 0; i < 32; i++ {
		w.Go(func() {
			a := WithAttempt(ctx, false)
			d := Decide(a, fixture())
			d.Reject(400, rejection)
			Finish(a, true, 1)
			CommitRejection(a)
			Snapshot(dir)
		})
	}
	w.Wait()
	entries, stats, bad := Snapshot(dir)
	if len(entries) != 1 || len(stats) == 0 || bad {
		t.Fatal(entries, stats)
	}
}
