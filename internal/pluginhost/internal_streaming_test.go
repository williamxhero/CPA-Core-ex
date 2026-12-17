package pluginhost

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/internalstream"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestInternalStreamingOwnedDecision(t *testing.T) {
	h := New()
	ctx := withPluginStreaming(internalstream.WithAttempt(t.Context(), false), pluginapi.ExecutorRequest{AuthProvider: "test", AuthID: "a"}, false)
	instance := &hostCallbackInstance{}
	id, closeID := h.openCallbackContextForPluginInstance(ctx, "p", instance)
	defer closeID()
	req, _ := json.Marshal(pluginapi.HostInternalStreamingRequest{HostCallbackID: id, Model: "m", Endpoint: "http://127.0.0.1/v1", Protocol: "chat-completions", Compatible: true})
	call := func(ctx context.Context) error {
		_, err := h.callFromPlugin(ctx, pluginabi.MethodHostInternalStreaming, req)
		return err
	}
	if call(withHostCallbackIdentity(t.Context(), "other", instance)) == nil || call(withHostCallbackIdentity(t.Context(), "p", &hostCallbackInstance{})) == nil {
		t.Fatal("accepted a callback from another plugin or instance")
	}
	owner := withHostCallbackIdentity(t.Context(), "p", instance)
	if err := call(owner); err != nil {
		t.Fatal(err)
	}
	if err := call(owner); err == nil {
		t.Fatal("second decision for same invocation")
	}
	closeID()
	if err := call(owner); !errors.Is(err, context.Canceled) {
		t.Fatalf("closed callback: %v", err)
	}
}

func TestInternalStreamingNativeAccounting(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		failed     int64
	}{
		{"complete", "data: [DONE]\n\n", 0},
		{"chat eof", `data: {"choices":[{"finish_reason":"stop"}]}` + "\n\n", 0},
		{"error", `data: {"type":"error","error":{"type":"failed"}}` + "\n\ndata: [DONE]\n\n", 1},
		{"truncated", "data: {\"type\":\"response.created\"}\n\n", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(tc.body))
			}))
			defer up.Close()
			dir := t.TempDir()
			h := New()
			ctx := internalstream.WithAttempt(internalstream.WithPolicy(t.Context(), internalstream.Policy{}, dir), false)
			ctx = withPluginStreaming(ctx, pluginapi.ExecutorRequest{AuthProvider: "fixture", AuthID: "a"}, true)
			id, closeID := h.openCallbackContextForPlugin(ctx, "p")
			defer closeID()
			payload, _ := json.Marshal(pluginapi.HostInternalStreamingRequest{HostCallbackID: id, Endpoint: up.URL, Model: "same", Protocol: "chat-completions"})
			if _, err := h.callFromPlugin(withHostCallbackPluginID(t.Context(), "p"), pluginabi.MethodHostInternalStreaming, payload); err != nil {
				t.Fatal(err)
			}
			response, err := h.newHTTPClientWithProxy(nil, "direct").DoStream(ctx, pluginapi.HTTPRequest{
				URL: up.URL, Method: http.MethodPost, Body: []byte(`{"model":"same","stream":true}`),
			})
			if err != nil {
				t.Fatal(err)
			}
			for chunk := range response.Chunks {
				if chunk.Err != nil {
					t.Fatal(chunk.Err)
				}
			}
			_, stats, _ := internalstream.Snapshot(dir)
			if len(stats) != 1 || stats[0].Reason != "native" || stats[0].Count != 1 || stats[0].Sends != 1 || stats[0].Failures != tc.failed {
				t.Fatalf("unexpected metrics: %+v", stats)
			}
		})
	}
}

func TestInternalStreamingOptionIsolation(t *testing.T) {
	h := New()
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(400)
		_, _ = w.Write([]byte(`{"error":{"code":"unsupported_parameter","param":"stream_options.include_usage"}}`))
	}))
	defer up.Close()
	base := internalstream.WithPolicy(t.Context(), internalstream.Policy{IdleTimeout: "10s"}, t.TempDir())
	decide := func(protocol, capability, auth string, native bool, legacy []string) (context.Context, pluginapi.HostInternalStreamingResponse) {
		ctx := withPluginStreaming(internalstream.WithAttempt(base, false), pluginapi.ExecutorRequest{AuthProvider: "test", AuthID: auth}, native)
		id, closeID := h.openCallbackContextForPlugin(ctx, "p")
		t.Cleanup(closeID)
		payload, _ := json.Marshal(pluginapi.HostInternalStreamingRequest{
			HostCallbackID: id, Endpoint: up.URL, Model: "same", Protocol: protocol, Capability: capability,
			Legacy: legacy, Compatible: true, Idle: time.Second,
		})
		raw, err := h.callFromPlugin(withHostCallbackPluginID(t.Context(), "p"), pluginabi.MethodHostInternalStreaming, payload)
		var envelope pluginabi.Envelope
		var decision pluginapi.HostInternalStreamingResponse
		if err != nil || json.Unmarshal(raw, &envelope) != nil || !envelope.OK || json.Unmarshal(envelope.Result, &decision) != nil || decision.Idle != 10*time.Second {
			t.Fatalf("decision: %v %s", err, raw)
		}
		return ctx, decision
	}
	ctx, d := decide("chat-completions", "text", "a", false, nil)
	if !d.Aggregate || !d.IncludeUsage {
		t.Fatal("initial Chat route missing aggregation")
	}
	response, err := h.newHTTPClientWithProxy(nil, "direct").DoStream(ctx, pluginapi.HTTPRequest{
		URL: up.URL, Method: http.MethodPost, Body: []byte(`{"model":"same","stream":true,"stream_options":{"include_usage":true}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	for chunk := range response.Chunks {
		if chunk.Err != nil {
			t.Fatal(chunk.Err)
		}
	}
	if status := internalstream.Finish(ctx, true, 1); status != 400 {
		t.Fatalf("missing refusal: %d", status)
	}
	if _, pending := decide("chat-completions", "text", "a", false, nil); !pending.Aggregate {
		t.Fatal("unverified rejection altered the compatibility cache")
	}
	if !internalstream.CommitRejection(ctx) {
		t.Fatal("verified Chat option rejection was not committed")
	}
	for _, tc := range []struct {
		protocol, capability, auth string
		native                     bool
		legacy                     []string
		want                       bool
	}{
		{"chat-completions", "text", "a", false, nil, true},
		{"responses", "text", "a", false, nil, true},
		{"messages", "text", "a", false, nil, true},
		{"chat-completions", "tools", "a", false, nil, true},
		{"chat-completions", "text", "b", false, nil, true},
		{"chat-completions", "text", "b", false, []string{}, false},
		{"chat-completions", "text", "b", false, []string{"other"}, false},
		{"chat-completions", "text", "b", false, []string{"same"}, true},
		{"chat-completions", "text", "b", true, nil, false},
		{"unknown", "text", "b", false, nil, false},
	} {
		_, d := decide(tc.protocol, tc.capability, tc.auth, tc.native, tc.legacy)
		if tc.auth == "a" && tc.protocol == "chat-completions" && tc.capability == "text" && (d.IncludeUsage || d.Reason != "cached_option") {
			t.Fatal("optional parameter disabled entire stream", d)
		}
		if d.Aggregate != tc.want {
			t.Errorf("%+v decision=%+v", tc, d)
		}
	}
}
