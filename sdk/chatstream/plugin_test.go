package chatstream

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestPluginStreamingNegotiation(t *testing.T) {
	const text = `{"messages":[{"role":"user","content":"hello"}]}`
	const image = `{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"local"}}]}]}`
	for _, tc := range []struct {
		name, original, body          string
		legacy                        []string
		negotiated, native, aggregate bool
	}{
		{"new model", text, text, nil, true, false, true},
		{"legacy empty", text, text, []string{}, true, false, false},
		{"legacy list", text, text, []string{"new"}, true, false, true},
		{"old host without allowlist", text, text, nil, false, false, false},
		{"old host with allowlist", text, text, []string{"new"}, false, false, true},
		{"old host empty", text, text, []string{}, false, false, false},
		{"native", text, text, nil, true, true, false},
		{"original multimodal", image, text, nil, true, false, false},
		{"translated multimodal", text, image, nil, true, false, false},
		{"original options", `{"stream_options":{"include_usage":true}}`, text, nil, true, false, false},
		{"translated options", text, `{"stream_options":{"include_usage":true}}`, nil, true, false, false},
		{"callback failure", text, text, []string{"new"}, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			route := PluginRoute{HostCallbackID: "id", Negotiated: tc.negotiated, Native: tc.native, Endpoint: "https://local.invalid/v1/chat/completions", Model: "new", Source: "openai", Protocol: Chat, Original: []byte(tc.original), Body: []byte(tc.body), Legacy: tc.legacy, Idle: time.Second}
			calls := 0
			plan := route.Resolve(func(ctx context.Context, method string, data []byte) ([]byte, error) {
				calls++
				var req pluginapi.HostInternalStreamingRequest
				if method != pluginabi.MethodHostInternalStreaming || json.Unmarshal(data, &req) != nil || (req.Legacy == nil) != (tc.legacy == nil) || !slices.Equal(req.Legacy, tc.legacy) || req.Model != "new" || req.HostCallbackID != "id" {
					t.Fatal("invalid policy request")
				}
				if tc.name == "callback failure" {
					return nil, errors.New("closed")
				}
				if req.Legacy != nil && len(req.Legacy) == 0 {
					return []byte(`{"ok":true,"result":{"aggregate":false}}`), nil
				}
				// Even a permissive reply cannot bypass local capability checks.
				return []byte(`{"ok":true,"result":{"aggregate":true,"include_usage":true,"idle":2000000000,"reason":"aggregate"}}`), nil
			})
			if plan.Aggregate != tc.aggregate || (calls == 1) != tc.negotiated || calls > 1 {
				t.Fatalf("plan=%+v calls=%d", plan, calls)
			}
			if tc.aggregate {
				if !ojson.GetBytes(plan.Body, "stream").Bool() || !ojson.GetBytes(plan.Body, "stream_options.include_usage").Bool() {
					t.Fatal("missing upstream stream parameters")
				}
			} else if string(plan.Body) != tc.body {
				t.Fatal("changed original path payload")
			}
			if tc.native && plan.Idle != 2*time.Second {
				t.Fatal("native SSE did not adopt host idle")
			}
		})
	}
}
