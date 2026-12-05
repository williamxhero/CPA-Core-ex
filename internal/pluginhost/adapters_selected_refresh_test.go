package pluginhost

import (
	"context"
	"testing"

	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestModelsForAuthRefreshRequiresDeclaredCapabilityAndFlagsRefresh(t *testing.T) {
	const provider = "selected-refresh-provider"
	var refreshFlags []bool
	modelsForAuth := func(_ context.Context, req pluginapi.AuthModelRequest) (pluginapi.ModelResponse, error) {
		refreshFlags = append(refreshFlags, req.Refresh)
		id := "cached-model"
		if req.Refresh {
			id = "fresh-model"
		}
		return pluginapi.ModelResponse{Provider: provider, Models: []pluginapi.ModelInfo{{ID: id}}}, nil
	}
	auth := &coreauth.Auth{ID: "selected-refresh-auth", Provider: provider}
	ctx := context.Background()

	declared := newHostWithRecords(capabilityRecord{id: "declared-refresh", plugin: pluginapi.Plugin{
		Capabilities: pluginapi.Capabilities{
			AuthProvider:         fakeAuthProvider{identifier: provider},
			ModelProvider:        modelProviderFunc{modelsForAuth: modelsForAuth},
			SelectedModelRefresh: true,
		},
	}})
	if !declared.SelectedModelRefreshSupported(provider) {
		t.Fatal("declared capability was not reported supported")
	}
	ordinary := declared.ModelsForAuth(ctx, auth)
	if !ordinary.Handled || len(ordinary.Models) != 1 || ordinary.Models[0].ID != "cached-model" {
		t.Fatalf("ordinary discovery = %#v, want the cached catalog", ordinary)
	}
	if len(refreshFlags) != 1 || refreshFlags[0] {
		t.Fatalf("ordinary discovery refresh flags = %v, want exactly [false]", refreshFlags)
	}
	refreshed := declared.ModelsForAuthRefresh(ctx, auth)
	if !refreshed.Supported || !refreshed.PluginCurrent || !refreshed.Handled || refreshed.Err != nil {
		t.Fatalf("refresh result = %#v, want a supported, current, handled discovery", refreshed)
	}
	if len(refreshed.Models) != 1 || refreshed.Models[0].ID != "fresh-model" {
		t.Fatalf("refreshed models = %#v, want the freshly discovered catalog", refreshed.Models)
	}
	if len(refreshFlags) != 2 || !refreshFlags[1] {
		t.Fatalf("refresh flags = %v, want a trailing true", refreshFlags)
	}

	undeclaredCalls := 0
	undeclared := newHostWithRecords(capabilityRecord{id: "undeclared-refresh", plugin: pluginapi.Plugin{
		Capabilities: pluginapi.Capabilities{
			AuthProvider: fakeAuthProvider{identifier: provider},
			ModelProvider: modelProviderFunc{modelsForAuth: func(context.Context, pluginapi.AuthModelRequest) (pluginapi.ModelResponse, error) {
				undeclaredCalls++
				return pluginapi.ModelResponse{Provider: provider, Models: []pluginapi.ModelInfo{{ID: "cached-model"}}}, nil
			}},
		},
	}})
	if undeclared.SelectedModelRefreshSupported(provider) {
		t.Fatal("undeclared capability was reported supported")
	}
	unsupported := undeclared.ModelsForAuthRefresh(ctx, auth)
	if unsupported.Supported || unsupported.Handled || undeclaredCalls != 0 {
		t.Fatalf("undeclared refresh = %#v calls=%d, want no lookup and nothing supported", unsupported, undeclaredCalls)
	}
}

func TestModelsForAuthEnsureRequiresDeclaredCapability(t *testing.T) {
	const provider = "ensure-provider"
	type flags struct{ refresh, ensure bool }
	seen := make([]flags, 0, 4)
	providerPlugin := modelProviderFunc{modelsForAuth: func(_ context.Context, req pluginapi.AuthModelRequest) (pluginapi.ModelResponse, error) {
		seen = append(seen, flags{refresh: req.Refresh, ensure: req.Ensure})
		return pluginapi.ModelResponse{Provider: provider, Models: []pluginapi.ModelInfo{{ID: "model"}}}, nil
	}}
	auth := &coreauth.Auth{ID: "ensure-auth", Provider: provider}
	ctx := context.Background()

	declared := newHostWithRecords(capabilityRecord{id: "declared-ensure", plugin: pluginapi.Plugin{
		Capabilities: pluginapi.Capabilities{
			AuthProvider:         fakeAuthProvider{identifier: provider},
			ModelProvider:        providerPlugin,
			SelectedModelRefresh: true,
		},
	}})
	// A passive lookup (management catalog fallback) must not ask for ensure.
	declared.ModelsForAuth(ctx, auth)
	// Ordinary registration asks the declared plugin to ensure a catalog.
	declared.ModelsForAuthEnsure(ctx, auth)
	// The operator refresh keeps its forced-refresh contract without ensure.
	declared.ModelsForAuthRefresh(ctx, auth)
	want := []flags{{}, {ensure: true}, {refresh: true}}
	if len(seen) != len(want) {
		t.Fatalf("requests = %#v, want %#v", seen, want)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Fatalf("request %d = %#v, want %#v", i, seen[i], want[i])
		}
	}

	seen = seen[:0]
	undeclared := newHostWithRecords(capabilityRecord{id: "undeclared-ensure", plugin: pluginapi.Plugin{
		Capabilities: pluginapi.Capabilities{
			AuthProvider:  fakeAuthProvider{identifier: provider},
			ModelProvider: providerPlugin,
		},
	}})
	undeclared.ModelsForAuthEnsure(ctx, auth)
	if len(seen) != 1 || seen[0] != (flags{}) {
		t.Fatalf("undeclared ensure requests = %#v, want one unchanged passive lookup", seen)
	}
}

func TestModelsForAuthRefreshRejectsReplacedPluginInstance(t *testing.T) {
	const provider = "selected-refresh-replaced-provider"
	const pluginID = "replaced-refresh"
	var host *Host
	providerPlugin := modelProviderFunc{modelsForAuth: func(_ context.Context, req pluginapi.AuthModelRequest) (pluginapi.ModelResponse, error) {
		if req.Refresh {
			// Simulate the plugin being replaced while the lookup is in flight.
			host.mu.Lock()
			host.activePluginPaths[pluginID] = "testdata/replaced.plugin"
			host.mu.Unlock()
			return pluginapi.ModelResponse{Provider: provider, Models: []pluginapi.ModelInfo{{ID: "stale-upstream-model"}}}, nil
		}
		return pluginapi.ModelResponse{Provider: provider, Models: []pluginapi.ModelInfo{{ID: "cached-model"}}}, nil
	}}
	host = newHostWithRecords(capabilityRecord{id: pluginID, plugin: pluginapi.Plugin{
		Capabilities: pluginapi.Capabilities{
			AuthProvider:         fakeAuthProvider{identifier: provider},
			ModelProvider:        providerPlugin,
			SelectedModelRefresh: true,
		},
	}})
	auth := &coreauth.Auth{ID: "replaced-refresh-auth", Provider: provider}
	result := host.ModelsForAuthRefresh(context.Background(), auth)
	if !result.Supported || result.PluginCurrent {
		t.Fatalf("refresh result = %#v, want supported but no longer current", result)
	}
}
