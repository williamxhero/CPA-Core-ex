package pluginhost

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

// wireRegistrationClient answers plugin registration with a fixed wire payload
// so tests can assert the exact JSON the host decodes.
type wireRegistrationClient struct {
	registration string
}

func (c *wireRegistrationClient) Call(_ context.Context, method string, _ []byte) ([]byte, error) {
	if method == pluginabi.MethodPluginRegister || method == pluginabi.MethodPluginReconfigure {
		return []byte(c.registration), nil
	}
	return []byte(`{"ok":true,"result":{}}`), nil
}

func (c *wireRegistrationClient) Shutdown() {}

func TestRPCRegistrationDecodesSelectedModelRefreshCapability(t *testing.T) {
	const registration = `{"ok":true,"result":{"schema_version":8,` +
		`"metadata":{"Name":"qwen-wire","Version":"1.0.0","Author":"qwen","GitHubRepository":"https://github.com/williamxhero/CPA-Qwen"},` +
		`"capabilities":{"model_provider":true,"auth_provider":true,"selected_model_refresh":true}}}`
	registered, errRegister := registerRPCPlugin(context.Background(), nil, "qwen-wire", &wireRegistrationClient{registration: registration}, pluginabi.MethodPluginRegister, nil)
	if errRegister != nil {
		t.Fatalf("registerRPCPlugin() error = %v", errRegister)
	}
	if !registered.Capabilities.SelectedModelRefresh {
		t.Fatal("selected_model_refresh wire flag was not decoded into the capability")
	}
	if registered.Capabilities.ModelProvider == nil {
		t.Fatal("model_provider wire flag was not decoded into the capability")
	}

	// The capability alone must not claim per-auth model discovery: a plugin
	// that declares only selected_model_refresh keeps ModelProvider nil.
	const withoutProvider = `{"ok":true,"result":{"schema_version":8,` +
		`"metadata":{"Name":"qwen-wire","Version":"1.0.0","Author":"qwen","GitHubRepository":"https://github.com/williamxhero/CPA-Qwen"},` +
		`"capabilities":{"selected_model_refresh":true}}}`
	registered, errRegister = registerRPCPlugin(context.Background(), nil, "qwen-wire", &wireRegistrationClient{registration: withoutProvider}, pluginabi.MethodPluginRegister, nil)
	if errRegister != nil {
		t.Fatalf("registerRPCPlugin() error = %v", errRegister)
	}
	if registered.Capabilities.ModelProvider != nil || registered.Capabilities.SelectedModelRefresh {
		t.Fatalf("capabilities = %#v, want no refresh contract without a model provider", registered.Capabilities)
	}

	// A string value from an older plugin must fail registration instead of
	// being read as a truthy capability.
	const stringFlag = `{"ok":true,"result":{"schema_version":8,` +
		`"metadata":{"Name":"qwen-wire","Version":"1.0.0","Author":"qwen","GitHubRepository":"https://github.com/williamxhero/CPA-Qwen"},` +
		`"capabilities":{"model_provider":true,"selected_model_refresh":"true"}}}`
	if _, errRegister := registerRPCPlugin(context.Background(), nil, "qwen-wire", &wireRegistrationClient{registration: stringFlag}, pluginabi.MethodPluginRegister, nil); errRegister == nil {
		t.Fatal("string selected_model_refresh decoded without error; the wire contract is boolean")
	}

	// The reverse mapping used for in-process and test plugins must round-trip.
	roundTrip := rpcCapabilitiesFromPlugin(pluginapi.Plugin{Capabilities: pluginapi.Capabilities{
		ModelProvider:        modelProviderFunc{},
		SelectedModelRefresh: true,
	}})
	if !roundTrip.SelectedModelRefresh || !roundTrip.ModelProvider {
		t.Fatalf("rpc capabilities = %#v, want model_provider and selected_model_refresh", roundTrip)
	}
}

// TestRPCModelForAuthEnsureWireName pins the exact request field the plugin SDK
// must decode for the cold-start contract; older plugins simply never see it.
func TestRPCModelForAuthEnsureWireName(t *testing.T) {
	raw, errMarshal := json.Marshal(rpcAuthModelRequest{AuthModelRequest: pluginapi.AuthModelRequest{AuthID: "ensure-auth", Ensure: true}})
	if errMarshal != nil {
		t.Fatalf("marshal ensured request: %v", errMarshal)
	}
	if !strings.Contains(string(raw), `"ensure":true`) {
		t.Fatalf("ensured wire payload = %s, want \"ensure\":true", raw)
	}
	if strings.Contains(string(raw), `"refresh"`) {
		t.Fatalf("ensured wire payload = %s, want no forced refresh hint", raw)
	}

	passive, errMarshal := json.Marshal(rpcAuthModelRequest{AuthModelRequest: pluginapi.AuthModelRequest{AuthID: "passive-auth"}})
	if errMarshal != nil {
		t.Fatalf("marshal passive request: %v", errMarshal)
	}
	if strings.Contains(string(passive), `"ensure"`) || strings.Contains(string(passive), `"refresh"`) {
		t.Fatalf("passive wire payload = %s, want the unchanged request", passive)
	}
}
