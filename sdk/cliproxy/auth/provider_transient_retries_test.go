package auth

import (
	"testing"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func TestManagerProviderTransientRetriesFollowsConfigReload(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	missing, err := internalconfig.ParseConfigBytes([]byte("port: 8317\n"))
	if err != nil {
		t.Fatal(err)
	}
	manager.SetConfig(missing)
	if got := manager.ProviderTransientRetries(); got != 6 {
		t.Fatalf("missing key = %d, want 6", got)
	}

	started := manager.ProviderTransientRetries()
	updated, err := internalconfig.ParseConfigBytes([]byte("routing:\n  retry:\n    provider-transient-retries: 4\n"))
	if err != nil {
		t.Fatal(err)
	}
	manager.SetConfig(updated)
	if started != 6 {
		t.Fatalf("value read before reload changed to %d", started)
	}
	if got := manager.ProviderTransientRetries(); got != 4 {
		t.Fatalf("after reload = %d, want 4", got)
	}

	for _, tc := range []struct {
		raw  string
		want int
	}{
		{raw: "provider-transient-retries: 0\n", want: 0},
		{raw: "provider-transient-retries: 20\n", want: 20},
	} {
		cfg, errParse := internalconfig.ParseConfigBytes([]byte(tc.raw))
		if errParse != nil {
			t.Fatal(errParse)
		}
		manager.SetConfig(cfg)
		if got := manager.ProviderTransientRetries(); got != tc.want {
			t.Fatalf("ProviderTransientRetries() = %d, want %d for %q", got, tc.want, tc.raw)
		}
	}
}
