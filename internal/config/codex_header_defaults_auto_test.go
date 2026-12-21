package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSaveCodexHeaderDefaultsPreservesBothLayouts(t *testing.T) {
	for _, test := range []struct{ name, input, path string }{
		{"legacy", "# keep this comment\nport: 8317\n", "codex-header-defaults"},
		{"v8", "config-version: 8\n# keep this comment\noauth: {providers: {codex: {}}}\n", "header-defaults"},
	} {
		t.Run(test.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(test.input), 0600); err != nil {
				t.Fatal(err)
			}
			if err := SaveCodexHeaderDefaults(file, CodexHeaderDefaults{}, CodexHeaderDefaults{UserAgent: "codex_cli_rs/0.177.1", BetaFeatures: "multi_agent"}); err != nil {
				t.Fatal(err)
			}
			loaded, err := LoadConfig(file)
			if err != nil {
				t.Fatal(err)
			}
			if loaded.CodexHeaderDefaults.UserAgent != "codex_cli_rs/0.177.1" || loaded.CodexHeaderDefaults.BetaFeatures != "multi_agent" {
				t.Fatalf("loaded defaults = %#v", loaded.CodexHeaderDefaults)
			}
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(data), "# keep this comment") || !strings.Contains(string(data), test.path) {
				t.Fatalf("saved config did not preserve its comment or expected layout:\n%s", data)
			}
		})
	}
}
