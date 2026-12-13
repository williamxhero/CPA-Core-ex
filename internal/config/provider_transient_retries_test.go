package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

func TestProviderTransientRetriesParseDefaultsAndBounds(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		raw  string
		want int
	}{
		{name: "missing", raw: "port: 8317\n", want: 6},
		{name: "empty object", raw: "{}\n", want: 6},
		{name: "legacy zero", raw: "provider-transient-retries: 0\n", want: 0},
		{name: "legacy twenty", raw: "provider-transient-retries: 20\n", want: 20},
		{name: "v8 zero", raw: "routing:\n  retry:\n    provider-transient-retries: 0\n", want: 0},
		{name: "v8 twenty", raw: "routing:\n  retry:\n    provider-transient-retries: 20\n", want: 20},
		{name: "v8 overrides legacy", raw: "provider-transient-retries: 1\nrouting:\n  retry:\n    provider-transient-retries: 4\n", want: 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg, err := ParseConfigBytes([]byte(tc.raw))
			if err != nil {
				t.Fatalf("ParseConfigBytes() error = %v", err)
			}
			if cfg.ProviderTransientRetries != tc.want {
				t.Fatalf("ProviderTransientRetries = %d, want %d", cfg.ProviderTransientRetries, tc.want)
			}
		})
	}
}

func TestProviderTransientRetriesRejectsInvalidParsedValues(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		"provider-transient-retries: -1\n",
		"provider-transient-retries: 21\n",
		"provider-transient-retries: 1.5\n",
		"provider-transient-retries: no\n",
		"provider-transient-retries: true\n",
		"routing:\n  retry:\n    provider-transient-retries: -1\n",
		"routing:\n  retry:\n    provider-transient-retries: 21\n",
		"provider-transient-retries: 4\nrouting:\n  retry:\n    provider-transient-retries: 1.5\n",
	} {
		t.Run(raw, func(t *testing.T) {
			t.Parallel()
			_, err := ParseConfigBytes([]byte(raw))
			if err == nil || !strings.Contains(err.Error(), "provider-transient-retries must be an integer from 0 to 20") {
				t.Fatalf("ParseConfigBytes() error = %v", err)
			}
		})
	}
}

func TestLoadConfigNormalizesInvalidProviderTransientRetries(t *testing.T) {
	for _, raw := range []string{
		"port: 8317\nprovider-transient-retries: -1\n",
		"port: 8317\nprovider-transient-retries: 21\n",
		"port: 8317\nprovider-transient-retries: 1.5\n",
		"port: 8317\nprovider-transient-retries: no\n",
		"port: 8317\nrouting:\n  retry:\n    provider-transient-retries: true\n",
		"port: 8317\nprovider-transient-retries: 3\nrouting:\n  retry:\n    provider-transient-retries: 99\n",
	} {
		t.Run(raw, func(t *testing.T) {
			raw = "server:\n  server-id: 20494a24-7602-41c3-af29-3ae3142ee1d6\n" + raw
			logger := log.StandardLogger()
			previousHooks := logger.ReplaceHooks(make(log.LevelHooks))
			previousLevel := logger.GetLevel()
			logger.SetLevel(log.WarnLevel)
			hook := logtest.NewLocal(logger)
			t.Cleanup(func() {
				logger.ReplaceHooks(previousHooks)
				logger.SetLevel(previousLevel)
			})

			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatalf("LoadConfig() error = %v", err)
			}
			if cfg.ProviderTransientRetries != 6 {
				t.Fatalf("ProviderTransientRetries = %d, want 6", cfg.ProviderTransientRetries)
			}
			saved, errRead := os.ReadFile(path)
			if errRead != nil {
				t.Fatal(errRead)
			}
			if !strings.Contains(raw, "\nrouting:") && string(saved) != raw {
				t.Fatalf("LoadConfig rewrote the file:\n%s", saved)
			}
			if strings.Contains(raw, "provider-transient-retries: 99") && !strings.Contains(string(saved), "provider-transient-retries: 99") {
				t.Fatalf("LoadConfig persisted the normalized value:\n%s", saved)
			}
			warnings := 0
			for _, entry := range hook.AllEntries() {
				if entry.Level == log.WarnLevel && strings.Contains(entry.Message, "provider-transient-retries is invalid; using 6") {
					warnings++
				}
			}
			if warnings != 1 {
				t.Fatalf("warnings = %d, want 1; entries=%v", warnings, hook.AllEntries())
			}
		})
	}
}

func TestExampleDocumentsProviderTransientRetries(t *testing.T) {
	example, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(example), "provider-transient-retries:") {
		t.Fatal("config.example.yaml is missing provider-transient-retries")
	}
	cfg, err := ParseConfigBytes(example)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ProviderTransientRetries != 6 {
		t.Fatalf("example ProviderTransientRetries = %d, want 6", cfg.ProviderTransientRetries)
	}
}

func TestLoadConfigKeepsValidProviderTransientRetriesQuiet(t *testing.T) {
	logger := log.StandardLogger()
	previousHooks := logger.ReplaceHooks(make(log.LevelHooks))
	previousLevel := logger.GetLevel()
	logger.SetLevel(log.WarnLevel)
	hook := logtest.NewLocal(logger)
	t.Cleanup(func() {
		logger.ReplaceHooks(previousHooks)
		logger.SetLevel(previousLevel)
	})

	path := filepath.Join(t.TempDir(), "config.yaml")
	raw := "port: 8317\nprovider-transient-retries: 99\nrouting:\n  retry:\n    provider-transient-retries: 4\n"
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig() error = %v", err)
	}
	if cfg.ProviderTransientRetries != 4 {
		t.Fatalf("ProviderTransientRetries = %d, want 4", cfg.ProviderTransientRetries)
	}
	for _, entry := range hook.AllEntries() {
		if strings.Contains(entry.Message, "provider-transient-retries") {
			t.Fatalf("valid nested value warned: %s", entry.Message)
		}
	}
}
