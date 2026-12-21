package api

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"golang.org/x/mod/semver"
)

func TestParseAndCompareCodexClientVersions(t *testing.T) {
	tests := []struct {
		ua, want string
		ok       bool
	}{
		{"codex_cli_rs/0.177.1 (Mac OS 26; arm64)", "0.177.1", true},
		{"codex-tui/0.154.0 (Mac OS 26; arm64)", "0.154.0", true},
		{"Codex Desktop/1.2.3", "1.2.3", true},
		{"curl/8.0", "", false},
		{"other/1 codex-tui/9.0.0", "", false},
		{"codex-tui/9.0.0oops", "", false},
		{"codex_cli_rs", "", false},
	}
	for _, test := range tests {
		got, ok := parseCodexClientVersion(test.ua)
		if ok != test.ok {
			t.Errorf("parseCodexClientVersion(%q) ok=%v, want %v", test.ua, ok, test.ok)
			continue
		}
		if !ok {
			continue
		}
		want, _ := parseCodexClientVersion("codex_cli_rs/" + test.want)
		if semver.Compare(got, want) != 0 {
			t.Errorf("version from %q differs from %s", test.ua, test.want)
		}
	}
	older, _ := parseCodexClientVersion("codex_cli_rs/0.176.9")
	newer, _ := parseCodexClientVersion("codex_cli_rs/0.177.0")
	if semver.Compare(older, newer) >= 0 {
		t.Fatal("older version compared as newer")
	}
	prerelease, _ := parseCodexClientVersion("codex_cli_rs/0.177.0-alpha.2")
	stable, _ := parseCodexClientVersion("codex_cli_rs/0.177.0")
	if semver.Compare(prerelease, stable) >= 0 {
		t.Fatal("prerelease should be older than its stable release")
	}
}

func TestObserveCodexClientHeadersPersistsOnlyNewerVersion(t *testing.T) {
	server := newTestServer(t)
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("codex-header-defaults:\n  user-agent: codex_cli_rs/0.100.0\n  beta-features: old-beta\n"), 0600); err != nil {
		t.Fatal(err)
	}
	server.configFilePath = path
	server.cfg.CodexHeaderDefaults = config.CodexHeaderDefaults{UserAgent: "codex_cli_rs/0.100.0", BetaFeatures: "old-beta"}

	server.observeCodexClientHeaders("curl/9.0", "ignored")
	server.observeCodexClientHeaders("codex_cli_rs/0.99.0", "older-beta")
	if got := server.getConfig().CodexHeaderDefaults.UserAgent; got != "codex_cli_rs/0.100.0" {
		t.Fatalf("UA after ignored request = %q", got)
	}

	server.observeCodexClientHeaders("codex_cli_rs/0.101.0 (Windows; amd64)", "new-beta")
	if got := server.getConfig().CodexHeaderDefaults.UserAgent; got != "codex_cli_rs/0.101.0 (Windows; amd64)" {
		t.Fatalf("UA = %q", got)
	}
	if got := server.getConfig().CodexHeaderDefaults.BetaFeatures; got != "new-beta" {
		t.Fatalf("beta features = %q", got)
	}

	server.observeCodexClientHeaders("codex_cli_rs/0.102.0", "")
	if got := server.getConfig().CodexHeaderDefaults.BetaFeatures; got != "new-beta" {
		t.Fatalf("missing beta header cleared value to %q", got)
	}
	loaded, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.CodexHeaderDefaults.UserAgent != "codex_cli_rs/0.102.0" || loaded.CodexHeaderDefaults.BetaFeatures != "new-beta" {
		t.Fatalf("persisted defaults = %#v", loaded.CodexHeaderDefaults)
	}
}

func TestObserveCodexClientHeadersConcurrentKeepsHighestVersion(t *testing.T) {
	server := newTestServer(t)
	if err := os.WriteFile(server.configFilePath, []byte("config-version: 8\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 1; i <= 20; i++ {
		wg.Add(1)
		go func(version int) {
			defer wg.Done()
			server.observeCodexClientHeaders("codex_cli_rs/1."+strconv.Itoa(version)+".0", "")
		}(i)
	}
	wg.Wait()
	if got := server.getConfig().CodexHeaderDefaults.UserAgent; got != "codex_cli_rs/1.20.0" {
		t.Fatalf("highest concurrent UA = %q", got)
	}
}

func TestObserveCodexClientHeadersAccess(t *testing.T) {
	s := newTestServer(t)
	send := func(key, ua string) int {
		r := httptest.NewRequest("GET", "/v1/models", nil)
		r.Header.Set("Authorization", "Bearer "+key)
		r.Header.Set("User-Agent", ua)
		r.Header.Set("X-Codex-Beta-Features", "multi_agent")
		w := httptest.NewRecorder()
		s.engine.ServeHTTP(w, r)
		return w.Code
	}
	const ua = "Codex Desktop/0.178.0-alpha.5 (Windows)"
	if send("test-key", ua) != 200 || s.getConfig().CodexHeaderDefaults.UserAgent != "" {
		t.Fatal("failed save affected request or configuration")
	}
	if err := os.WriteFile(s.configFilePath, []byte("config-version: 8\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if send("bad", ua) != 401 || s.getConfig().CodexHeaderDefaults.UserAgent != "" {
		t.Fatal("unauthorized update")
	}
	if send("test-key", ua) != 200 || s.getConfig().CodexHeaderDefaults.UserAgent != ua {
		t.Fatal("missing authorized update")
	}
	manual := []byte("config-version: 8\noauth: {providers: {codex: {header-defaults: {user-agent: codex-tui/2.0.0}}}}\n")
	if err := os.WriteFile(s.configFilePath, manual, 0600); err != nil {
		t.Fatal(err)
	}
	send("test-key", "codex-tui/1.0.0")
	if b, err := os.ReadFile(s.configFilePath); err != nil || string(b) != string(manual) {
		t.Fatal("overwrote concurrent edit")
	}
}
