package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestMigrationProofCLI(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "proof.exe")
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("build public command: %v\n%s", err, out)
	}
	const key = "sk-sp-synthetic-not-a-secret"
	const base = "https://coding.dashscope.aliyuncs.com/v1"
	const row = `{"type":"qwen","api_key":"` + key + `","base_url":"` + base + `","id":"stable-id","excluded_models":["example"]}`
	for _, tc := range []struct {
		name, yamlKeys, auth, extra, want string
		apply                             bool
	}{
		{"exact", key, row, "", "exact_duplicate_migration_blocked", false},
		{"missing", key, "", "", "no_exact_duplicate", false},
		{"key changed", key, strings.Replace(row, key, key+"-other", 1), "", "no_exact_duplicate", false},
		{"base changed", key, strings.Replace(row, base, base+"/other", 1), "", "no_exact_duplicate", false},
		{"duplicate", key, row, row, "ambiguous", false},
		{"different base on second row", key, row, strings.Replace(row, base, base+"/other", 1), "ambiguous", false},
		{"provider-only candidate", key, row, strings.Replace(row, `"type"`, `"provider"`, 1), "ambiguous", false},
		{"duplicate field", key, strings.Replace(row, `"api_key":`, `"api_key":"other","api_key":`, 1), "", "unverifiable", false},
		{"unknown product", "synthetic-token", strings.Replace(row, key, "synthetic-token", 1), "", "unverifiable", false},
		{"explicit product conflict", key, strings.Replace(row, `"id":`, `"product":"token-plan","id":`, 1), "", "unverifiable", false},
		{"environment reference", "$QWEN_TEST_KEY", row, "", "unverifiable", false},
		{"absent legacy keys", "", row, "", "no_legacy_keys", false},
		{"apply unsupported", key, row, "", "usage: qwen-migration-proof -config <local-config.yaml>", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			authDir := filepath.Join(dir, "auths")
			if err := os.Mkdir(authDir, 0700); err != nil {
				t.Fatal(err)
			}
			config := filepath.Join(dir, "config.yaml")
			body := "auth-dir: '" + filepath.ToSlash(authDir) + "'\nplugins:\n  enabled: true\n  configs:\n    cpa-credential-qwen:\n      enabled: true\n      base-url: " + base + "/\n      quota-resource-bindings: [{resource-id: private-binding}]\n"
			if tc.yamlKeys != "" {
				body += "      api-keys: [{value: '" + tc.yamlKeys + "'}]\n"
			}
			files := map[string]string{config: body}
			if tc.auth != "" {
				files[filepath.Join(authDir, "stable.json")] = tc.auth
			}
			if tc.extra != "" {
				files[filepath.Join(authDir, "second.json")] = tc.extra
			}
			for path, data := range files {
				if err := os.WriteFile(path, []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			args := []string{"-config", config}
			if tc.apply {
				args = append(args, "-apply")
			}
			for range 2 {
				out, err := exec.Command(exe, args...).CombinedOutput()
				got := strings.TrimSpace(string(out))
				if got != tc.want || (err != nil) != tc.apply {
					t.Fatalf("want safe status %q, got %q (exit=%v)", tc.want, got, err)
				}
			}
			for path, data := range files {
				actual, err := os.ReadFile(path)
				if err != nil || string(actual) != data {
					t.Fatal("proof changed input bytes")
				}
			}
			entries, err := os.ReadDir(authDir)
			if err != nil || len(entries) != len(files)-1 {
				t.Fatal("proof modified auth inventory")
			}
		})
	}
}
