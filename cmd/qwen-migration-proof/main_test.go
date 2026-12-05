package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const (
	testKey            = "sk-sp-synthetic-not-a-secret"
	testTokenKey       = "synthetic-token-plan-not-a-secret"
	testCodingBase     = "https://coding.dashscope.aliyuncs.com/v1"
	testCodingIntlBase = "https://coding-intl.dashscope.aliyuncs.com/v1"
	testTokenBase      = "https://token-plan.cn-beijing.maas.aliyuncs.com/compatible-mode/v1"
)

// authRow builds a durable auth snapshot row with the declared product, if any.
func authRow(key, base string, product ...string) string {
	parts := []string{
		`"type":"qwen"`,
		`"api_key":"` + key + `"`,
		`"base_url":"` + base + `"`,
		`"id":"stable-id"`,
		`"excluded_models":["example"]`,
	}
	if len(product) > 0 && product[0] != "" {
		parts = append(parts, `"product":"`+product[0]+`"`)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func TestMigrationProofCLI(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "proof.exe")
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("build public command: %v\n%s", err, out)
	}
	for _, tc := range []struct {
		name string
		// yamlKeys is the single literal legacy api-keys value, empty for none.
		yamlKeys string
		// yamlBase is the legacy base-url; empty uses the coding endpoint and
		// "-" omits the field entirely.
		yamlBase string
		// authDirLayout selects where the snapshot declares auth-dir: "" is the
		// flat field, "nested" is oauth.auth-dir, "conflict" declares both with
		// different values.
		authDirLayout string
		auth, extra   string
		want          string
		apply         bool
	}{
		{"exact", testKey, "", "", authRow(testKey, testCodingBase), "", "exact_duplicate_migration_blocked", false},
		{"nested oauth auth-dir", testKey, "", "nested", authRow(testKey, testCodingBase), "", "exact_duplicate_migration_blocked", false},
		{"conflicting auth-dir locations", testKey, "", "conflict", authRow(testKey, testCodingBase), "", "unverifiable", false},
		{"missing", testKey, "", "", "", "", "no_exact_duplicate", false},
		{"key changed", testKey, "", "", authRow(testKey+"-other", testCodingBase), "", "no_exact_duplicate", false},
		{"base changed", testKey, "", "", authRow(testKey, testCodingBase+"/other"), "", "no_exact_duplicate", false},
		{"duplicate", testKey, "", "", authRow(testKey, testCodingBase), authRow(testKey, testCodingBase), "ambiguous", false},
		{"different base on second row", testKey, "", "", authRow(testKey, testCodingBase), authRow(testKey, testCodingBase+"/other"), "ambiguous", false},
		{"provider-only candidate", testKey, "", "", authRow(testKey, testCodingBase), strings.Replace(authRow(testKey, testCodingBase), `"type"`, `"provider"`, 1), "ambiguous", false},
		{"duplicate field", testKey, "", "", strings.Replace(authRow(testKey, testCodingBase), `"api_key":`, `"api_key":"other","api_key":`, 1), "", "unverifiable", false},
		{"legacy key without product marker", testTokenKey, "", "", authRow(testTokenKey, testCodingBase), "", "exact_duplicate_migration_blocked", false},
		{"explicit coding-plan product", testKey, "", "", authRow(testKey, testCodingBase, "coding-plan"), "", "exact_duplicate_migration_blocked", false},
		{"explicit coding-plan product on intl endpoint", testKey, testCodingIntlBase, "", authRow(testKey, testCodingIntlBase, "coding-plan"), "", "exact_duplicate_migration_blocked", false},
		{"explicit token-plan product", testTokenKey, testTokenBase, "", authRow(testTokenKey, testTokenBase, "token-plan"), "", "exact_duplicate_migration_blocked", false},
		{"token-plan product on coding endpoint", testKey, "", "", authRow(testKey, testCodingBase, "token-plan"), "", "unverifiable", false},
		{"coding-plan product on token-plan endpoint", testTokenKey, testTokenBase, "", authRow(testTokenKey, testTokenBase, "coding-plan"), "", "unverifiable", false},
		{"sk-sp key on token-plan endpoint", testKey, testTokenBase, "", authRow(testKey, testTokenBase), "", "unverifiable", false},
		{"sk-sp durable key on token-plan endpoint", testKey, "", "", authRow(testKey, testTokenBase), "", "unverifiable", false},
		{"implicit token-plan product with token-plan endpoint", testTokenKey, testTokenBase, "", authRow(testTokenKey, testTokenBase), "", "exact_duplicate_migration_blocked", false},
		{"environment reference", "$QWEN_TEST_KEY", "", "", authRow(testKey, testCodingBase), "", "unverifiable", false},
		{"environment reference in durable key", testKey, "", "", authRow("$QWEN_TEST_KEY", testCodingBase), "", "unverifiable", false},
		{"product value not exact", testKey, "", "", authRow(testKey, testCodingBase, "Token-Plan"), "", "unverifiable", false},
		{"missing plugin base-url", testKey, "-", "", authRow(testKey, testCodingBase), "", "unverifiable", false},
		{"unknown plugin base-url", testKey, "https://example.invalid/v1", "", authRow(testKey, testCodingBase), "", "unverifiable", false},
		{"absent legacy keys", "", "", "", authRow(testKey, testCodingBase), "", "no_legacy_keys", false},
		{"apply unsupported", testKey, "", "", authRow(testKey, testCodingBase), "", "usage: qwen-migration-proof -config <local-config.yaml>", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			authDir := filepath.Join(dir, "auths")
			if err := os.Mkdir(authDir, 0700); err != nil {
				t.Fatal(err)
			}
			dirSlash := filepath.ToSlash(authDir)
			body := ""
			switch tc.authDirLayout {
			case "nested":
				body = "config-version: 8\noauth:\n  auth-dir: '" + dirSlash + "'\n"
			case "conflict":
				body = "auth-dir: '" + dirSlash + "'\noauth:\n  auth-dir: '" + filepath.ToSlash(filepath.Join(dir, "other-auths")) + "'\n"
			default:
				body = "auth-dir: '" + dirSlash + "'\n"
			}
			body += "plugins:\n  enabled: true\n  configs:\n    cpa-credential-qwen:\n      enabled: true\n"
			base := tc.yamlBase
			if base == "" {
				base = testCodingBase
			}
			if tc.yamlBase != "-" {
				body += "      base-url: " + base + "/\n"
			}
			body += "      quota-resource-bindings: [{resource-id: private-binding}]\n"
			if tc.yamlKeys != "" {
				body += "      api-keys: [{value: '" + tc.yamlKeys + "'}]\n"
			}
			config := filepath.Join(dir, "config.yaml")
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
