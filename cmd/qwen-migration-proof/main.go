// qwen-migration-proof checks for a duplicate without starting Core or a plugin.
package main

import (
	"bytes"
	"crypto/sha256"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/MoeForge/moego/json"
	"gopkg.in/yaml.v3"
)

const (
	unverifiable   = "unverifiable"
	codingBase     = "https://coding.dashscope.aliyuncs.com/v1"
	codingIntlBase = "https://coding-intl.dashscope.aliyuncs.com/v1"
	tokenBase      = "https://token-plan.cn-beijing.maas.aliyuncs.com/compatible-mode/v1"
)

type configFile struct {
	AuthDir string `yaml:"auth-dir"`
	Plugins struct {
		Enabled bool `yaml:"enabled"`
		Configs map[string]struct {
			Enabled bool    `yaml:"enabled"`
			Base    *string `yaml:"base-url"`
			Keys    []struct {
				Value string `yaml:"value"`
			} `yaml:"api-keys"`
		} `yaml:"configs"`
	} `yaml:"plugins"`
}

type observation struct {
	status string
	// Only retained in process memory to notice changes between observations.
	files map[string][sha256.Size]byte
}

func main() {
	flags := flag.NewFlagSet("qwen-migration-proof", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	config := flags.String("config", "", "")
	if flags.Parse(os.Args[1:]) != nil || flags.NArg() != 0 || *config == "" {
		fmt.Println("usage: qwen-migration-proof -config <local-config.yaml>")
		os.Exit(2)
	}
	first, second := observe(*config), observe(*config)
	if !sameObservation(first, second) {
		fmt.Println("input_changed")
		return
	}
	fmt.Println(second.status)
}

func sameObservation(a, b observation) bool {
	if a.status != b.status || len(a.files) != len(b.files) {
		return false
	}
	for path, sum := range a.files {
		if b.files[path] != sum {
			return false
		}
	}
	return true
}

func observe(path string) observation {
	result := observation{status: unverifiable, files: make(map[string][sha256.Size]byte)}
	read := func(path string) ([]byte, error) {
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() {
			return nil, fs.ErrInvalid
		}
		data, err := os.ReadFile(path)
		if err == nil {
			result.files[path] = sha256.Sum256(data)
		}
		return data, err
	}
	body, err := read(path)
	if err != nil {
		return result
	}
	dec := yaml.NewDecoder(bytes.NewReader(body))
	var cfg configFile
	var trailing any
	if dec.Decode(&cfg) != nil || dec.Decode(&trailing) != io.EOF {
		return result
	}
	qwen := cfg.Plugins.Configs["cpa-credential-qwen"]
	if len(qwen.Keys) == 0 {
		result.status = "no_legacy_keys"
		return result
	}
	if !cfg.Plugins.Enabled || !qwen.Enabled || !filepath.IsAbs(cfg.AuthDir) {
		return result
	}
	if len(qwen.Keys) != 1 {
		result.status = "ambiguous"
		return result
	}
	key := strings.TrimSpace(qwen.Keys[0].Value)
	// The old plugin identifies Coding Plan by this prefix. Other products and
	// environment expansion are outside this proof, not inferred from the host.
	if !strings.HasPrefix(key, "sk-sp-") || key == "sk-sp-" || strings.ContainsAny(key, "$\r\n\x00") {
		return result
	}
	base := tokenBase
	if qwen.Base != nil {
		base = strings.TrimRight(*qwen.Base, "/")
	}
	if base != codingBase && base != codingIntlBase && base != tokenBase {
		return result
	}
	root := filepath.Clean(cfg.AuthDir)
	dir, err := os.Lstat(root)
	if err != nil || !dir.IsDir() {
		return result
	}
	matches, owners := 0, 0
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fs.ErrInvalid
		}
		if d.IsDir() || !strings.EqualFold(filepath.Ext(d.Name()), ".json") {
			return nil
		}
		data, err := read(path)
		if err != nil {
			return err
		}
		row, err := readObject(data)
		if err != nil {
			return err
		}
		kind, valid := stringField(row, "type")
		provider, validProvider := stringField(row, "provider")
		if !valid || !validProvider {
			return fs.ErrInvalid
		}
		if !strings.EqualFold(strings.TrimSpace(kind), "qwen") && !strings.EqualFold(strings.TrimSpace(provider), "qwen") {
			return nil
		}
		actual, valid := stringField(row, "api_key")
		endpoint, validBase := stringField(row, "base_url")
		product, validProduct := stringField(row, "product")
		if !valid || actual == "" || !validBase || !validProduct {
			return fs.ErrInvalid
		}
		if strings.TrimSpace(actual) != key {
			return nil
		}
		owners++
		if product != "" && product != "coding-plan" {
			return fs.ErrInvalid
		}
		if kind == "qwen" && (provider == "" || provider == "qwen") && actual == key && strings.TrimRight(endpoint, "/") == base {
			matches++
		}
		return nil
	})
	if err != nil {
		return result
	}
	switch {
	case owners > 1:
		result.status = "ambiguous"
	case matches == 1:
		result.status = "exact_duplicate_migration_blocked"
	default:
		result.status = "no_exact_duplicate"
	}
	return result
}

// Reject duplicate or case-variant top-level keys; an ordinary unmarshal could
// silently choose one value and report a false match.
func readObject(data []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	token, err := dec.Token()
	if err != nil || token != json.Delim('{') {
		return nil, fs.ErrInvalid
	}
	fields := make(map[string]json.RawMessage)
	seen := make(map[string]bool)
	for dec.More() {
		token, err := dec.Token()
		key, ok := token.(string)
		lower := strings.ToLower(key)
		if err != nil || !ok || seen[lower] {
			return nil, fs.ErrInvalid
		}
		seen[lower] = true
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, fs.ErrInvalid
		}
		fields[key] = raw
	}
	if token, err := dec.Token(); err != nil || token != json.Delim('}') {
		return nil, fs.ErrInvalid
	}
	var trailing any
	if dec.Decode(&trailing) != io.EOF {
		return nil, fs.ErrInvalid
	}
	return fields, nil
}

func stringField(fields map[string]json.RawMessage, key string) (string, bool) {
	for name, raw := range fields {
		if !strings.EqualFold(name, key) {
			continue
		}
		var value *string
		if name != key || json.Unmarshal(raw, &value) != nil || value == nil {
			return "", false
		}
		return *value, true
	}
	return "", true
}
