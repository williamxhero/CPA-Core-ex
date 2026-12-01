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
	unverifiable  = "unverifiable"
	codingProduct = "coding-plan"
	tokenProduct  = "token-plan"

	codingBase     = "https://coding.dashscope.aliyuncs.com/v1"
	codingIntlBase = "https://coding-intl.dashscope.aliyuncs.com/v1"
	tokenBase      = "https://token-plan.cn-beijing.maas.aliyuncs.com/compatible-mode/v1"
)

// configFile mirrors only the declared fields this proof reads. The Config the
// host parses declares a flat auth-dir, while the v8 file layout nests the same
// value under oauth.auth-dir; a snapshot may use either one.
type configFile struct {
	AuthDir string `yaml:"auth-dir"`
	OAuth   struct {
		AuthDir string `yaml:"auth-dir"`
	} `yaml:"oauth"`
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

// authDirPath returns the single declared auth-dir. Two declarations are only
// accepted when they agree, so a snapshot cannot present two different stores.
func (c configFile) authDirPath() (string, bool) {
	flat, nested := strings.TrimSpace(c.AuthDir), strings.TrimSpace(c.OAuth.AuthDir)
	switch {
	case flat != "" && nested != "":
		if flat != nested {
			return "", false
		}
		return flat, true
	case flat != "":
		return flat, true
	case nested != "":
		return nested, true
	}
	return "", false
}

func normalizeEndpoint(base string) string {
	return strings.TrimRight(strings.TrimSpace(base), "/")
}

// productForEndpoint maps an official endpoint to the single product it serves.
// Endpoints outside this table are not attributed to any product.
func productForEndpoint(base string) (string, bool) {
	switch normalizeEndpoint(base) {
	case codingBase, codingIntlBase:
		return codingProduct, true
	case tokenBase:
		return tokenProduct, true
	}
	return "", false
}

// keyProduct reports the product the old plugin attributed to a key prefix. Keys
// without a known prefix carry no product claim of their own.
func keyProduct(key string) string {
	if key != "sk-sp-" && strings.HasPrefix(key, "sk-sp-") {
		return codingProduct
	}
	return ""
}

// literal reports whether a value is a literal this proof can compare. Values
// referencing the environment or carrying control characters are outside it.
func literal(value string) bool {
	return !strings.ContainsAny(value, "$\r\n\x00")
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
	authDir, resolved := cfg.authDirPath()
	if !resolved || !filepath.IsAbs(authDir) || !cfg.Plugins.Enabled || !qwen.Enabled {
		return result
	}
	if len(qwen.Keys) != 1 {
		result.status = "ambiguous"
		return result
	}
	key := strings.TrimSpace(qwen.Keys[0].Value)
	if key == "" || key == "sk-sp-" || !literal(key) {
		return result
	}
	// A declared legacy endpoint is required: the proof compares the exact
	// product and endpoint pair instead of assuming a plugin default.
	if qwen.Base == nil {
		return result
	}
	legacyBase := normalizeEndpoint(*qwen.Base)
	legacyProduct, official := productForEndpoint(legacyBase)
	if !official {
		return result
	}
	// A known Coding Plan key on a Token Plan endpoint is a contradiction, not
	// a duplicate.
	if product := keyProduct(key); product != "" && product != legacyProduct {
		return result
	}
	root := filepath.Clean(authDir)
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
		typeQwen := strings.EqualFold(strings.TrimSpace(kind), "qwen")
		providerQwen := strings.EqualFold(strings.TrimSpace(provider), "qwen")
		if !typeQwen && !providerQwen {
			return nil
		}
		actual, valid := stringField(row, "api_key")
		endpoint, validBase := stringField(row, "base_url")
		product, validProduct := stringField(row, "product")
		// Other product or endpoint rows still own the key, so their shape must
		// be readable before they can be counted.
		if !valid || actual == "" || !validBase || !validProduct || !literal(actual) {
			return fs.ErrInvalid
		}
		if actual != key {
			return nil
		}
		owners++
		rowBase := normalizeEndpoint(endpoint)
		rowProduct := ""
		if product != "" {
			// An explicit durable product is authoritative only when the row's
			// endpoint is the official endpoint for it.
			if product != codingProduct && product != tokenProduct {
				return fs.ErrInvalid
			}
			if expected, official := productForEndpoint(rowBase); !official || expected != product {
				return fs.ErrInvalid
			}
			rowProduct = product
		}
		if product := keyProduct(key); product != "" {
			if rowProduct != "" && rowProduct != product {
				return fs.ErrInvalid
			}
			if rowProduct == "" && rowBase == tokenBase {
				return fs.ErrInvalid
			}
		}
		if !typeQwen || (provider != "" && !providerQwen) {
			return nil
		}
		if rowBase != legacyBase {
			return nil
		}
		if rowProduct != "" && rowProduct != legacyProduct {
			return fs.ErrInvalid
		}
		matches++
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
