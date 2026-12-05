package config

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	log "github.com/sirupsen/logrus"
)

type retryWarnHook struct {
	mu       sync.Mutex
	messages []string
}

func (h *retryWarnHook) Levels() []log.Level { return []log.Level{log.WarnLevel} }

func (h *retryWarnHook) Fire(entry *log.Entry) error {
	h.mu.Lock()
	h.messages = append(h.messages, entry.Message)
	h.mu.Unlock()
	return nil
}

func (h *retryWarnHook) contains(fragment string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, message := range h.messages {
		if strings.Contains(message, fragment) {
			return true
		}
	}
	return false
}

func parseRetryConfig(t *testing.T, raw string) *Config {
	t.Helper()
	cfg, err := ParseConfigBytes([]byte(raw))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return cfg
}

func TestMinRetryIntervalCanonicalAndDeprecatedKeys(t *testing.T) {
	hook := &retryWarnHook{}
	log.AddHook(hook)
	cases := []struct {
		name    string
		raw     string
		want    int
		warnOld bool
		warnGap bool
	}{
		{name: "nested", raw: "routing:\n  retry:\n    min-retry-interval: 5\n", want: 5},
		{name: "flat", raw: "min-retry-interval: 5\n", want: 5},
		{name: "deprecated nested", raw: "routing:\n  retry:\n    max-retry-interval: 30\n", want: 30, warnOld: true},
		{name: "deprecated flat", raw: "max-retry-interval: 8\n", want: 8, warnOld: true},
		{
			name:    "new key wins",
			raw:     "routing:\n  retry:\n    min-retry-interval: 5\n    max-retry-interval: 60\n",
			want:    5,
			warnOld: true,
		},
		{
			name: "flat new wins over nested old",
			raw:  "min-retry-interval: 4\nrouting:\n  retry:\n    max-retry-interval: 60\n",
			want: 4, warnOld: true,
		},
		{
			name:    "transient cooldown ignored",
			raw:     "routing:\n  cooldown:\n    transient-error-cooldown-seconds: 9\n  retry:\n    min-retry-interval: 4\n",
			want:    4,
			warnGap: true,
		},
		{
			name:    "flat transient cooldown ignored",
			raw:     "transient-error-cooldown-seconds: 12\nmin-retry-interval: 2\n",
			want:    2,
			warnGap: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := len(hook.messages)
			cfg := parseRetryConfig(t, tc.raw)
			if cfg.MinRetryInterval != tc.want {
				t.Fatalf("min-retry-interval = %d, want %d", cfg.MinRetryInterval, tc.want)
			}
			hook.mu.Lock()
			seen := append([]string(nil), hook.messages[before:]...)
			hook.mu.Unlock()
			joined := strings.Join(seen, "\n")
			if tc.warnOld != strings.Contains(joined, "max-retry-interval is deprecated") {
				t.Fatalf("deprecated warning = %q, want present=%t", joined, tc.warnOld)
			}
			if tc.warnGap != strings.Contains(joined, "transient-error-cooldown-seconds is ignored") {
				t.Fatalf("cooldown warning = %q, want present=%t", joined, tc.warnGap)
			}
		})
	}
}

func TestSaveRewritesDeprecatedMaxRetryInterval(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	raw := []byte("config-version: 8\nrouting:\n  retry:\n    request-retry: -1\n    max-retry-interval: 30\n  cooldown:\n    transient-error-cooldown-seconds: 9\n")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MinRetryInterval != 30 {
		t.Fatalf("loaded min-retry-interval = %d, want 30", cfg.MinRetryInterval)
	}
	cfg.MinRetryInterval = 7
	if err := SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := string(saved)
	if strings.Contains(text, "max-retry-interval") {
		t.Fatalf("saved config still writes max-retry-interval:\n%s", text)
	}
	if !strings.Contains(text, "min-retry-interval: 7") {
		t.Fatalf("saved config missing min-retry-interval:\n%s", text)
	}
	reloaded, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.MinRetryInterval != 7 {
		t.Fatalf("reloaded min-retry-interval = %d, want 7", reloaded.MinRetryInterval)
	}
}
