package config

import "testing"

func TestRetryAfterSwitchThresholdParseDefaults(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		raw  string
		want int
	}{
		{name: "missing", raw: "port: 8317\n", want: DefaultRetryAfterSwitchThreshold},
		{name: "legacy zero", raw: "retry-after-switch-threshold: 0\n", want: 0},
		{name: "legacy value", raw: "retry-after-switch-threshold: 90\n", want: 90},
		{name: "v8 value", raw: "routing:\n  retry:\n    retry-after-switch-threshold: 45\n", want: 45},
		{name: "v8 overrides legacy", raw: "retry-after-switch-threshold: 10\nrouting:\n  retry:\n    retry-after-switch-threshold: 20\n", want: 20},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg, err := ParseConfigBytes([]byte(tc.raw))
			if err != nil {
				t.Fatalf("ParseConfigBytes() error = %v", err)
			}
			if cfg.RetryAfterSwitchThreshold != tc.want {
				t.Fatalf("RetryAfterSwitchThreshold = %d, want %d", cfg.RetryAfterSwitchThreshold, tc.want)
			}
		})
	}
}
