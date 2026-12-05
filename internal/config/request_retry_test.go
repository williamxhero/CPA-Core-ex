package config

import "testing"

func TestRequestRetryDefaultClampAndIgnoredUpstreamKey(t *testing.T) {
	t.Run("missing key defaults to unlimited", func(t *testing.T) {
		cfg, err := ParseConfigBytes([]byte("port: 1\n"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.RequestRetry != -1 {
			t.Fatalf("request-retry = %d, want -1", cfg.RequestRetry)
		}
	})
	t.Run("explicit zero stays zero", func(t *testing.T) {
		cfg, err := ParseConfigBytes([]byte("routing:\n  retry:\n    request-retry: 0\n"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.RequestRetry != 0 {
			t.Fatalf("request-retry = %d, want 0", cfg.RequestRetry)
		}
	})
	t.Run("explicit negative one stays unlimited", func(t *testing.T) {
		cfg, err := ParseConfigBytes([]byte("routing:\n  retry:\n    request-retry: -1\n"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.RequestRetry != -1 {
			t.Fatalf("request-retry = %d, want -1", cfg.RequestRetry)
		}
	})
	t.Run("below negative one clamps", func(t *testing.T) {
		cfg, err := ParseConfigBytes([]byte("routing:\n  retry:\n    request-retry: -5\n"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.RequestRetry != -1 {
			t.Fatalf("request-retry = %d, want -1", cfg.RequestRetry)
		}
	})
	t.Run("removed key does not change request-retry", func(t *testing.T) {
		cfg, err := ParseConfigBytes([]byte("routing:\n  retry:\n    request-retry: 3\n    upstream-error-retry-limit: -1\n"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.RequestRetry != 3 {
			t.Fatalf("request-retry = %d, want 3", cfg.RequestRetry)
		}
		flat, err := ParseConfigBytes([]byte("port: 1\nupstream-error-retry-limit: 9\n"))
		if err != nil {
			t.Fatal(err)
		}
		if flat.RequestRetry != -1 {
			t.Fatalf("flat leftover request-retry = %d, want -1", flat.RequestRetry)
		}
	})
}
