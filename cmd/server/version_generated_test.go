package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/buildinfo"
)

// fork-requirement: CORE-01
func TestGeneratedVersionMatchesFile(t *testing.T) {
	data, errRead := os.ReadFile(filepath.Join("..", "..", "VERSION"))
	if errRead != nil {
		t.Fatal(errRead)
	}
	want := strings.TrimSpace(string(data))
	if generatedVersion != want {
		t.Errorf("generatedVersion = %q, VERSION = %q; run ops/update-versions.ps1", generatedVersion, want)
	}
	if buildinfo.Version != want {
		t.Errorf("ordinary build identity = %q, VERSION = %q", buildinfo.Version, want)
	}
}

// The fork ships {source}+{ex}, not an upstream-only version.
func TestGeneratedVersionShape(t *testing.T) {
	parts := strings.Split(generatedVersion, "+")
	if len(parts) != 2 {
		t.Fatalf("generatedVersion = %q, want {source}+{ex}", generatedVersion)
	}
	for _, part := range parts {
		if !isSemverTriple(part) {
			t.Fatalf("generatedVersion = %q, part %q is not major.minor.patch", generatedVersion, part)
		}
	}
}

func isSemverTriple(value string) bool {
	segments := strings.Split(value, ".")
	if len(segments) != 3 {
		return false
	}
	for _, segment := range segments {
		if segment == "" || strings.HasPrefix(segment, "-") || (len(segment) > 1 && segment[0] == '0') {
			return false
		}
		if _, err := strconv.Atoi(segment); err != nil {
			return false
		}
	}
	return true
}
