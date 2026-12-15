package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

const serverExitHelperEnv = "CLIPROXY_TEST_SERVER_EXIT_HELPER"

func TestServerExitHelper(t *testing.T) {
	if os.Getenv(serverExitHelperEnv) != "1" {
		return
	}
	for index, arg := range os.Args {
		if arg == "--" {
			os.Args = append([]string{os.Args[0]}, os.Args[index+1:]...)
			flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
			main()
			return
		}
	}
	t.Fatal("missing server arguments")
}

// serverExitEnv isolates the helper process from host store environment
// variables and prevents external network calls.
func serverExitEnv() []string {
	return append(os.Environ(),
		serverExitHelperEnv+"=1",
		"HOME_JWT=", "home_jwt=",
		"PGSTORE_DSN=", "pgstore_dsn=",
		"GITSTORE_GIT_URL=", "gitstore_git_url=",
		"OBJECTSTORE_ENDPOINT=", "objectstore_endpoint=",
		"OBJECTSTORE_ALLOW_UNCONDITIONAL=", "objectstore_allow_unconditional=",
		"DEPLOY=", "WRITABLE_PATH=", "writable_path=",
		"HTTP_PROXY=http://127.0.0.1:1", "HTTPS_PROXY=http://127.0.0.1:1",
		"NO_PROXY=127.0.0.1,localhost",
	)
}

// newServerExitCommandWithInput builds the helper process command for a given
// lifetime and, optionally, a stdin stream that can drive interactive prompts.
func newServerExitCommandWithInput(ctx context.Context, dir string, stdin io.Reader, args ...string) (*exec.Cmd, *bytes.Buffer, *bytes.Buffer) {
	cmdArgs := append([]string{"-test.run=^TestServerExitHelper$", "--"}, args...)
	command := exec.CommandContext(ctx, os.Args[0], cmdArgs...)
	// Bubble Tea can reopen the controlling terminal when stdin is redirected.
	command.SysProcAttr = &serverExitProcessAttrs
	command.Dir = dir
	command.Env = serverExitEnv()
	if stdin != nil {
		command.Stdin = stdin
	}
	stdout := &bytes.Buffer{}
	stderr := &bytes.Buffer{}
	command.Stdout = stdout
	command.Stderr = stderr
	return command, stdout, stderr
}

func newServerExitCommand(t *testing.T, dir string, args ...string) (*exec.Cmd, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return newServerExitCommandWithInput(ctx, dir, nil, args...)
}

// tuiExitDeadline bounds the TUI subprocess tests. A TUI that no longer exits
// on its own must fail as "did not exit", never as a timeout-shaped exit code.
const tuiExitDeadline = 20 * time.Second

// runTUIProcess runs one TUI subprocess to completion and returns its exit code
// plus captured output. Hitting the deadline is reported as its own failure so a
// hung TUI cannot masquerade as an ordinary non-zero exit.
func runTUIProcess(t *testing.T, stdin io.Reader, dir string, args ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), tuiExitDeadline)
	defer cancel()
	command, stdout, stderr := newServerExitCommandWithInput(ctx, dir, stdin, args...)
	errRun := command.Run()
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("TUI did not exit within %s, err=%v\nstdout:\n%s\nstderr:\n%s",
			tuiExitDeadline, errRun, stdout.String(), stderr.String())
	}
	if command.ProcessState == nil {
		t.Fatalf("TUI process did not run to completion, err=%v\nstdout:\n%s\nstderr:\n%s",
			errRun, stdout.String(), stderr.String())
	}
	return command.ProcessState.ExitCode(), stdout.String(), stderr.String()
}

func writeTestServerConfig(t *testing.T, dir string, port int) string {
	t.Helper()
	configPath := filepath.Join(dir, "config.yaml")
	content := fmt.Sprintf(
		"config-version: 8\nserver:\n  host: 127.0.0.1\n  port: %d\nmanagement:\n  secret-key: \"$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy\"\n  disable-control-panel: true\noauth:\n  auth-dir: %q\naccess:\n  api-keys: [test-server-exit-key]\n",
		port,
		filepath.Join(dir, "auths"),
	)
	if errWrite := os.WriteFile(configPath, []byte(content), 0o600); errWrite != nil {
		t.Fatal(errWrite)
	}
	return configPath
}

func TestMissingConfigExitsWithFailure(t *testing.T) {
	dir := t.TempDir()
	missingPath := filepath.Join(dir, "missing.yaml")
	command, stdout, stderr := newServerExitCommand(t, dir, "--config", missingPath)
	errRun := command.Run()
	if command.ProcessState == nil || command.ProcessState.ExitCode() != 1 {
		t.Fatalf("expected exit code 1 for missing config, got err=%v exit=%d\nstdout:\n%s\nstderr:\n%s",
			errRun, command.ProcessState.ExitCode(), stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "failed to load config") {
		t.Fatalf("expected config load error on stderr, got:\nstdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	}
	if strings.Contains(stdout.String(), "failed to load config") {
		t.Fatalf("did not expect config load error on stdout, got:\nstdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	}
}

func TestMalformedConfigExitsWithFailure(t *testing.T) {
	dir := t.TempDir()
	invalidPath := filepath.Join(dir, "invalid.yaml")
	if errWrite := os.WriteFile(invalidPath, []byte("routing: [\n"), 0o600); errWrite != nil {
		t.Fatal(errWrite)
	}
	command, stdout, stderr := newServerExitCommand(t, dir, "--config", invalidPath)
	errRun := command.Run()
	if command.ProcessState == nil || command.ProcessState.ExitCode() != 1 {
		t.Fatalf("expected exit code 1 for malformed config, got err=%v exit=%d\nstdout:\n%s\nstderr:\n%s",
			errRun, command.ProcessState.ExitCode(), stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "failed to load config") {
		t.Fatalf("expected config load error on stderr, got:\nstdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	}
	if strings.Contains(stdout.String(), "failed to load config") || strings.Contains(stdout.String(), "failed to parse plugin bootstrap config") {
		t.Fatalf("did not expect config error/warn diagnostics on stdout, got:\nstdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	}
}

// TestTUIClientFailureExitsWithFailure drives the TUI client against a target
// that serves neither the v8 nor the v0 management contract. That is the
// decisive failure: the client pre-flight rejects the target and the process
// exits non-zero. A bare closed port is only a transport failure now, so the TUI
// parks on its "Connect Management API" password prompt instead of failing.
func TestTUIClientFailureExitsWithFailure(t *testing.T) {
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(stub.Close)

	dir := t.TempDir()
	configPath := writeTestServerConfig(t, dir, 18317)
	exitCode, stdout, stderr := runTUIProcess(t, nil, dir, "--config", configPath, "--tui", "--management-base-url", stub.URL)
	if exitCode != 1 {
		t.Fatalf("expected exit code 1 for an unsupported management target, got exit=%d\nstdout:\n%s\nstderr:\n%s",
			exitCode, stdout, stderr)
	}
	if !strings.Contains(stderr, "TUI error:") {
		t.Fatalf("expected TUI error on stderr, got:\nstdout:\n%s\nstderr:\n%s", stdout, stderr)
	}
	if !strings.Contains(stderr, "management API not supported") {
		t.Fatalf("expected the unsupported management contract to be named on stderr, got:\nstdout:\n%s\nstderr:\n%s", stdout, stderr)
	}
}

func TestTUIStandaloneEmbeddedServerNotReadyExitsWithFailure(t *testing.T) {
	listener, errListen := net.Listen("tcp", "127.0.0.1:0")
	if errListen != nil {
		t.Fatal(errListen)
	}
	t.Cleanup(func() {
		_ = listener.Close()
	})
	go func() {
		for {
			conn, errAccept := listener.Accept()
			if errAccept != nil {
				return
			}
			_ = conn.Close()
		}
	}()

	dir := t.TempDir()
	configPath := writeTestServerConfig(t, dir, listener.Addr().(*net.TCPAddr).Port)
	command, stdout, stderr := newServerExitCommand(t, dir, "--config", configPath, "--tui", "--standalone", "--local-model")
	errRun := command.Run()
	if command.ProcessState == nil || command.ProcessState.ExitCode() != 1 {
		t.Fatalf("expected exit code 1 when standalone embedded server is not ready, got err=%v exit=%d\nstdout:\n%s\nstderr:\n%s",
			errRun, command.ProcessState.ExitCode(), stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "TUI error: embedded server is not ready") {
		t.Fatalf("expected embedded server not ready error on stderr, got:\nstdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	}
}

// TestTUIStandaloneKeepsEmbeddedServerUpWhileAttached replaces the old
// "standalone TUI failure exits non-zero" expectation, which no longer matches
// the product: standalone mode starts the embedded server and authenticates with
// a generated management password, so there is no auth gate and nothing fails
// on its own. What stays observable (and portable, because Bubble Tea reads the
// Windows console directly instead of stdin) is that the attached TUI keeps the
// embedded management API reachable and reports no "TUI error:". The matching
// non-zero exit path for a standalone server that cannot start is covered by
// TestTUIStandaloneEmbeddedServerNotReadyExitsWithFailure.
func TestTUIStandaloneKeepsEmbeddedServerUpWhileAttached(t *testing.T) {
	listener, errListen := net.Listen("tcp", "127.0.0.1:0")
	if errListen != nil {
		t.Fatal(errListen)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if errClose := listener.Close(); errClose != nil {
		t.Fatal(errClose)
	}

	dir := t.TempDir()
	configPath := writeTestServerConfig(t, dir, port)
	ctx, cancel := context.WithTimeout(context.Background(), tuiExitDeadline)
	defer cancel()
	command, stdout, stderr := newServerExitCommandWithInput(ctx, dir, nil, "--config", configPath, "--tui", "--standalone", "--local-model")
	useServerExitTestConsole(command)
	if errStart := command.Start(); errStart != nil {
		t.Fatal(errStart)
	}
	done := make(chan error, 1)
	go func() {
		done <- command.Wait()
	}()
	stopped := false
	defer func() {
		if !stopped {
			_ = command.Process.Kill()
			<-done
		}
	}()

	managementURL := fmt.Sprintf("http://127.0.0.1:%d/v8/management/config", port)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(15 * time.Second)
	for {
		select {
		case errWait := <-done:
			stopped = true
			t.Fatalf("standalone TUI exited before the embedded server answered: %v\nstdout:\n%s\nstderr:\n%s",
				errWait, stdout.String(), stderr.String())
		default:
		}
		response, errGet := client.Get(managementURL)
		if errGet == nil {
			_ = response.Body.Close()
			if response.StatusCode != http.StatusUnauthorized && response.StatusCode != http.StatusOK {
				t.Fatalf("expected the embedded management API to answer 401/200, got %d", response.StatusCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("embedded management API never answered %s: %v\nstdout:\n%s\nstderr:\n%s",
				managementURL, errGet, stdout.String(), stderr.String())
		}
		time.Sleep(50 * time.Millisecond)
	}

	select {
	case errWait := <-done:
		stopped = true
		t.Fatalf("standalone TUI exited while attached to a healthy embedded server: %v\nstdout:\n%s\nstderr:\n%s",
			errWait, stdout.String(), stderr.String())
	case <-time.After(time.Second):
	}
	if strings.Contains(stderr.String(), "TUI error:") {
		t.Fatalf("did not expect a TUI error while the embedded server is healthy, got:\nstdout:\n%s\nstderr:\n%s",
			stdout.String(), stderr.String())
	}
	_ = command.Process.Kill()
	<-done
	stopped = true
}

func TestServerOccupiedPortExitsWithFailure(t *testing.T) {
	listener, errListen := net.Listen("tcp", "127.0.0.1:0")
	if errListen != nil {
		t.Fatal(errListen)
	}
	t.Cleanup(func() {
		_ = listener.Close()
	})

	dir := t.TempDir()
	configPath := writeTestServerConfig(t, dir, listener.Addr().(*net.TCPAddr).Port)
	command, stdout, stderr := newServerExitCommand(t, dir, "--config", configPath, "--local-model")
	errRun := command.Run()
	if command.ProcessState == nil || command.ProcessState.ExitCode() != 1 {
		t.Fatalf("expected exit code 1 for occupied port, got err=%v exit=%d\nstdout:\n%s\nstderr:\n%s",
			errRun, command.ProcessState.ExitCode(), stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "failed to start HTTP server") {
		t.Fatalf("expected HTTP bind failure on stderr, got:\nstdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	}
}

func TestServerInterruptExitsSuccessfully(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("os.Interrupt cannot be sent to a process on Windows")
	}
	listener, errListen := net.Listen("tcp", "127.0.0.1:0")
	if errListen != nil {
		t.Fatal(errListen)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if errClose := listener.Close(); errClose != nil {
		t.Fatal(errClose)
	}

	dir := t.TempDir()
	configPath := writeTestServerConfig(t, dir, port)
	command, stdout, stderr := newServerExitCommand(t, dir, "--config", configPath, "--local-model")
	if errStart := command.Start(); errStart != nil {
		t.Fatal(errStart)
	}
	t.Cleanup(func() {
		_ = command.Process.Kill()
	})

	done := make(chan error, 1)
	go func() {
		done <- command.Wait()
	}()

	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		connection, errDial := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 100*time.Millisecond)
		if errDial == nil {
			_ = connection.Close()
			break
		}
		select {
		case errWait := <-done:
			t.Fatalf("server exited before listening: %v\nstdout:\n%s\nstderr:\n%s", errWait, stdout.String(), stderr.String())
		case <-deadline.C:
			t.Fatal("server did not start listening")
		case <-ticker.C:
		}
	}

	if errSignal := command.Process.Signal(os.Interrupt); errSignal != nil {
		t.Fatal(errSignal)
	}
	if errWait := <-done; errWait != nil {
		t.Fatalf("expected a successful interrupt shutdown, got %v\nstdout:\n%s\nstderr:\n%s", errWait, stdout.String(), stderr.String())
	}
}
