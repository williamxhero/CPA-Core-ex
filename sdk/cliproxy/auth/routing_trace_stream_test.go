package auth

import (
	"context"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func TestStartStreamRoutingTraceWhenProviderSchedulingIsOff(t *testing.T) {
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{})
	id, errID := logging.GenerateRequestID()
	if errID != nil {
		t.Fatalf("GenerateRequestID(): %v", errID)
	}
	ctx := WithRequestBudget(logging.WithRequestID(context.Background(), id))

	if got := manager.StartStreamRoutingTrace(ctx, "gpt-6.3-astra", "gpt-6.3-astra"); got != id {
		t.Fatalf("stream trace ID = %q, want request ID %q", got, id)
	}
	RecordStreamBootstrapTimeout(ctx)
	RecordStreamTerminalEvent(ctx, "completed")
	RecordStreamTerminalEvent(ctx, "untrusted-upstream-value")
	FinishRoutingTrace(ctx, 200, nil)

	trace, ok := manager.RoutingTrace(id)
	if !ok {
		t.Fatal("stream diagnostic trace was not retained")
	}
	if !trace.StreamDiagnostic || trace.Mode != "off" {
		t.Fatalf("stream trace diagnostic=%t mode=%q, want true/off", trace.StreamDiagnostic, trace.Mode)
	}
	if trace.StreamBootstrapTimeoutCount != 1 || trace.StreamTerminalEvent != "completed" {
		t.Fatalf("stream trace timeout_count=%d terminal=%q", trace.StreamBootstrapTimeoutCount, trace.StreamTerminalEvent)
	}
}

func TestStreamReadTimeoutIsIncludedInRequestDiagnostic(t *testing.T) {
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{})
	id, errID := logging.GenerateRequestID()
	if errID != nil {
		t.Fatalf("GenerateRequestID(): %v", errID)
	}
	ctx := WithRequestBudget(logging.WithRequestID(context.Background(), id))
	manager.StartStreamRoutingTrace(ctx, "gpt-6.3-astra", "gpt-6.3-astra")

	_, _, errBootstrap := readStreamBootstrapWithTimeout(ctx, make(chan cliproxyexecutor.StreamChunk), time.Millisecond)
	if errBootstrap == nil {
		t.Fatal("expected stream bootstrap timeout")
	}
	FinishRoutingTrace(ctx, 504, errBootstrap)

	trace, ok := manager.RoutingTrace(id)
	if !ok {
		t.Fatal("stream diagnostic trace was not retained")
	}
	if trace.StreamBootstrapTimeoutCount != 1 {
		t.Fatalf("stream timeout count = %d, want 1", trace.StreamBootstrapTimeoutCount)
	}
}
