package auth

import (
	"bytes"
	"context"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func scheduledRecoveryTransient(ctx context.Context, err error) bool {
	if scheduledUpstreamTransient(err) {
		return true
	}
	if !budgetAllowsMidstreamOriginalResend(ctx) {
		return false
	}
	return isRetryableUpstreamFailure(err, clienterror.Classify(statusCodeFromError(err), err.Error()))
}

func midstreamRecoveryAllowed(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, class MidstreamRecoveryClass) bool {
	switch class {
	case MidstreamRecoveryToolResend, MidstreamRecoveryTextContinue, MidstreamRecoveryNone:
	default:
		return false
	}
	if streamReplayForbidden(opts) {
		return false
	}
	if requestMayRunHostedTools(opts.OriginalRequest) {
		return false
	}
	if len(req.Payload) > 0 && (len(opts.OriginalRequest) == 0 || !bytes.Equal(opts.OriginalRequest, req.Payload)) &&
		requestMayRunHostedTools(req.Payload) {
		return false
	}
	if budget, ok := RequestBudgetSnapshotFromContext(ctx); !ok || budget.ReplayUnsafe {
		return false
	}
	return true
}

func midstreamRecoveryEligible(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, class MidstreamRecoveryClass, snap MidstreamForwardedSnapshot, deliveredAny, outputCommitted bool) bool {
	if !midstreamRecoveryAllowed(ctx, req, opts, class) {
		return false
	}
	switch class {
	case MidstreamRecoveryToolResend:
		return deliveredAny
	case MidstreamRecoveryTextContinue:
		if strings.TrimSpace(snap.AssistantPlainText) == "" {
			return false
		}
		return deliveredAny || outputCommitted
	case MidstreamRecoveryNone:
		// Reasoning-only output cannot continue as plain text. Resend the
		// original body after something was committed. An empty attempt stays
		// on the classic retry and is not armed here.
		return deliveredAny || outputCommitted
	default:
		return false
	}
}

func (s *streamReplayState) armMidstreamOriginalResend(class MidstreamRecoveryClass, snap MidstreamForwardedSnapshot) {
	switch class {
	case MidstreamRecoveryToolResend, MidstreamRecoveryTextContinue, MidstreamRecoveryNone:
	default:
		return
	}
	if s == nil {
		return
	}
	s.midstreamClass.Store(class)
	s.midstreamSnapshot.Store(snap)
	s.midstreamRepeat.Store(true)
}

func (s *streamReplayState) midstreamOriginalResendRepeatAllowed() bool {
	return s != nil && s.midstreamRepeat.Load()
}

func (s *streamReplayState) clearMidstreamOriginalResend() {
	if s == nil {
		return
	}
	s.midstreamRepeat.Store(false)
	s.midstreamClass.Store(MidstreamRecoveryClass(""))
	s.midstreamSnapshot.Store(MidstreamForwardedSnapshot{})
}

func (s *streamReplayState) midstreamRecoveryClass() MidstreamRecoveryClass {
	if s == nil {
		return ""
	}
	if raw := s.midstreamClass.Load(); raw != nil {
		if class, ok := raw.(MidstreamRecoveryClass); ok {
			return class
		}
	}
	return ""
}

func (s *streamReplayState) midstreamRecoverySnapshot() MidstreamForwardedSnapshot {
	if s == nil {
		return MidstreamForwardedSnapshot{}
	}
	if raw := s.midstreamSnapshot.Load(); raw != nil {
		if snap, ok := raw.(MidstreamForwardedSnapshot); ok {
			return snap
		}
	}
	return MidstreamForwardedSnapshot{}
}

func (b *requestBudget) armMidstreamOriginalResend() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.midstreamOriginalResendPending = true
	b.mu.Unlock()
}

func (b *requestBudget) midstreamOriginalResendActive() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.midstreamOriginalResendPending
}

func (b *requestBudget) clearMidstreamOriginalResend() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.midstreamOriginalResendPending = false
	b.mu.Unlock()
}

func budgetAllowsMidstreamOriginalResend(ctx context.Context) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if state := streamReplayStateFromContext(ctx); state != nil && state.midstreamOriginalResendRepeatAllowed() {
		if budget, ok := RequestBudgetSnapshotFromContext(ctx); ok && !budget.ReplayUnsafe {
			return true
		}
	}
	b := requestBudgetFromContext(ctx)
	if b == nil || !b.midstreamOriginalResendActive() {
		return false
	}
	if budget, ok := RequestBudgetSnapshotFromContext(ctx); ok && budget.ReplayUnsafe {
		return false
	}
	return true
}

const midstreamRecoveryModeNone = "none"

func stopMidstreamReplayAfterToolCompletion(ctx context.Context) {
	b := requestBudgetFromContext(ctx)
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hostedToolRiskOnly = false
	b.ReplayUnsafe = true
	b.RetryStopReason = string(retryStopReplayUnsafe)
	updateRoutingAccounting(b.trace.Load(), b.RequestBudgetSnapshot)
}

func recordMidstreamRecoveryModeIfAbsent(ctx context.Context) {
	b := requestBudgetFromContext(ctx)
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.MidstreamRecoveryMode != "" {
		b.mu.Unlock()
		return
	}
	b.MidstreamRecoveryMode = midstreamRecoveryModeNone
	snapshot := b.RequestBudgetSnapshot
	b.mu.Unlock()
	updateRoutingAccounting(b.trace.Load(), snapshot)
}

func recordMidstreamRecoveryForReplay(ctx context.Context) {
	state := streamReplayStateFromContext(ctx)
	if state == nil || !state.midstreamOriginalResendRepeatAllowed() {
		recordMidstreamRecoveryObserved(ctx, MidstreamRecoveryNone)
		return
	}
	recordMidstreamRecoveryObserved(ctx, state.midstreamRecoveryClass())
}

func recordMidstreamRecoveryObserved(ctx context.Context, class MidstreamRecoveryClass) {
	mode := MidstreamRecoveryObservedMode(class)
	b := requestBudgetFromContext(ctx)
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.MidstreamRecoveryMode == mode {
		b.mu.Unlock()
		return
	}
	b.MidstreamRecoveryMode = mode
	snapshot := b.RequestBudgetSnapshot
	b.mu.Unlock()
	updateRoutingAccounting(b.trace.Load(), snapshot)
}

func armMidstreamOriginalResendAccounting(ctx context.Context, state *streamReplayState, class MidstreamRecoveryClass, snap MidstreamForwardedSnapshot) {
	if state != nil {
		state.armMidstreamOriginalResend(class, snap)
	}
	if b := requestBudgetFromContext(ctx); b != nil {
		b.armMidstreamOriginalResend()
	}
	recordMidstreamRecoveryObserved(ctx, class)
}

func clearMidstreamOriginalResendAccounting(ctx context.Context) {
	if state := streamReplayStateFromContext(ctx); state != nil {
		state.clearMidstreamOriginalResend()
	}
	if b := requestBudgetFromContext(ctx); b != nil {
		b.clearMidstreamOriginalResend()
	}
}

func applyMidstreamRecoveryToReplay(state *streamReplayState, req *cliproxyexecutor.Request, opts *cliproxyexecutor.Options) {
	if state == nil || !state.midstreamOriginalResendRepeatAllowed() {
		return
	}
	class := state.midstreamRecoveryClass()
	snap := state.midstreamRecoverySnapshot()
	original := opts.OriginalRequest
	if len(original) == 0 && req != nil && len(req.Payload) > 0 {
		original = req.Payload
	}
	body, err := BuildMidstreamRecoveryUpstreamBody(original, opts.SourceFormat, class, snap)
	if err != nil || len(body) == 0 {
		return
	}
	opts.OriginalRequest = body
	if req != nil && len(req.Payload) > 0 {
		req.Payload = bytes.Clone(body)
	}
}
