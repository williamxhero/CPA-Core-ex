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

func midstreamOriginalResendClass(class MidstreamRecoveryClass) bool {
	return class == MidstreamRecoveryNone || class == MidstreamRecoveryToolResend
}

func midstreamRecoveryAllowed(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, class MidstreamRecoveryClass) bool {
	switch class {
	case MidstreamRecoveryToolResend, MidstreamRecoveryTextContinue:
	default:
		return false
	}
	if streamReplayForbidden(opts) {
		return false
	}
	if requestMayRunHostedTools(opts.OriginalRequest) || requestMayRunHostedTools(req.Payload) {
		return false
	}
	if budget, ok := RequestBudgetSnapshotFromContext(ctx); !ok || budget.ReplayUnsafe {
		return false
	}
	return true
}

func midstreamOriginalResendAllowed(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, class MidstreamRecoveryClass) bool {
	return class == MidstreamRecoveryToolResend && midstreamRecoveryAllowed(ctx, req, opts, class)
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
	default:
		return false
	}
}

func midstreamRecoveryAfterDelivery(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, class MidstreamRecoveryClass, deliveredAny bool) bool {
	return midstreamRecoveryEligible(ctx, req, opts, class, MidstreamForwardedSnapshot{}, deliveredAny, false)
}

func midstreamOriginalResendAfterDelivery(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, class MidstreamRecoveryClass, deliveredAny bool) bool {
	return midstreamRecoveryAfterDelivery(ctx, req, opts, class, deliveredAny) && class == MidstreamRecoveryToolResend
}

func (s *streamReplayState) armMidstreamOriginalResend(class MidstreamRecoveryClass, snap MidstreamForwardedSnapshot) {
	switch class {
	case MidstreamRecoveryToolResend, MidstreamRecoveryTextContinue:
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
	if state := streamReplayStateFromContext(ctx); state != nil && state.midstreamOriginalResendRepeatAllowed() {
		if budget, ok := RequestBudgetSnapshotFromContext(ctx); ok && !budget.ReplayUnsafe && ctx.Err() == nil {
			return true
		}
	}
	b := requestBudgetFromContext(ctx)
	return b != nil && b.midstreamOriginalResendActive() && ctx.Err() == nil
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
	if mode == "" {
		return
	}
	b := requestBudgetFromContext(ctx)
	if b == nil {
		return
	}
	b.mu.Lock()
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
