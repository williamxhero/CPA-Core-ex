package auth

import (
	"context"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
)

// requestTerminalAuths records credentials whose failure is terminal for the
// rest of one request. Later sweeps must not select them again.
type requestTerminalAuths struct {
	ids map[string]struct{}
}

type requestTerminalAuthsKey struct{}

func withRequestTerminalAuths(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Value(requestTerminalAuthsKey{}).(*requestTerminalAuths); ok {
		return ctx
	}
	return context.WithValue(ctx, requestTerminalAuthsKey{}, &requestTerminalAuths{ids: map[string]struct{}{}})
}

func noteRequestTerminalAuth(ctx context.Context, authID string) {
	if authID == "" || ctx == nil {
		return
	}
	set, _ := ctx.Value(requestTerminalAuthsKey{}).(*requestTerminalAuths)
	if set == nil {
		return
	}
	if set.ids == nil {
		set.ids = map[string]struct{}{}
	}
	set.ids[authID] = struct{}{}
}

func excludeRequestTerminalAuths(ctx context.Context, ids map[string]struct{}) {
	for id := range requestTerminalAuthIDs(ctx) {
		ids[id] = struct{}{}
	}
}

func requestTerminalAuthIDs(ctx context.Context) map[string]struct{} {
	if ctx == nil {
		return nil
	}
	set, _ := ctx.Value(requestTerminalAuthsKey{}).(*requestTerminalAuths)
	if set == nil || len(set.ids) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(set.ids))
	for id := range set.ids {
		out[id] = struct{}{}
	}
	return out
}

func (m *Manager) allRequestCandidatesTerminal(ctx context.Context, providers []string, model string) bool {
	ids := requestTerminalAuthIDs(ctx)
	if m == nil || len(ids) == 0 || len(providers) == 0 {
		return false
	}
	providerSet := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		providerSet[canonicalSchedulingProvider(provider)] = struct{}{}
	}
	registryRef := registry.GetGlobalRegistry()
	m.mu.RLock()
	defer m.mu.RUnlock()
	found := false
	for _, auth := range m.auths {
		if auth == nil || auth.Disabled || auth.Status == StatusDisabled || auth.ID == "" {
			continue
		}
		if _, ok := providerSet[canonicalSchedulingProvider(executorKeyFromAuth(auth))]; !ok {
			continue
		}
		if model != "" && !m.authSupportsRouteModel(registryRef, auth, model) {
			continue
		}
		found = true
		if _, terminal := ids[auth.ID]; !terminal {
			return false
		}
	}
	return found
}
