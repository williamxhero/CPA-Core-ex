package cliproxy

import (
	"context"
	"strings"

	management "github.com/router-for-me/CLIProxyAPI/v8/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// publishSelectedPluginModels re-publishes plugin-discovered models for one
// operator-selected credential after asking that credential's plugin to
// re-discover them upstream instead of serving its cached catalog.
//
// It is narrower than ordinary registration: it never commits a plugin-returned
// auth update, never touches other credentials, and publishes only when the
// credential, its credential generation, and the answering plugin instance are
// still the ones captured before the lookup. Any outcome other than
// SelectedModelRefreshPublished means nothing was published for that client and
// the caller must report an HTTP error instead of claiming a refresh.
func (s *Service) publishSelectedPluginModels(ctx context.Context, selected *coreauth.Auth) ([]*ModelInfo, management.SelectedModelRefreshOutcome) {
	if s == nil || s.coreManager == nil || s.pluginHost == nil || selected == nil || selected.ID == "" || ctx == nil || ctx.Err() != nil {
		return nil, management.SelectedModelRefreshIdentityChanged
	}
	providerKey := strings.ToLower(strings.TrimSpace(selected.Provider))
	if providerKey == "" || !s.pluginHost.SelectedModelRefreshSupported(providerKey) {
		return nil, management.SelectedModelRefreshUnsupported
	}
	current, okCurrent := s.coreManager.GetByID(selected.ID)
	if !okCurrent || current == nil || current.Disabled || current.Status == coreauth.StatusDisabled {
		return nil, management.SelectedModelRefreshIdentityChanged
	}
	// The management caller resolved this auth before the lookup; a replaced or
	// rotated credential must not receive models discovered for the old one.
	if current.RegistrationEpoch != selected.RegistrationEpoch ||
		current.CredentialVersion != selected.CredentialVersion ||
		strings.TrimSpace(current.Provider) != strings.TrimSpace(selected.Provider) {
		return nil, management.SelectedModelRefreshIdentityChanged
	}
	cfg := s.currentConfig()
	fence := newModelRegistrationFence(current, cfg)
	result := s.pluginHost.ModelsForAuthRefresh(ctx, current)
	if result.Err != nil {
		return nil, management.SelectedModelRefreshPluginFailed
	}
	if !result.Supported || !result.Handled || !result.PluginCurrent {
		// The capability was declared when the request arrived, but the plugin
		// instance that answered is no longer the active one.
		return nil, management.SelectedModelRefreshIdentityChanged
	}
	if result.Auth != nil {
		// A selected-model refresh does not own credential writes; refusing is
		// honest and leaves ordinary registration to reconcile the auth update.
		log.WithFields(log.Fields{"provider": providerKey}).Warn("selected model refresh returned an auth update; discarded it without publishing")
		return nil, management.SelectedModelRefreshPluginFailed
	}
	authKind := current.AuthKind()
	excluded := oauthExcludedModelsForConfig(cfg, providerKey, authKind)
	if current.Attributes != nil {
		if val, okExcluded := current.Attributes["excluded_models"]; okExcluded && strings.TrimSpace(val) != "" {
			excluded = strings.Split(val, ",")
		}
	}
	models := applyExcludedModels(result.Models, excluded)
	if len(models) > 0 {
		models = applyOAuthModelAliasForAuth(cfg, providerKey, authKind, current.Attributes, models)
		models = applyOAuthSettingsForAuth(cfg, providerKey, authKind, models)
		models = applyModelPrefixes(models, current.Prefix, cfg != nil && cfg.ForceModelPrefix)
	}
	normalized := make([]*ModelInfo, 0, len(models))
	for _, model := range models {
		if model == nil || strings.TrimSpace(model.ID) == "" {
			continue
		}
		clone := *model
		clone.ID = strings.TrimSpace(model.ID)
		normalized = append(normalized, &clone)
	}
	// Publication keeps the ordinary lock order (auth, config, registry) and
	// refuses when the credential generation or the registry epoch moved while
	// the plugin was looking up upstream.
	published := s.coreManager.PublishIfCredentialRegistrationCurrent(ctx, current, func() bool {
		s.cfgMu.RLock()
		defer s.cfgMu.RUnlock()
		if s.cfg != cfg || ctx.Err() != nil {
			return false
		}
		if len(normalized) == 0 {
			return registry.GetGlobalRegistry().UnregisterClientIfEpochCurrent(current.ID, fence.registryEpoch, func() bool { return true })
		}
		return registry.GetGlobalRegistry().RegisterClientIfEpochCurrent(current.ID, providerKey, fence.registryEpoch, normalized, func() bool { return true })
	})
	if !published {
		return nil, management.SelectedModelRefreshIdentityChanged
	}
	s.coreManager.RefreshSchedulerEntry(current.ID)
	return normalized, management.SelectedModelRefreshPublished
}
