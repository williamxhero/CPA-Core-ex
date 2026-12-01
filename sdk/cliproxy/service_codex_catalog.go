package cliproxy

import (
	"context"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

type codexCatalog struct {
	registrationEpoch uint64
	credentialVersion uint64
	accountID         string
	ids               []string
}

func (s *Service) cachedCodexCatalog(a *coreauth.Auth) []string {
	if s == nil || a == nil || a.SourcePluginID != "" {
		return nil
	}
	account, _ := a.Metadata["account_id"].(string)
	s.codexCatalogMu.RLock()
	entry := s.codexCatalogs[a.ID]
	s.codexCatalogMu.RUnlock()
	if entry.registrationEpoch != a.RegistrationEpoch || entry.credentialVersion != a.CredentialVersion || entry.accountID != account {
		return nil
	}
	return entry.ids
}

func codexCatalogModels(ids []string) []*ModelInfo {
	builtins := registry.WithCodexBuiltins(nil)
	local := make(map[string]bool, len(builtins))
	for _, model := range builtins {
		model.CatalogSource = "local_builtin"
		local[model.ID] = true
	}
	known := make(map[string]*ModelInfo)
	for _, model := range registry.GetCodexProModels() {
		known[model.ID] = model
	}
	models := make([]*ModelInfo, 0, len(ids)+len(builtins))
	for _, id := range ids {
		if local[id] {
			continue
		}
		model := known[id]
		if model == nil {
			model = &ModelInfo{ID: id, Object: "model", Type: "openai", OwnedBy: "openai"}
		}
		model.CatalogSource = "provider_catalog"
		models = append(models, model)
	}
	return append(models, builtins...)
}

// publishCodexCatalog follows the normal OAuth model policy but replaces the
// registration without clearing cooldown/suspension projections. No grant or
// credential file is updated. holdBinding runs only during local publication.
func (s *Service) publishCodexCatalog(ctx context.Context, selected *coreauth.Auth, expectedEpoch uint64, ids []string, holdBinding func(func() bool) bool) bool {
	if s == nil || s.coreManager == nil || selected == nil || selected.Provider != "codex" || selected.SourcePluginID != "" || selected.AuthKind() == coreauth.AuthKindAPIKey || len(ids) == 0 || ctx.Err() != nil {
		return false
	}
	account, _ := selected.Metadata["account_id"].(string)
	if account == "" {
		return false
	}
	if selected.Disabled || selected.Status == coreauth.StatusDisabled || (s.pluginHost != nil && s.pluginHost.HasAuthModelProvider("codex")) {
		return false
	}
	cfg := s.currentConfig()
	if cfg != nil && cfg.Home.Enabled {
		return false
	}
	kind := selected.AuthKind()
	excluded := oauthExcludedModelsForConfig(cfg, "codex", kind)
	if val := selected.Attributes["excluded_models"]; strings.TrimSpace(val) != "" {
		excluded = strings.Split(val, ",")
	}
	models := applyExcludedModels(codexCatalogModels(ids), excluded)
	models = applyOAuthModelAliasForAuth(cfg, "codex", kind, selected.Attributes, models)
	models = s.appendPluginModels("codex", models, excluded)
	models = applyOAuthSettingsForAuth(cfg, "codex", kind, models)
	models = applyModelPrefixes(models, selected.Prefix, cfg != nil && cfg.ForceModelPrefix)
	// Same lock order as ordinary registration/owned auth persistence: auth,
	// config, source inventory, registry. Do no plugin work under these locks.
	published := s.coreManager.PublishIfCredentialRegistrationCurrent(ctx, selected, func() bool {
		s.cfgMu.RLock()
		defer s.cfgMu.RUnlock()
		if s.cfg != cfg {
			return false
		}
		return holdBinding(func() bool {
			if ctx.Err() != nil {
				return false
			}
			s.codexCatalogMu.Lock()
			defer s.codexCatalogMu.Unlock()
			if _, ok := registry.GetGlobalRegistry().ReplaceClientModels(selected.ID, "codex", expectedEpoch, models); !ok {
				return false
			}
			if s.codexCatalogs == nil {
				s.codexCatalogs = make(map[string]codexCatalog)
			}
			s.codexCatalogs[selected.ID] = codexCatalog{selected.RegistrationEpoch, selected.CredentialVersion, account, append([]string(nil), ids...)}
			return true
		})
	})
	if published {
		s.coreManager.RefreshSchedulerEntry(selected.ID)
	}
	return published
}
