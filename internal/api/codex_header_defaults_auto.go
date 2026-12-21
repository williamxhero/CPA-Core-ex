package api

import (
	"context"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"golang.org/x/mod/semver"
)

func parseCodexClientVersion(ua string) (string, bool) {
	product, rest, found := strings.Cut(strings.TrimSpace(ua), "/")
	if !found {
		return "", false
	}
	switch strings.ToLower(product) {
	case "codex desktop", "codex-desktop", "codex-tui", "codex_cli_rs", "codex-rs", "codex_exec", "codex-acp", "codex_acp":
	default:
		return "", false
	}
	token, _, _ := strings.Cut(rest, " ")
	version := "v" + strings.TrimPrefix(token, "v")
	return version, semver.IsValid(version)
}

func (s *Server) codexHeaderDefaultsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if c != nil && c.Request != nil {
			s.observeCodexClientHeaders(c.GetHeader("User-Agent"), c.GetHeader("X-Codex-Beta-Features"))
		}
		c.Next()
	}
}

func (s *Server) observeCodexClientHeaders(userAgent, betaFeatures string) {
	if s == nil || !auth.IsCodexClientUserAgent(userAgent) {
		return
	}
	incoming, ok := parseCodexClientVersion(userAgent)
	if !ok {
		return
	}
	s.codexHeaderDefaultsMu.Lock()
	defer s.codexHeaderDefaultsMu.Unlock()

	current := s.getConfig()
	if current == nil || current.Home.Enabled {
		return
	}
	if existing, parsed := parseCodexClientVersion(current.CodexHeaderDefaults.UserAgent); parsed && semver.Compare(incoming, existing) <= 0 {
		return
	}

	next := current.CloneForRuntime()
	next.CodexHeaderDefaults.UserAgent = strings.TrimSpace(userAgent)
	if strings.TrimSpace(betaFeatures) != "" {
		next.CodexHeaderDefaults.BetaFeatures = strings.TrimSpace(betaFeatures)
	}
	if strings.TrimSpace(s.configFilePath) != "" {
		if err := config.SaveCodexHeaderDefaults(s.configFilePath, current.CodexHeaderDefaults, next.CodexHeaderDefaults); err != nil {
			log.WithError(err).Warn("failed to persist newer Codex client header defaults")
			return
		}
		if s.configReloadHook != nil {
			s.configReloadHook(context.Background(), next)
			return
		}
	}
	if !s.UpdateClientsContext(context.Background(), next) {
		log.Warn("failed to publish newer Codex client header defaults")
	}
}
