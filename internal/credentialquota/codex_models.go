package credentialquota

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
)

const codexModelsClientVersion = "0.177.1"
const codexModelsEndpoint = "https://chatgpt.com/backend-api/codex/models?client_version=" + codexModelsClientVersion

// CodexModels reads only the selected native account's public API catalog.
// It returns no upstream payload, internal names, or credentials to its caller.
func CodexModels(ctx context.Context, metadata map[string]any, selectedPlan string, n NetworkOptions) ([]string, string) {
	token, _ := metadata["access_token"].(string)
	account, _ := metadata["account_id"].(string)
	if token == "" || strings.TrimSpace(account) == "" {
		return nil, "auth_error"
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	data, status, _ := readSelected(ctx, codexModelsEndpoint, token, account, n)
	if status != "success" {
		return nil, status
	}
	var root struct {
		Models []struct {
			Slug       string   `json:"slug"`
			Visibility string   `json:"visibility"`
			API        *bool    `json:"supported_in_api"`
			Plans      []string `json:"available_in_plans"`
		} `json:"models"`
	}
	if !unambiguousQuotaReading(data) || json.Unmarshal(data, &root) != nil || len(root.Models) == 0 || len(root.Models) > 512 {
		return nil, "parse_error"
	}
	seen := make(map[string]bool, len(root.Models))
	ids := make([]string, 0, len(root.Models))
	for _, item := range root.Models {
		if !validCodexModelID(item.Slug) || seen[item.Slug] || item.API == nil || (item.Visibility != "list" && item.Visibility != "hide") {
			return nil, "parse_error"
		}
		seen[item.Slug] = true
		for _, plan := range item.Plans {
			if !validCodexModelID(plan) {
				return nil, "parse_error"
			}
		}
		eligible := len(item.Plans) == 0 || (selectedPlan != "" && slices.Contains(item.Plans, selectedPlan))
		if eligible && item.Visibility == "list" && *item.API && item.Slug != "gpt-reserve" && item.Slug != "codex-auto-review" {
			ids = append(ids, item.Slug)
		}
	}
	if len(ids) == 0 {
		return nil, "parse_error" // Do not revoke the last known catalog on empty evidence.
	}
	return ids, "success"
}

func validCodexModelID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i, c := range id {
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || i > 0 && (c == '-' || c == '_' || c == '.') {
			continue
		}
		return false
	}
	return true
}
