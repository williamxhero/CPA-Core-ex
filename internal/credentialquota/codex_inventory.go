package credentialquota

import (
	"bytes"
	"strings"

	"github.com/MoeForge/moego/json"
)

// Called only after the selected WHAM response passes the existing parser. To
// authorize pruning, every slot must be present (an explicit null means absent).
// Omitted additional limits are accepted only for the verified Free shape.
func codexWindowInventoryComplete(data []byte, plan string) bool {
	type slots struct {
		Primary   json.RawMessage `json:"primary_window"`
		Secondary json.RawMessage `json:"secondary_window"`
	}
	var root struct {
		Main       slots           `json:"rate_limit"`
		Additional json.RawMessage `json:"additional_rate_limits"`
	}
	if json.Unmarshal(data, &root) != nil || len(root.Main.Primary) == 0 || len(root.Main.Secondary) == 0 {
		return false
	}
	isNull := func(value json.RawMessage) bool { return bytes.Equal(bytes.TrimSpace(value), []byte("null")) }
	if isNull(root.Main.Primary) && isNull(root.Main.Secondary) {
		return false
	}
	if len(root.Additional) == 0 {
		if plan != "free" || !isNull(root.Main.Secondary) {
			return false
		}
		var primary codexWindow
		return json.Unmarshal(root.Main.Primary, &primary) == nil && primary.Seconds != nil && *primary.Seconds == 2592000
	}
	var extra []struct {
		Name  string `json:"limit_name"`
		Model string `json:"metered_feature"`
		Rate  slots  `json:"rate_limit"`
	}
	if json.Unmarshal(root.Additional, &extra) != nil {
		return false
	}
	seen := make(map[string]bool, len(extra))
	for _, limit := range extra {
		name, model := strings.TrimSpace(limit.Name), strings.TrimSpace(limit.Model)
		// The normalized public window inventory keys additional limits by
		// model; don't certify ambiguous, collapsed additional buckets.
		if name == "" || name != limit.Name || model == "" || model != limit.Model || seen[model] || len(limit.Rate.Primary) == 0 || len(limit.Rate.Secondary) == 0 {
			return false
		}
		seen[model] = true
	}
	return true
}
