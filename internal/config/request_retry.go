package config

import (
	"sync"

	log "github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

var upstreamErrorRetryLimitWarnOnce sync.Once

// warnIgnoredUpstreamErrorRetryLimit reports a removed retry key once.
// The value is not copied into request-retry.
func warnIgnoredUpstreamErrorRetryLimit(node *yaml.Node) {
	if node == nil {
		return
	}
	root := node
	if node != nil && node.Kind == yaml.DocumentNode && len(node.Content) > 0 {
		root = node.Content[0]
	}
	if yamlPath(root, "routing.retry.upstream-error-retry-limit") == nil && yamlPath(root, "upstream-error-retry-limit") == nil {
		return
	}
	upstreamErrorRetryLimitWarnOnce.Do(func() {
		log.Warn("upstream-error-retry-limit is ignored; request-retry is the only outer sweep limit")
	})
}

// migrateDeprecatedRetryKeys rewrites removed retry knobs before v8 flattening.
// max-retry-interval fills min-retry-interval only when the new key is absent.
// transient-error-cooldown-seconds is reported and left unused.
func migrateDeprecatedRetryKeys(root *yaml.Node) {
	if root == nil {
		return
	}
	if root.Kind == yaml.DocumentNode && len(root.Content) > 0 {
		root = root.Content[0]
	}
	if root == nil || root.Kind != yaml.MappingNode {
		return
	}
	warnIgnoredTransientErrorCooldown(root)
	adoptDeprecatedMaxRetryInterval(root)
}

func warnIgnoredTransientErrorCooldown(root *yaml.Node) {
	if yamlPath(root, "routing.cooldown.transient-error-cooldown-seconds") == nil && yamlPath(root, "transient-error-cooldown-seconds") == nil {
		return
	}
	log.Warn("transient-error-cooldown-seconds is ignored; same-credential waits use Retry-After when present, otherwise min-retry-interval unless cooling is disabled")
}

func adoptDeprecatedMaxRetryInterval(root *yaml.Node) {
	oldNested := yamlPath(root, "routing.retry.max-retry-interval")
	oldFlat := yamlPath(root, "max-retry-interval")
	if oldNested == nil && oldFlat == nil {
		return
	}
	log.Warn("max-retry-interval is deprecated; use min-retry-interval")
	if yamlPath(root, "routing.retry.min-retry-interval") == nil && yamlPath(root, "min-retry-interval") == nil {
		switch {
		case oldNested != nil:
			setYAMLPath(root, "routing.retry.min-retry-interval", deepCopyNode(oldNested))
		default:
			setYAMLPath(root, "min-retry-interval", deepCopyNode(oldFlat))
		}
	}
	deleteYAMLPath(root, "routing.retry.max-retry-interval")
	deleteYAMLPath(root, "max-retry-interval")
}
