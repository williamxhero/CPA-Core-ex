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
