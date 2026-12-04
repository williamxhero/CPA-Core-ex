package config

import (
	"fmt"
	"strconv"

	log "github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

func providerTransientRetriesError() error {
	return fmt.Errorf("provider-transient-retries must be an integer from 0 to %d", MaxProviderTransientRetries)
}

// providerTransientRetriesNode returns the value that wins at load time.
// The nested v8 key overrides the legacy flat key when both are present.
func providerTransientRetriesNode(root *yaml.Node) *yaml.Node {
	if nested := yamlPath(root, "routing.retry.provider-transient-retries"); nested != nil {
		return nested
	}
	return yamlPath(root, "provider-transient-retries")
}

func concreteYAMLNode(node *yaml.Node) *yaml.Node {
	seen := make(map[*yaml.Node]struct{}, 2)
	for node != nil && node.Kind == yaml.AliasNode {
		if _, ok := seen[node]; ok {
			return node
		}
		seen[node] = struct{}{}
		node = node.Alias
	}
	return node
}

func validProviderTransientRetriesNode(node *yaml.Node) bool {
	node = concreteYAMLNode(node)
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag != "!!int" {
		return false
	}
	value, err := strconv.Atoi(node.Value)
	if err != nil {
		return false
	}
	return value >= 0 && value <= MaxProviderTransientRetries
}

func rejectInvalidProviderTransientRetries(root *yaml.Node) error {
	node := providerTransientRetriesNode(root)
	if node == nil || validProviderTransientRetriesNode(node) {
		return nil
	}
	return providerTransientRetriesError()
}

// normalizedInvalidProviderTransientRetriesRoot rewrites one invalid effective
// value to the default and returns that document root. A nil root means the
// original bytes should be decoded unchanged. The caller must not write the
// rewritten tree back to disk.
func normalizedInvalidProviderTransientRetriesRoot(data []byte) *yaml.Node {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil || len(doc.Content) == 0 {
		return nil
	}
	root := doc.Content[0]
	node := providerTransientRetriesNode(root)
	if node == nil || validProviderTransientRetriesNode(node) {
		return nil
	}
	raw := ""
	if concrete := concreteYAMLNode(node); concrete != nil && concrete.Kind == yaml.ScalarNode {
		raw = concrete.Value
	}
	log.WithField("value", raw).Warnf("provider-transient-retries is invalid; using %d", DefaultProviderTransientRetries)
	*node = yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.Itoa(DefaultProviderTransientRetries)}
	return root
}
