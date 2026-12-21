package config

import (
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
)

// SaveCodexHeaderDefaults updates both Codex header defaults in one locked
// config-file write, preserving comments and the document's current layout.
func SaveCodexHeaderDefaults(configFile string, expected, next CodexHeaderDefaults) error {
	if strings.TrimSpace(configFile) == "" {
		return fmt.Errorf("config file path is empty")
	}
	return withConfigFile(configFile, configWrite, func(file *lockedConfigFile) error {
		current, err := ParseConfigBytes(file.snapshot.data)
		if err != nil {
			return err
		}
		if current.CodexHeaderDefaults != expected {
			return fmt.Errorf("Codex header defaults changed on disk")
		}
		docs, err := decodeConfigStream(file.snapshot.data)
		if err != nil {
			return err
		}
		if len(docs) == 0 || len(docs[0].Content) == 0 || docs[0].Content[0].Kind != yaml.MappingNode {
			return fmt.Errorf("expected root mapping node")
		}
		root := docs[0].Content[0]
		path := []string{"codex-header-defaults"}
		if IsV8ConfigLayout(root) {
			path = []string{"oauth", "providers", "codex", "header-defaults"}
		}
		setConfigScalar(root, append(path, "user-agent"), next.UserAgent)
		if next.BetaFeatures != expected.BetaFeatures {
			setConfigScalar(root, append(path, "beta-features"), next.BetaFeatures)
		}
		updated, err := encodeConfigDocument(docs[0], file.snapshot.data, docs)
		if err != nil {
			return err
		}
		_, err = file.replace(updated)
		return err
	})
}
