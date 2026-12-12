// Copyright 2026 Redpanda Data, Inc.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.md
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0

package config

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"
)

// ExternalCodec configures an external gRPC CodecService used to decode record values.
type ExternalCodec struct {
	Enabled bool   `yaml:"enabled"`
	Target  string `yaml:"target"`
	// TopicNames allows literal names or /regex/ patterns. Empty allows all regular topics.
	TopicNames       []string      `yaml:"topicNames"`
	Timeout          time.Duration `yaml:"timeout"`
	MaxRequestBytes  int           `yaml:"maxRequestBytes"`
	MaxResponseBytes int           `yaml:"maxResponseBytes"`
	TLS              TLS           `yaml:"tls"`
}

// SetDefaults populates default values for ExternalCodec.
func (c *ExternalCodec) SetDefaults() {
	c.Timeout = 2 * time.Second
	c.MaxRequestBytes = 4 << 20
	c.MaxResponseBytes = 16 << 20
	c.TLS.SetDefaults()
}

// Validate checks the ExternalCodec configuration when enabled.
func (c *ExternalCodec) Validate() error {
	if !c.Enabled {
		return nil
	}

	if strings.TrimSpace(c.Target) == "" {
		return errors.New("external codec is enabled but no target is configured")
	}

	if c.Timeout <= 0 {
		return fmt.Errorf("external codec timeout must be positive, got %s", c.Timeout)
	}

	if c.MaxRequestBytes <= 0 || c.MaxRequestBytes > math.MaxInt32 {
		return fmt.Errorf("external codec maxRequestBytes must be between 1 and %d, got %d", math.MaxInt32, c.MaxRequestBytes)
	}

	if c.MaxResponseBytes <= 0 || c.MaxResponseBytes > math.MaxInt32 {
		return fmt.Errorf("external codec maxResponseBytes must be between 1 and %d, got %d", math.MaxInt32, c.MaxResponseBytes)
	}

	if _, err := c.TopicPatterns(); err != nil {
		return err
	}

	fileTLS := c.TLS.CaFilepath != "" || c.TLS.CertFilepath != "" || c.TLS.KeyFilepath != ""
	if c.TLS.Enabled && fileTLS && c.TLS.RefreshInterval <= 0 {
		return errors.New("external codec tls.refreshInterval must be positive for file-backed TLS")
	}
	if err := c.TLS.Validate(); err != nil {
		return fmt.Errorf("failed to validate external codec TLS config: %w", err)
	}

	return nil
}

// TopicPatterns compiles the allowlist without treating dots in literal topic names as wildcards.
func (c *ExternalCodec) TopicPatterns() ([]*regexp.Regexp, error) {
	patterns := make([]*regexp.Regexp, 0, len(c.TopicNames))
	for _, topic := range c.TopicNames {
		if topic == "" || topic == "//" {
			return nil, errors.New("external codec topic pattern must not be empty")
		}
		expr := "^" + regexp.QuoteMeta(topic) + "$"
		if len(topic) > 1 && strings.HasPrefix(topic, "/") && strings.HasSuffix(topic, "/") {
			expr = topic[1 : len(topic)-1]
		}
		re, err := regexp.Compile(expr)
		if err != nil {
			return nil, fmt.Errorf("invalid external codec topic pattern %q: %w", topic, err)
		}
		patterns = append(patterns, re)
	}
	return patterns, nil
}
