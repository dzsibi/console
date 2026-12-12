// Copyright 2026 Redpanda Data, Inc.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.md
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0

// Package extcodec implements the gRPC client for external codecs.
package extcodec

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"

	"github.com/redpanda-data/console/backend/pkg/config"
	codecv1alpha1 "github.com/redpanda-data/console/backend/pkg/protogen/redpanda/api/codec/v1alpha1"
)

// Client manages a shared gRPC connection to an external CodecService.
type Client struct {
	conn            *grpc.ClientConn
	rpc             codecv1alpha1.CodecServiceClient
	logger          *slog.Logger
	timeout         time.Duration
	maxRequestBytes int
	allowedTopics   []*regexp.Regexp
	stopTLSReload   context.CancelFunc
}

// NewClient constructs a shared gRPC client for the configured codec.
func NewClient(cfg config.ExternalCodec, logger *slog.Logger) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	compiled, err := cfg.TopicPatterns()
	if err != nil {
		return nil, err
	}

	reloadCtx, cancel := context.WithCancel(context.Background())
	creds, err := transportCredentials(reloadCtx, &cfg, logger)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to configure external codec TLS: %w", err)
	}

	conn, err := grpc.NewClient(
		cfg.Target,
		grpc.WithTransportCredentials(creds),
		grpc.WithDisableRetry(),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(cfg.MaxRequestBytes),
			grpc.MaxCallRecvMsgSize(cfg.MaxResponseBytes),
		),
	)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to create external codec gRPC client: %w", err)
	}

	return &Client{
		conn:            conn,
		rpc:             codecv1alpha1.NewCodecServiceClient(conn),
		logger:          logger,
		timeout:         cfg.Timeout,
		maxRequestBytes: cfg.MaxRequestBytes,
		allowedTopics:   compiled,
		stopTLSReload:   cancel,
	}, nil
}

func transportCredentials(ctx context.Context, cfg *config.ExternalCodec, logger *slog.Logger) (credentials.TransportCredentials, error) {
	if !cfg.TLS.Enabled {
		return insecure.NewCredentials(), nil
	}

	var hostname string
	if cfg.TLS.CaFilepath != "" && !cfg.TLS.InsecureSkipTLSVerify {
		var err error
		hostname, err = targetHostname(cfg.Target)
		if err != nil {
			return nil, err
		}
	}
	goTLS, err := cfg.TLS.TLSConfigWithReloader(ctx, logger, hostname)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(goTLS), nil
}

func targetHostname(target string) (string, error) {
	// In dns://resolver/host:port the authority names the resolver, not the codec.
	endpoint := target
	if strings.Contains(target, "://") {
		u, err := url.Parse(target)
		if err != nil {
			return "", fmt.Errorf("parse external codec target: %w", err)
		}
		endpoint = resolver.Target{URL: *u}.Endpoint()
	}
	if host, _, err := net.SplitHostPort(endpoint); err == nil {
		if host == "" {
			return "localhost", nil
		}
		return host, nil
	}
	if endpoint == "" || strings.ContainsAny(endpoint, "/?#") {
		return "", fmt.Errorf("cannot determine TLS hostname for external codec target %q", target)
	}
	return endpoint, nil
}

// Close stops certificate refresh and closes the shared gRPC connection.
func (c *Client) Close() error {
	c.stopTLSReload()
	return c.conn.Close()
}

// IsTopicAllowed reports whether the configured allowlist permits probing topic.
func (c *Client) IsTopicAllowed(topic string) bool {
	return len(c.allowedTopics) == 0 || slices.ContainsFunc(c.allowedTopics, func(re *regexp.Regexp) bool {
		return re.MatchString(topic)
	})
}

// Probe returns a request-local session only if the codec supports decoding topic.
func (c *Client) Probe(ctx context.Context, topic string) (*Session, error) {
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.rpc.Probe(reqCtx, &codecv1alpha1.ProbeRequest{Topic: topic})
	if err != nil {
		return nil, err
	}

	if !slices.Contains(resp.GetCapabilities(), codecv1alpha1.Capability_CAPABILITY_DECODE) {
		return nil, nil
	}

	return &Session{
		client:          c,
		topic:           topic,
		maxBatchRecords: max(1, resp.GetMaxBatchRecords()),
	}, nil
}
