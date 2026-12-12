// Copyright 2026 Redpanda Data, Inc.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.md
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0

package console

import (
	"context"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/redpanda-data/console/backend/pkg/config"
	"github.com/redpanda-data/console/backend/pkg/factory/kafka"
	codecv1alpha1 "github.com/redpanda-data/console/backend/pkg/protogen/redpanda/api/codec/v1alpha1"
	"github.com/redpanda-data/console/backend/pkg/serde"
)

type testCodecServer struct {
	codecv1alpha1.UnimplementedCodecServiceServer
	probes  atomic.Int32
	records atomic.Int32
}

func (s *testCodecServer) Probe(_ context.Context, req *codecv1alpha1.ProbeRequest) (*codecv1alpha1.ProbeResponse, error) {
	s.probes.Add(1)
	if req.GetTopic() != "orders.v1" {
		return &codecv1alpha1.ProbeResponse{}, nil
	}
	return &codecv1alpha1.ProbeResponse{
		Capabilities:    []codecv1alpha1.Capability{codecv1alpha1.Capability_CAPABILITY_DECODE},
		MaxBatchRecords: 10,
	}, nil
}

func (s *testCodecServer) Decode(_ context.Context, req *codecv1alpha1.DecodeRequest) (*codecv1alpha1.DecodeResponse, error) {
	resp := &codecv1alpha1.DecodeResponse{}
	for _, record := range req.GetRecords() {
		s.records.Add(1)
		result := &codecv1alpha1.DecodeResult{}
		switch string(record.GetValue()) {
		case "custom":
			result.Result = &codecv1alpha1.DecodeResult_Json{Json: `{"id":42}`}
		case "text":
			result.Result = &codecv1alpha1.DecodeResult_Text{Text: "decoded"}
		default:
			result.Result = &codecv1alpha1.DecodeResult_Error{Error: &codecv1alpha1.DecodeError{
				Code: codecv1alpha1.DecodeError_CODE_MALFORMED_PAYLOAD, Message: "bad\nframe",
			}}
		}
		resp.Results = append(resp.Results, result)
	}
	return resp, nil
}

func TestListMessagesExternalCodec(t *testing.T) {
	const topic = "orders.v1"
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic, "ordersXv1", "events"))
	require.NoError(t, err)
	t.Cleanup(cluster.Close)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	codec := &testCodecServer{}
	server := grpc.NewServer()
	codecv1alpha1.RegisterCodecServiceServer(server, codec)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	var cfg config.Config
	cfg.SetDefaults()
	cfg.Kafka.Brokers = cluster.ListenAddrs()
	cfg.Serde.ExternalCodec.Enabled = true
	cfg.Serde.ExternalCodec.Target = listener.Addr().String()
	cfg.Serde.ExternalCodec.TopicNames = []string{topic, "/^events$/"}
	logger := slog.New(slog.DiscardHandler)
	factory := kafka.NewCachedClientProvider(&cfg, logger, prometheus.NewRegistry())
	svc, err := NewService(&cfg, logger, factory, nil, nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(svc.Stop)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cl, _, err := factory.GetKafkaClient(ctx)
	require.NoError(t, err)
	t.Cleanup(cl.Close)
	require.NoError(t, cl.ProduceSync(ctx,
		&kgo.Record{Topic: topic, Key: []byte("key"), Value: []byte("custom")},
		&kgo.Record{Topic: topic, Value: nil},
		&kgo.Record{Topic: topic, Value: []byte("fallback")},
		&kgo.Record{Topic: topic, Value: []byte("text")},
		&kgo.Record{Topic: "ordersXv1", Value: []byte("custom")},
		&kgo.Record{Topic: "events", Value: []byte("custom")},
	).FirstErr())

	list := func(t *testing.T, req ListMessageRequest) []*TopicMessage {
		t.Helper()
		var messages []*TopicMessage
		progress := NewMockIListMessagesProgress(gomock.NewController(t))
		progress.EXPECT().OnPhase(gomock.Any()).AnyTimes()
		progress.EXPECT().OnMessageConsumed(gomock.Any()).AnyTimes()
		progress.EXPECT().OnMessage(gomock.Any()).Do(func(m *TopicMessage) {
			messages = append(messages, m)
		}).AnyTimes()
		progress.EXPECT().OnComplete(gomock.Any(), false, gomock.Any())
		require.NoError(t, svc.ListMessages(ctx, req, progress))
		return messages
	}

	req := ListMessageRequest{TopicName: topic, StartOffset: StartOffsetOldest, MessageCount: 3, IncludeRawPayload: true}
	messages := list(t, req)
	require.Len(t, messages, 3)
	assert.Equal(t, int32(1), codec.probes.Load())
	assert.Equal(t, int32(2), codec.records.Load(), "skip the tombstone and records beyond the requested limit")
	assert.Equal(t, "key", string(messages[0].Key.NormalizedPayload))
	assert.Equal(t, "custom", string(messages[0].Value.OriginalPayload))
	assert.Equal(t, `{"id":42}`, string(messages[0].Value.NormalizedPayload))
	assert.True(t, messages[1].Value.IsPayloadNull)
	assert.Equal(t, "fallback", string(messages[2].Value.NormalizedPayload))
	require.Len(t, messages[2].Value.Troubleshooting, 1)
	assert.Equal(t, "externalCodec", messages[2].Value.Troubleshooting[0].SerdeName)
	assert.Contains(t, messages[2].Value.Troubleshooting[0].Message, "bad frame")

	req.FilterInterpreterCode = `return value === "decoded" || (value && value.id === 42);`
	require.Len(t, list(t, req), 2)
	assert.Equal(t, int32(2), codec.probes.Load())

	for _, tc := range []struct {
		name     string
		encoding serde.PayloadEncoding
		probes   int32
	}{
		{topic, serde.PayloadEncodingText, 0},
		{"ordersXv1", "", 0},
		{"events", "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := codec.probes.Load()
			got := list(t, ListMessageRequest{TopicName: tc.name, MessageCount: 1, ValueDeserializer: tc.encoding})
			require.Len(t, got, 1)
			assert.Equal(t, "custom", string(got[0].Value.NormalizedPayload))
			assert.Empty(t, got[0].Value.Troubleshooting)
			assert.Equal(t, tc.probes, codec.probes.Load()-before)
		})
	}
}
