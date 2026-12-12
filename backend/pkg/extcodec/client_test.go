// Copyright 2026 Redpanda Data, Inc.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.md
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0

package extcodec

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	codecv1alpha1 "github.com/redpanda-data/console/backend/pkg/protogen/redpanda/api/codec/v1alpha1"
)

type batchCodec struct {
	codecv1alpha1.CodecServiceClient
	requests []*codecv1alpha1.DecodeRequest
}

func (c *batchCodec) Decode(_ context.Context, req *codecv1alpha1.DecodeRequest, _ ...grpc.CallOption) (*codecv1alpha1.DecodeResponse, error) {
	c.requests = append(c.requests, req)
	if len(c.requests) == 1 {
		return nil, status.Error(codes.Unavailable, "internal details")
	}
	return &codecv1alpha1.DecodeResponse{Results: []*codecv1alpha1.DecodeResult{
		{Result: &codecv1alpha1.DecodeResult_Text{Text: string(req.GetRecords()[0].GetValue())}},
	}}, nil
}

func TestSessionBatchLimitsAndFallback(t *testing.T) {
	rpc := &batchCodec{}
	client := &Client{rpc: rpc, logger: slog.New(slog.DiscardHandler), timeout: time.Second, maxRequestBytes: 32}
	session := &Session{client: client, topic: "orders", maxBatchRecords: 2}
	jobs := make(chan *kgo.Record, 6)
	for _, value := range []string{"a", "b", "c", "01234567890123456789", strings.Repeat("x", 32), "d"} {
		jobs <- &kgo.Record{Value: []byte(value)}
	}
	close(jobs)

	var results []RecordOutcome
	for _, result := range session.Records(t.Context(), jobs) {
		results = append(results, *result)
	}
	require.Len(t, results, 6)
	require.Len(t, rpc.requests, 4)
	assert.Len(t, rpc.requests[0].GetRecords(), 2)
	for _, req := range rpc.requests {
		assert.LessOrEqual(t, proto.Size(req), client.maxRequestBytes)
	}
	for _, result := range results[:2] {
		assert.Equal(t, OutcomeError, result.Kind)
		assert.Contains(t, result.Diagnostic, "Unavailable")
		assert.NotContains(t, result.Diagnostic, "internal details")
	}
	assert.Equal(t, "c", results[2].Payload)
	assert.Equal(t, "01234567890123456789", results[3].Payload)
	assert.Equal(t, OutcomeError, results[4].Kind)
	assert.Equal(t, "d", results[5].Payload)
}
