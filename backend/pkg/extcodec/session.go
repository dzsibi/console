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
	"fmt"
	"iter"
	"log/slog"
	"strings"
	"unicode"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	codecv1alpha1 "github.com/redpanda-data/console/backend/pkg/protogen/redpanda/api/codec/v1alpha1"
)

const (
	decodeRequestRecordsFieldNum = 2
	maxDiagnosticMessageRunes    = 256
)

// OutcomeKind classifies the external codec outcome for a single Kafka record.
type OutcomeKind int

const (
	// OutcomeNone indicates the external codec was not invoked for this record.
	OutcomeNone OutcomeKind = iota
	// OutcomeJSON indicates the external codec returned a JSON payload.
	OutcomeJSON
	// OutcomeText indicates the external codec returned a literal text payload.
	OutcomeText
	// OutcomeError indicates the external codec failed or declined to decode this record.
	OutcomeError
)

// RecordOutcome holds the external codec result for one Kafka record.
type RecordOutcome struct {
	Kind       OutcomeKind
	Payload    string
	Diagnostic string
}

// Session holds the negotiated settings shared by all workers of one request.
type Session struct {
	client          *Client
	topic           string
	maxBatchRecords uint32
}

// Records pairs each record with its decode result in input order. A nil session passes records through.
func (s *Session) Records(ctx context.Context, jobs <-chan *kgo.Record) iter.Seq2[*kgo.Record, *RecordOutcome] {
	return func(yield func(*kgo.Record, *RecordOutcome) bool) {
		for record := range jobs {
			if s == nil || record.Value == nil || record.Attrs.IsControl() {
				if !yield(record, nil) {
					return
				}
				continue
			}

			batch := s.readBatch(record, jobs)
			for len(batch) > 0 {
				outcomes := s.decodeBatch(ctx, batch)
				for i := range outcomes {
					if ctx.Err() != nil || !yield(batch[i], &outcomes[i]) {
						return
					}
				}
				batch = batch[len(outcomes):]
			}
		}
	}
}

// Never wait to fill a batch: a live tail may have only one record.
func (s *Session) readBatch(first *kgo.Record, jobs <-chan *kgo.Record) []*kgo.Record {
	batch := []*kgo.Record{first}
	for range cap(jobs) {
		if uint32(len(batch)) >= s.maxBatchRecords {
			break
		}
		select {
		case next, ok := <-jobs:
			if !ok {
				return batch
			}
			batch = append(batch, next)
		default:
			return batch
		}
	}
	return batch
}

// Return the prefix that fits one RPC so workers don't buffer multiple expanded responses.
func (s *Session) decodeBatch(ctx context.Context, records []*kgo.Record) []RecordOutcome {
	outcomes := make([]RecordOutcome, len(records))
	req := &codecv1alpha1.DecodeRequest{Topic: s.topic}
	remaining := s.client.maxRequestBytes - proto.Size(req)
	var indices []int

	for i, rec := range records {
		if rec.Value == nil || rec.Attrs.IsControl() {
			continue
		}

		protoRec := recordToProto(rec)
		entrySize := protowire.SizeTag(decodeRequestRecordsFieldNum) + protowire.SizeBytes(proto.Size(protoRec))
		if entrySize > remaining {
			if len(req.Records) > 0 {
				outcomes = outcomes[:i]
				break
			}
			outcomes[i] = RecordOutcome{Kind: OutcomeError, Diagnostic: "record exceeds external codec max request size"}
			continue
		}

		req.Records = append(req.Records, protoRec)
		indices = append(indices, i)
		remaining -= entrySize
	}

	if len(req.Records) > 0 && ctx.Err() == nil {
		s.decode(ctx, req, indices, outcomes)
	}
	return outcomes
}

func (s *Session) decode(
	ctx context.Context,
	req *codecv1alpha1.DecodeRequest,
	indices []int,
	outcomes []RecordOutcome,
) {
	fallback := func(diagnostic string) {
		for _, idx := range indices {
			outcomes[idx] = RecordOutcome{Kind: OutcomeError, Diagnostic: diagnostic}
		}
	}

	reqCtx, cancel := context.WithTimeout(ctx, s.client.timeout)
	defer cancel()

	resp, err := s.client.rpc.Decode(reqCtx, req)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		code := status.Code(err)
		s.client.logger.DebugContext(ctx, "external codec decode request failed",
			slog.String("topic", s.topic),
			slog.String("grpc_code", code.String()),
			slog.Int("batch_size", len(req.Records)),
		)
		fallback(fmt.Sprintf("external codec request failed (%s)", code))
		return
	}

	results := resp.GetResults()
	if len(results) != len(req.Records) {
		s.client.logger.DebugContext(ctx, "external codec returned mismatched result count",
			slog.String("topic", s.topic),
			slog.Int("expected", len(req.Records)),
			slog.Int("got", len(results)),
		)
		fallback("external codec returned unexpected result count")
		return
	}

	for j, res := range results {
		outcome := mapDecodeResult(res)
		if outcome.Kind == OutcomeNone {
			fallback("external codec returned empty decode result")
			return
		}
		outcomes[indices[j]] = outcome
	}
}

func recordToProto(rec *kgo.Record) *codecv1alpha1.Record {
	headers := make([]*codecv1alpha1.Header, len(rec.Headers))
	for i, h := range rec.Headers {
		headers[i] = &codecv1alpha1.Header{Key: h.Key, Value: h.Value}
	}
	return &codecv1alpha1.Record{Value: rec.Value, Headers: headers}
}

func mapDecodeResult(res *codecv1alpha1.DecodeResult) RecordOutcome {
	switch r := res.GetResult().(type) {
	case *codecv1alpha1.DecodeResult_Json:
		return RecordOutcome{Kind: OutcomeJSON, Payload: r.Json}
	case *codecv1alpha1.DecodeResult_Text:
		return RecordOutcome{Kind: OutcomeText, Payload: r.Text}
	case *codecv1alpha1.DecodeResult_Error:
		return RecordOutcome{Kind: OutcomeError, Diagnostic: formatDecodeError(r.Error)}
	default:
		return RecordOutcome{}
	}
}

func formatDecodeError(decodeErr *codecv1alpha1.DecodeError) string {
	code := int32(decodeErr.GetCode())
	codeLabel, ok := codecv1alpha1.DecodeError_Code_name[code]
	if !ok {
		codeLabel = fmt.Sprintf("UNKNOWN_CODE(%d)", code)
	}
	msg := sanitizeDiagnosticMessage(decodeErr.GetMessage())
	if msg == "" {
		return fmt.Sprintf("external codec error (%s)", codeLabel)
	}
	return fmt.Sprintf("external codec error (%s): %s", codeLabel, msg)
}

func sanitizeDiagnosticMessage(raw string) string {
	var b strings.Builder
	b.Grow(min(len(raw), maxDiagnosticMessageRunes))

	runes := 0
	prevSpace := true

	for _, r := range raw {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			if prevSpace {
				continue
			}
			r = ' '
			prevSpace = true
		} else {
			prevSpace = false
		}

		if runes >= maxDiagnosticMessageRunes {
			return strings.TrimSpace(b.String()) + "..."
		}
		b.WriteRune(r)
		runes++
	}

	return strings.TrimSpace(b.String())
}
