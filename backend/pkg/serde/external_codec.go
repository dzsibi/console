// Copyright 2026 Redpanda Data, Inc.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.md
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0

package serde

import "github.com/redpanda-data/console/backend/pkg/extcodec"

func externalValue(ext *extcodec.RecordOutcome, payload []byte, payloadType PayloadType, specific bool) (*RecordPayload, *TroubleshootingReport) {
	if ext == nil || payloadType != PayloadTypeValue || specific || payload == nil {
		return nil, nil
	}
	var diagnostic string
	switch ext.Kind {
	case extcodec.OutcomeJSON:
		raw := []byte(ext.Payload)
		obj, err := jsonDeserializePayload(raw)
		if err != nil {
			diagnostic = "external codec returned invalid JSON payload"
			break
		}
		return &RecordPayload{
			ExternallyDecoded:   true,
			NormalizedPayload:   raw,
			DeserializedPayload: obj,
			Encoding:            PayloadEncodingJSON,
		}, nil
	case extcodec.OutcomeText:
		return &RecordPayload{
			ExternallyDecoded:   true,
			NormalizedPayload:   []byte(ext.Payload),
			DeserializedPayload: ext.Payload,
			Encoding:            PayloadEncodingText,
		}, nil
	case extcodec.OutcomeNone:
		return nil, nil
	case extcodec.OutcomeError:
		diagnostic = ext.Diagnostic
	}
	return nil, &TroubleshootingReport{SerdeName: "externalCodec", Message: diagnostic}
}
