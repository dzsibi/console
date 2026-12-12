/**
 * Copyright 2026 Redpanda Data, Inc.
 *
 * Use of this software is governed by the Business Source License
 * included in the file https://github.com/redpanda-data/redpanda/blob/dev/licenses/bsl.md
 *
 * As of the Change Date specified in that file, in accordance with
 * the Business Source License, use of this software will be governed
 * by the Apache License, Version 2.0
 */

import { Tooltip, TooltipContent, TooltipTrigger } from 'components/redpanda-ui/components/tooltip';
import { AlertTriangleIcon } from 'lucide-react';
import type { ReactNode } from 'react';
import type { Payload } from 'state/rest-interfaces';

export const CODEC_FALLBACK_LABEL = 'External decoder failed. Using built-in decoding.';

export const getCodecFallback = (payload: Payload) =>
  payload.troubleshootReport?.find((entry) => entry.serdeName === 'externalCodec');

export const CodecFallbackPreview = ({ children, message }: { children: ReactNode; message: string }) => {
  const warning = message ? `${CODEC_FALLBACK_LABEL} ${message}` : CODEC_FALLBACK_LABEL;
  return (
    <div className="flex min-w-0 items-center gap-2">
      <Tooltip>
        <TooltipTrigger render={<span aria-label={warning} className="shrink-0 text-warning" role="img" />}>
          <AlertTriangleIcon aria-hidden="true" className="size-4" />
        </TooltipTrigger>
        <TooltipContent className="max-w-sm wrap-anywhere">{warning}</TooltipContent>
      </Tooltip>
      {children}
    </div>
  );
};
