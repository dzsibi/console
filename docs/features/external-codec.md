---
title: External Codec
path: /docs/features/external-codec
---

# External Codec (gRPC)

To decode custom Kafka record values, run a gRPC service implementing
[`CodecService`](../../proto/redpanda/api/codec/v1alpha1/codec.proto) and configure Console:

```yaml
serde:
  externalCodec:
    enabled: true
    target: codec:50051
    topicNames:
      - orders.v1
      - /^events-.*/
    tls:
      enabled: true
```

Plain topic names match literally. Wrap regular expressions in slashes. An empty or omitted
`topicNames` allows Console to probe **any non-internal topic** a user browses.
TLS is off by default. Without it, topic names, values, and headers travel in plaintext.
See [console.yaml](../config/console.yaml) for certificate, timeout, and message size settings.

## Decoding

In **Auto** mode, Console calls `Probe` once per search, page, or live stream with only the
topic name. If the call fails or the response omits `CAPABILITY_DECODE`, Console silently
uses the built-in decoders. Explicit value encodings, internal topics, and publishing bypass
the codec.

`Decode` receives non-null values and ordered headers **before JavaScript filtering**.
Keys, offsets, partitions, and timestamps stay in Console. `max_batch_records` limits each
batch; zero defaults to one. Console splits batches to fit `maxRequestBytes` and falls back
for any record that cannot fit on its own.

Return one result per record, in order. JSON must be an object or array; text stays a
string in filters even if it looks like JSON. For individual failures, return `DecodeError`
with gRPC `OK`. Console shows the diagnostic to users, so never include sensitive data.
Invalid JSON and individual failures fall back only for the affected record. A failed RPC,
a result count mismatch, or a missing result variant causes the whole batch to fall back
without retry. Later batches still use the codec.

## Certificate rotation

File-backed TLS credentials refresh for new connections. Failed reloads retain the previous
credentials. Include required intermediate CAs in `caFilepath`. The shared CA reloader adds
certificates to its trust pool; restart Console to stop trusting a removed CA.
