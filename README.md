# JasminEx

**TODO: Add description**

## Installation

If [available in Hex](https://hex.pm/docs/publish), the package can be installed
by adding `jasmin_ex` to your list of dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:jasmin_ex, "~> 0.1.0"}
  ]
end
```

Documentation can be generated with [ExDoc](https://github.com/elixir-lang/ex_doc)
and published on [HexDocs](https://hexdocs.pm). Once published, the docs can
be found at <https://hexdocs.pm/jasmin_ex>.

## State-store integration evidence

The state-store contract uses one ephemeral, authenticated RESP service for
live integration tests. Ordinary tests do not start Docker:

```bash
mix test
mix test --include integration test/jasmin_ex/state_store/integration_test.exs
```

The harness creates a unique Compose project, selects a stable local port for
its run, waits for service health, and removes only that project's resources.
Run a specific pinned compatibility target by setting its image:

```bash
STATE_STORE_TEST_IMAGE='redis:8.0.3-bookworm@sha256:be0a135f1955140436b9114da96dd22fbedb874469400b6ef458cc0d42155de0' \
  mix test --include integration test/jasmin_ex/state_store/integration_test.exs

STATE_STORE_TEST_IMAGE='docker.dragonflydb.io/dragonflydb/dragonfly:v1.30.3@sha256:29d44a25a9e6937672f1c12e28c9f481f3d3c0441001ee56ed274a72f50593b7' \
  mix test --include integration test/jasmin_ex/state_store/integration_test.exs
```

| Backend | Exact image | Evidence semantics |
|---|---|---|
| Valkey | `valkey/valkey:9.1.1@sha256:2f4a4b0a42a72569b40567fae9016dc54aa76736250be28120b5fced8050c0f0` | Blocking reference integration evidence. |
| Redis | `redis:8.0.3-bookworm@sha256:be0a135f1955140436b9114da96dd22fbedb874469400b6ef458cc0d42155de0` | Non-blocking compatibility evidence; CI uploads its result artifact even when the test fails. |
| Dragonfly | `docker.dragonflydb.io/dragonflydb/dragonfly:v1.30.3@sha256:29d44a25a9e6937672f1c12e28c9f481f3d3c0441001ee56ed274a72f50593b7` | Non-blocking compatibility evidence; CI uploads its result artifact even when the test fails. |

These pinned Redis and Dragonfly runs evidence only the tested portable binary
fetch, expiring put, delete, authentication, outage/reconnect, and TTL
scenarios. They do not claim universal compatibility. TLS integration remains
deferred. This change does not add pools, Cluster, Sentinel, provider adapters,
DLR/schema/workflow changes, or non-expiring writes. RabbitMQ messaging uses a
separate compose file and must not start Valkey, Redis, or Dragonfly.

## RabbitMQ messaging operator runbook

Messaging defaults to disabled. Do not claim environment fitness until the
pinned durable/restart harness retains a complete metric baseline.

### Quick path

1. Leave `:messaging` at `enabled: false` until the baseline is complete.
2. Run the pinned RabbitMQ durable/restart harness.
3. Confirm every required metric was retained with that run. A missing metric
   is incomplete validation — never invent t2.micro fitness or thresholds.

### Enable / disable

| Setting | Effect |
|---|---|
| `enabled: false` (default) | No publisher or consumer starts. |
| `enabled: true` plus validated AMQP options | Supervises the shared connection and publisher. |

### Topology names

| Queue | Name |
|---|---|
| Work | `jasmin.work.<connector_id>` |
| Wait | `jasmin.work-retry.<connector_id>.wait` |
| Quarantine | `jasmin.work.<connector_id>.quarantine` |

Safe retries use an explicit retry publish onto the wait queue, a durable
quorum queue with a fixed 5000 ms message TTL. The wait name is
`<work-prefix>-retry.<connector_id>.wait` so it never overlaps a connector
whose id ends in `.wait`. Expired copies dead-letter at-least-once onto
the existing classic work queue. Ordinary publish stays classic for every
connector id, including `foo.wait`, `foo.quarantine`, and `retry.foo`.
Work and quarantine declarations stay classic and are unchanged. Broker
forwarding may duplicate; this is not exactly-once delivery. An absent
work target can keep the expired copy on the wait queue (RabbitMQ total
messages remain 1 while the ready count is 0); a later target recreate
is not proven here as an immediate handoff.

### Quarantine ownership

Operations owns disposition. Retain with no TTL, replay, or automatic purge.

### Envelope v2 (binary-safe queue payload)

Queue encode now writes integer `version` 2. Wire `submit_sm` uses
`short_message_base64` (standard padded canonical Base64). In-memory
`submit_sm.short_message` stays a binary. Non-empty
`submit_sm.optional_parameters` are written as canonical padded
`optional_parameters_base64`; absent or empty optional bytes omit the
wire field so ordinary v2 payloads stay unchanged. Raw v2
`optional_parameters` is rejected. Envelope transport does not validate
SAR/TLV semantics. v2 absent or JSON-null `data_coding` /
`registered_delivery` default to 0. v1 JSON-null and `Envelope.new/1`
`:null` for those fields stay invalid. This is queue serialization only.

A v1 reader rejects v2 with `:unsupported_version` and the worker rejects
without requeue. Application work-queue declarations have no owned
dead-letter exchange. Rejection does **not** automatically quarantine the
message. Consumers that retry or quarantine also produce v2.

#### Quick path

1. Pause ingress and all consumers that read this envelope.
2. Upgrade every reader before any process publishes v2.
3. Resume. Queued v1 remains readable; new work, retries, and quarantine
   evidence are v2.

#### Upgrade and rollback

| Step | Action |
|---|---|
| Upgrade | Pause ingress and consumers, deploy readers first, then resume. |
| Mixed fleet | Do not publish v2 while any v1 reader is still consuming. |
| Rollback | Isolate and drain v2 first. Never convert arbitrary binary back to v1 text. |

#### Checklist

- [ ] Every consumer understands v2 before the first v2 publish.
- [ ] Work and quarantine queues are not assumed to dead-letter rejected v2.
- [ ] Rollback drains v2 instead of downgrading bytes to version-1 strings.

#### Multipart envelopes

Multipart children are written as version 4 with a `segment` map of
`message_id`, `index`, and `count`. Version 3 carried billing data and is
rejected with `:unsupported_version`, so drain version 3 work before upgrading.

### Rollback

1. Disable publish and consume (`enabled: false`).
2. Drain or quarantine in-flight work.
3. Keep queues and the evidence journal.

### Evidence

| Kind | Command | What it proves |
|---|---|---|
| Fake / unit | `mix test` | Contract and adapter logic. Ordinary tests are not broker proof. |
| Integration | `mix test --include integration test/jasmin_ex/messaging/rabbit_mq/integration_test.exs` | Pinned RabbitMQ durable/restart path. |
| CI | GitHub job `rabbitmq-4-3-4` | Pinned durable/restart evidence in a separate job; must not start Valkey, Redis, or Dragonfly. Not an environment fitness claim. |

Required baseline metrics: connector count, rate, payload, backlog, latency,
CPU, memory, alarms, confirms, redeliveries, and recovery. The measurement
helper records those values with the run. Missing metrics remain incomplete
validation and forbid any fitness claim.

## SMPP connector options

Connectors are listed under `config :jasmin_ex, :smpp_connectors`. Next to the host and credentials, three options control how a connector drains its work queue. An invalid value stops the application at startup.

| Option | Value | Default | Meaning |
| --- | --- | --- | --- |
| `submit_window` | integer from 1 to 100 | `10` | Messages that may await their SMSC response at once, over the connector's single SMPP connection. |
| `submit_throughput` | positive number | `nil` (no limit) | Messages per second, evenly spaced. |
| `submit_validity` | positive integer, seconds | `86400` (24 hours) | How long after acceptance a message may still be sent. |

Two connectors that share one SMSC account can keep individual and campaign traffic apart:

```elixir
account = [
  host: ~c"smsc.example",
  port: 2775,
  system_id: "shared-account",
  password: System.fetch_env!("SMPP_PASSWORD"),
  system_type: "",
  bind_as: :transceiver,
  dlr_correlation_group: "shared-account"
]

config :jasmin_ex, :smpp_connectors, [
  account ++
    [connector_id: "individual", submit_window: 10, submit_throughput: 20, submit_validity: 3_600],
  account ++
    [connector_id: "campaign", submit_window: 10, submit_throughput: 30, submit_validity: 86_400]
]
```

- The limits add up. The SMSC sees one account, so here the two connectors together must stay within an account limit of 50 messages per second.
- The same `dlr_correlation_group` lets a delivery receipt that arrives on either connector reach its message.
- A limit applies to one gateway process. When several gateways run the same connector, each applies it on its own, so divide the account limit among them.

With a window above 1, messages are not sent in queue order, and neither are the segments of one long message. Their concatenation headers carry the order, so handsets reassemble them. Use `submit_window: 1` when the order on the wire matters.

### Rate, retries and validity

Duplicates, expired messages and replays of an already answered message do not use up rate.

| SMSC answer or failure | What happens |
| --- | --- |
| `ESME_RTHROTTLED` | Retried until the validity ends. The whole connector also pauses for 1 second, doubling up to 10 seconds while throttling continues, and back to 1 second after 10 seconds without it. |
| `ESME_RMSGQFUL`, or a message certainly not written (disconnected, unbinding) | Retried until the validity ends. |
| `ESME_RSYSERR` | Retried up to `max_attempts`, then rejected. |
| Any other rejection | Final. |
| No answer after the write | Quarantined as unresolved; never resent. |

Retries go through the wait queue. A retry that does not use up attempts raises both `attempt` and `max_attempts` of the envelope, so the number of attempts left stays the same.

Validity is counted from acceptance and uses the value of the connector chosen for the message, so changing the option affects messages accepted afterwards. An expired message is never sent, neither first nor on a retry. It is quarantined, and its DLR callback reports `FAILED` with reason `VALIDITY_EXPIRED`.

### Upgrading

Earlier versions wrote a 60 second expiry into every message and only consulted it before a retry. It is now enforced on the first attempt too, so drain the connector work and wait queues before upgrading: a message still queued after that minute would be reported as `VALIDITY_EXPIRED` instead of being sent. Do not run old and new gateways on the same queues, because only the new ones create journal records atomically.

## HTTP send encoding

`POST /send` encodes or validates the short message **before** routing, DLR
registration, or queue publish. Invalid payloads never register a DLR or enqueue.

Supported HTTP `coding` values are `0`, `1`, `2`, `3`, and `8`:

| coding | Scheme | Text | `hex-content` |
|---|---|---|---|
| 0 | GSM 03.38 unpacked | Default alphabet plus `0x1B` escapes | Structural GSM decode only |
| 1 | IA5 ASCII | Strict 7-bit ASCII | Structural ASCII decode only |
| 2 | Octet | Raw bytes, including NUL and high bytes | Original bytes, no transform |
| 3 | Latin-1 | ISO-8859-1 conversion | Structural Latin-1 decode only |
| 8 | UCS2 | UTF-16BE, including valid supplementary-plane pairs | Structural UTF-16BE decode only |

Text is encoded **once** with `Coding.encode_short_message/2`. Hex is
decoded once with `Base.decode16/2`; `Coding.decode_short_message/2` is
structural validation only and never re-encodes or transcodes. The
original `content` (UTF-8 text, or hex-decoded bytes) is what
`Filter.Content` sees. The submit envelope carries a separate encoded
wire field.

The 254-octet bound is the SMPP `submit_sm` `sm_length` u8 PDU limit, not
cellular SMS capacity. This change does not segment messages. Local
FakeQueue plus FakeSMSC tests prove Router -> production -> envelope v2 ->
Client wire bytes; they are not broker evidence.

Typed HTTP 400 bodies keep the existing `error:<reason>\n` contract:

| Reason | When |
|---|---|
| `missing_content` | Neither `content` nor `hex-content` is present |
| `malformed_hex` | `hex-content` is not valid hex |
| `invalid_coding` | `coding` is not 0, 1, 2, 3, or 8 |
| `invalid_content` | Text cannot be represented, or hex bytes fail the coding's structure |
| `message_too_long` | Encoded wire octets exceed 254 |

### Authentication cost

Passwords are stored with a hash that is slow on purpose, about 60 ms of CPU per check. After a correct password, the gateway remembers for 5 minutes, in memory only, a keyed fingerprint of it, so the following requests skip the slow hash. A changed password, a disabled user and a disabled group take effect on the next request. Simultaneous requests with the same user and password share one check. A wrong password is never remembered, so repeating it costs the full check again.

### Idempotent submission

`POST /send` accepts an optional `Idempotency-Key` request header, so a client can retry without sending the same SMS twice. Without the header nothing changes.

A key is one header of 1 to 255 visible ASCII bytes (`0x21` to `0x7E`). Keys are scoped per user, and only a SHA-256 digest is stored. The body that must match is `to`, `from`, the encoded message bytes, the coding and the DLR options; only a fingerprint of it is stored.

| Situation | Response |
| --- | --- |
| New key | `200` with the message id |
| Same key, message already queued | `200` with the same id; nothing is published again |
| Same key, different body | `422 error:idempotency_key_reused` |
| Same key, first request still running | `409 error:idempotency_in_progress`; retry later |
| Interrupted submission older than one hour | `409 error:idempotency_unresolved`; nothing is published |
| Invalid header | `400 error:invalid_idempotency_key` |
| The idempotency store or settlement journal cannot answer before publishing | `503 error:idempotency_unavailable`; nothing is published |

Retry guidance:

- After a `503`, a lost response or a timeout, retry with the same key and body. Validation, routing and single-message broker rejections release the key, so the retry starts fresh. An interrupted submission (gateway stop, unconfirmed publish, partially published multipart) is resumed within one hour with the same message id.
- Do not retry a `409 error:idempotency_unresolved` automatically: check what was delivered, then decide whether to send again with a new key.

Records are kept for `idempotency_ttl_s` seconds from the first request (HTTP API configuration, integer of at least `7200`, default `86400`). This is not exactly-once handset delivery; the limits are listed under [Partial publication](docs/http-long-messages.md#partial-publication).

## Users and groups

Groups are optional. Omit `group` when creating a user that stands on its own
and route it with a user filter. Use a group to disable, delete, or route
several users together: disabling a group blocks its users, and deleting it
deletes them. Passing `group: nil` explicitly is rejected with
`:unknown_group`, so a failed lookup never creates an ungrouped user.

`put_user` replaces the whole user. Pass `group` again when updating a grouped
user, for example to change its secret; omitting it removes the user from the
group, including from a disabled one.

## Billing

The gateway does not charge for messages: there are no balances, rates, or
quotas, and accepting a message does not write routing state.

The previous billing implementation is preserved in git under the tag
`archive/billing-v1` (`git show archive/billing-v1:lib/jasmin_ex/billing/bill.ex`).
Use it as a reference rather than restoring it as is: it rewrote the full
routing snapshot for every message and never pruned settled records.

`JasminEx.MtSubmitPipeline` keeps an optional `:bill` stage that runs after
routing and before the message is prepared and queued; returning
`{:error, reason}` stops the submission. It is not wired today. To add billing
again, return the stage from `MtSubmitPipeline.Production.stages/1` and map its
`{:bill, reason}` errors to HTTP statuses in `JasminEx.HttpApi.Response`.
