# Pure SMS segment planning

`JasminEx.MtSubmitPipeline.Segmentation.plan/3` plans already-encoded SMS bytes without transport, randomness, or queue side effects. HTTP `/send` activates multipart only when the encoded payload exceeds 254 octets. Payloads at or below 254 octets retain the legacy single-message path, including DLR handling and its existing envelope bytes. This compatibility boundary does not promise that one over-the-air SMS can carry 254 octets.

When the HTTP API is configured, the server-only `concat` setting accepts `:udh` (default) or `:sar`, `max_segments` accepts an integer from `1` to `5` (default `5`), and `concat_reference_ttl_s` accepts a positive integer lease lifetime in seconds (default `3600`). These values are validated while assembling the HTTP runtime and passed to its pipeline options. `/send` accepts none of these settings, no multipart reference, and no other client override. A payload requiring more than the configured maximum fails before queue publication.

## HTTP multipart activation

For multipart requests, the HTTP runtime plans the encoded payload, allocates a durable reference lease for the destination `to`, creates version 4 child envelopes, and publishes them in order with `JasminEx.MtSubmitPipeline.SegmentDispatch`, stopping at the first failure. A successful HTTP response means every child queue publication confirmed; it does **not** mean the SMSC or handset accepted or delivered the message.

UDH children prepend the six-octet `<<5, 0, 3, reference, count, index>>` header and set UDHI (`esm_class: 0x40`). SAR children leave the encoded payload untouched and carry a complete SAR TLV trio; the shared effective reference remains `1..255` (preserving Jasmin T5 parity) and is encoded in SAR's 16-bit reference field.

## Durable multipart reference allocation

`JasminEx.MtSubmitPipeline.ConcatReference` replaces the in-memory counter with a destination-scoped, lease-backed allocator stored in Valkey (`JasminEx.MtSubmitPipeline.ConcatReference.Redix`), with an in-memory adapter (`JasminEx.MtSubmitPipeline.ConcatReference.Memory`) reserved for unit tests.

| Concern | Contract |
| --- | --- |
| Collision domain | Destination address `to`, `1..255` per destination (shared across UDH and SAR). Independent of `from` and `connector_id` to protect against SMSC sender-ID rewriting and multi-connector routing to the same handset. |
| Durability & atomicity | One namespaced Valkey hash per destination (`concat_ref:v1:<to>`) storing `cursor` and active `<ref> -> <expires_at_ms>:<owner_id>` leases. Allocation and owner-checked release run as atomic single-key Lua scripts with non-shrinking `PEXPIRE`. No Elixir RAM fallback is used during Valkey outages. |
| Lease lifetime & rotation | Configurable `concat_reference_ttl_s` (default `3600` = 1 hour). A rotating cursor skips active and malformed entries and reuses expired slots only at or after `expires_at_ms`. |
| Early release criterion | Owner-checked atomic release runs **only** on confirmed pre-publish failures (DLR registration or envelope errors before the first segment is published). Once segment publication starts (queued, `:non_ok`, or `:uncertain`), the lease stays held until TTL expiry. Decoupled from DLR callbacks. |
| Fail-closed errors | All 255 references active for `to` → `:concat_reference_exhausted` (`HTTP 429`). Valkey unreachable, timed out, ambiguous, or malformed → `:concat_reference_unavailable` (`HTTP 503`). |

### Boundaries and non-guarantees

- **Valkey durability**: Process-restart recovery across Valkey restarts requires Valkey persistence (AOF/RDB) configured on the Valkey deployment; a volatile Valkey instance loses active leases if Valkey itself restarts.
- **No network or handset delivery guarantee**: SMSC acceptance (`submit_sm_resp`) does not prove handset receipt or reassembly, and carriers may hold queued segments longer than `concat_reference_ttl_s` (or emit premature `DELIVRD` receipts). The TTL is an explicit, configurable risk-bounding window rather than an exactly-once or handset-delivery guarantee.
- **Unresolved operational choices**: Tuning `concat_reference_ttl_s` beyond 1 hour (e.g., toward 24-hour SMSC validity periods) trades longer per-destination slot occupancy against offline-handset protection and remains operator-configured.

Multipart requests with enabled DLR are accepted and aggregated under the
[unified JSON DLR contract](dlr-handling.md#unified-dlr-contract). Each child
segment sets `registered_delivery: 1`, and the lookup worker aggregates
acceptance (`level: 1`) and delivery (`level: 2`) callbacks across all segments
under the parent message gateway id.

## Partial publication

Every child envelope is validated before the first publish, so an invalid plan queues nothing. Publishing is sequential and stops at the first failure: `{:error, :non_ok}` is a definitive broker rejection, and any other result, exception, or exit is `:uncertain`. Segments queued before the failure are not withdrawn and may still reach the handset. Without an `Idempotency-Key` there is no record of which segments were queued if the gateway stops in the middle of a request, and a retry creates a new message.

With an `Idempotency-Key` (see the README HTTP section) the gateway stores the message id, connector, concatenation mode and reference before the first publish. A retry with the same key and body, within one hour of the first request, publishes the same message: same message id, segment ids, connector and reference, even if routes or settings changed. Segments that already have a settlement journal record are skipped, and a connector worker that receives a second copy of a segment drops it without reporting any outcome. Existing DLR state is not reset and no second callback is produced. A retry that arrives while the first request still holds its 30-second lease answers `409 error:idempotency_in_progress`; after the one-hour window it answers `409 error:idempotency_unresolved` and publishes nothing.

Connector workers keep their own protection in the StateStore settlement journal: known SMSC responses are persisted before the broker ACK, so a redelivery never submits the same segment twice, and unknown outcomes are quarantined instead of resent. Journal records are kept for at least two hours, whatever the DLR windows and message expiry are.

The limits of this protection:

- It is not exactly-once delivery to the handset.
- An SMSC response that times out after the write stays unresolved and is never resent.
- A resumed copy that waits in a queue for more than two hours after its first copy was sent could be sent again.
- Workers and gateways that share a connector queue create the journal record atomically, so they never send the same segment and attempt twice. This relies on the journal record still being there, and on one StateStore shared by all of them.
- The resumed publish reuses the stored concatenation reference. If `concat_reference_ttl_s` is shorter than the one-hour resume window, that reference may meanwhile be leased to another message for the same destination.

## API

```elixir
alias JasminEx.MtSubmitPipeline.Segmentation
{:ok, plan} = Segmentation.plan(:binary.copy("a", 161), 0, reference: 42)
# plan.count == 2; plan.segments are ordered, one-based segment maps
```

Options are `concat: :udh | :sar` (default `:udh`), `max_segments: 1..255` (default `5`), and `reference:` (required for multipart). The caller owns reference allocation and collision avoidance. UDH references are `0..255`; SAR references are `0..65535`. Single messages preserve their exact payload, `esm_class: 0`, and omit all concatenation fields, including when SAR is selected. Empty valid payloads produce one unchanged segment.

Every result segment contains `index`, `count`, `short_message`, and `esm_class`. Multipart UDH prepends `<<5, 0, 3, reference, count, index>>` to `short_message` and sets `esm_class: 0x40`. Multipart SAR leaves payload bytes unprefixed and `esm_class: 0`, adding `sar_msg_ref_num`, `sar_total_segments`, and `sar_segment_seqnum`. These are planning fields, not evidence of TLV serialization support.

## Coding and capacity

| Numeric coding | Unit | Single | UDH multipart | SAR multipart |
| --- | --- | ---: | ---: | ---: |
| `0` GSM 03.38 | Unpacked septets (one encoded octet each) | 160 | 153 | 152 |
| `2` raw binary / `3` Latin-1 | Octets | 140 | 134 | 133 |
| `8` UTF-16BE | Octets, complete codepoints | 140 | 134 | 132 |

These are SMS capacities, **not the 254-octet SMPP `short_message` ceiling**. GSM requires a provider accepting the project's unpacked GSM convention and correctly packing septets, including UDH alignment. Extension characters consume two septets; ESC pairs never split. UTF-16BE supplementary characters consume four octets; valid surrogate pairs never split. A segment can therefore leave unused capacity.

UDH uses the six-octet eight-bit-reference concatenation header. SAR conservatively reserves seven handset UDH octets for a sixteen-bit reference: `140 - 7 = 133` binary octets, `floor((1120 - 56) / 7) = 152` GSM septets, or 132 complete UTF-16 octets. SAR TLVs do not enlarge handset capacity. Provider integration must confirm SMSC concatenation handling and any additional header overhead before activation; this planner assumes no other user-data headers. The handset header layouts are defined in 3GPP TS 23.040, concatenated short-message information elements (`0x00` and `0x08`); see the [header layout summary](https://en.wikipedia.org/wiki/Concatenated_SMS#Sending_a_concatenated_SMS_using_a_User_Data_Header).

The encoding contract comes from `lib/jasmin_ex/smpp/pdu/coding.ex`: GSM is unpacked, Latin-1 is single-octet, binary is unchanged, and coding `8` accepts strict UTF-16BE including surrogate pairs. ASCII coding `1` and the codec's other raw-pass-through codings return `{:error, :unsupported_coding}` because their handset alphabet/packing semantics are not established here. Numeric codings only are accepted; no text is re-encoded.

## Rejection and boundaries

Malformed GSM or UTF-16BE returns `{:error, :invalid_payload}`, even for single messages. Invalid, duplicate, or unknown options return `{:error, :invalid_options}`; invalid references return `{:error, :invalid_reference}`. Overflow returns `{:error, {:too_many_segments, actual_count, max_segments}}`; bytes are never truncated and no partial plan is returned. Limits count actual safe segments, not an estimate from character length.

This API does not activate HTTP segmentation, serialize SAR TLVs, update envelopes, dispatch queues, implement retries, or aggregate multipart delivery receipts. Those integration boundaries require separate work.
