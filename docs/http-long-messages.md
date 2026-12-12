# Pure SMS segment planning

`JasminEx.MtSubmitPipeline.Segmentation.plan/3` plans already-encoded SMS bytes without transport, randomness, billing, or queue side effects. HTTP `/send` activates multipart only when the encoded payload exceeds 254 octets. Payloads at or below 254 octets retain the legacy single-message path, including DLR handling and its existing envelope bytes. This compatibility boundary does not promise that one over-the-air SMS can carry 254 octets.

When the HTTP API is configured, the server-only `concat` setting accepts `:udh` (default) or `:sar`, `max_segments` accepts an integer from `1` to `5` (default `5`), and `concat_reference_ttl_s` accepts a positive integer lease lifetime in seconds (default `3600`). These values are validated while assembling the HTTP runtime and passed to its pipeline options. `/send` accepts none of these settings, no multipart reference, and no other client override. A payload requiring more than the configured maximum fails before billing or queue publication.

## HTTP multipart activation

For multipart requests, the HTTP runtime plans the encoded payload, allocates a durable reference lease for the destination `to`, creates v3 child envelopes, and uses the durable segment-dispatch driver for atomic admission, sequential broker publication, and stop-first compensation. A successful HTTP response means every child queue publication confirmed; it does **not** mean the SMSC or handset accepted or delivered the message.

UDH children prepend the six-octet `<<5, 0, 3, reference, count, index>>` header and set UDHI (`esm_class: 0x40`). SAR children leave the encoded payload untouched and carry a complete SAR TLV trio; the shared effective reference remains `1..255` (preserving Jasmin T5 parity) and is encoded in SAR's 16-bit reference field.

## Durable multipart reference allocation

`JasminEx.MtSubmitPipeline.ConcatReference` replaces the in-memory counter with a destination-scoped, lease-backed allocator stored in Valkey (`JasminEx.MtSubmitPipeline.ConcatReference.Redix`), with an in-memory adapter (`JasminEx.MtSubmitPipeline.ConcatReference.Memory`) reserved for unit tests.

| Concern | Contract |
| --- | --- |
| Collision domain | Destination address `to`, `1..255` per destination (shared across UDH and SAR). Independent of `from` and `connector_id` to protect against SMSC sender-ID rewriting and multi-connector routing to the same handset. |
| Durability & atomicity | One namespaced Valkey hash per destination (`concat_ref:v1:<to>`) storing `cursor` and active `<ref> -> <expires_at_ms>:<owner_id>` leases. Allocation and owner-checked release run as atomic single-key Lua scripts with non-shrinking `PEXPIRE`. No Elixir RAM fallback is used during Valkey outages. |
| Lease lifetime & rotation | Configurable `concat_reference_ttl_s` (default `3600` = 1 hour). A rotating cursor skips active and malformed entries and reuses expired slots only at or after `expires_at_ms`. |
| Early release criterion | Owner-checked atomic release runs **only** on confirmed pre-publish failures (billing/admission/DLR registration/envelope errors before `publish_all` starts) or duplicate `bill_id` responses. Once segment publication starts (queued, `:non_ok`, `:uncertain`, or mid-publish router failure), the lease stays held until TTL expiry. Decoupled from DLR callbacks. |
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

`JasminEx.Billing.Bill.new/1` optionally accepts `segment_count` as an integer `1..255`. Omit it to keep the existing single-segment bill. `rate_minor` is still the per-segment unit price; the constructed bill stores `unit * N` as total `rate_minor` and `N` as `quota_debit`. Rounding splits the unit rate first, then multiplies precharge and remainder by `N`. Explicit `nil` or any other invalid count returns `{:error, :invalid_segment_count}`. A total past signed int64 returns `{:error, :amount_overflow}`. Count `255` is the representational protocol bound; the HTTP planner's configurable user max (default `5`) is unchanged. This constructor does not activate HTTP multipart billing.

`JasminEx.Billing.SegmentLedger` remains the pure per-segment outcome ledger. Opt-in durable settlement is marked at admission with `JasminEx.Routing.admit_segments/2`; legacy `admit/2` never retrofits at first result. `settle_segment/5` records `accepted`, `rejected`, or `uncertain` (timeout/no-response is provisionally uncertain) and persists ledger identity plus account deltas in the same Router snapshot transaction. Confirmed rejection refunds the full unit including precharge and credits one quota; accepted segments retain charge; pending/uncertain keep remainder and are never auto-refunded by whole-bill settle or expiry. Duplicate results are no-ops; malformed identity/index/outcome and overflow fail closed.

Connector workers may inject `settle_segment/4` (`bill_id`, `%JasminEx.Billing.Fingerprint{}`, one-based index, `accepted | rejected | uncertain`) for v3 envelopes. Durable journal known-response evidence is persisted before that callback; a missing callback, journal persist failure, `{:error, _}`, malformed returns, and callback crashes fail closed without broker ACK or another SMPP submit. Transient pre-write retries do not settle; exhausted or expired pre-write nonacceptance settles `rejected` only with that proof; unknown or unresolved outcomes settle `uncertain` and never auto-refund. Production workers wire that callback to `Routing.settle_segment/5` through the named application Router, or an explicit Router pid in tests. Safe pre-write retries publish the already incremented envelope through an explicit retry publish onto durable quorum `jasmin.work-retry.<connector>.wait` with a fixed 5000 ms TTL and at-least-once dead-lettering to the classic work queue `jasmin.work.<connector>`; the original delivery is ACKed only after that wait publish confirms. Ordinary publish never infers wait topology from a connector-id suffix. Declaration or confirm failure leaves the source unacked. Uncertain and exhausted outcomes still quarantine without delay and are never auto-refunded. This is not exactly-once SMSC, broker, or ledger delivery.

`JasminEx.Billing.SegmentDispatch` is a durable publication checkpoint, distinct from `SegmentLedger` and the SMPP settlement journal. `Routing.admit_segments_with_dispatch/3` admits the caller-allocated bill and attaches that checkpoint in one Router snapshot transaction; count and fingerprint come from the admitted ledger. Owner pid, monitor, and generation stay volatile and are returned only after durable owned success. `JasminEx.MtSubmitPipeline.SegmentDispatch` publishes multipart v3 children sequentially through the existing WorkQueue seam after a durable claim; the Router never enqueues. Broker `:ok` holds the unit as queued and is not ledger accepted. `{:error, :non_ok}` refunds the failing unit plus unattempted suffix; generic, malformed, exception, and exit outcomes hold the attempted unit as uncertain and refund only unattempted children. Caller death and Router restart recover unpublished work without republishing; already queued or claimed children stay unpublished. If a claimed child was already accepted or rejected on the ledger, recovery keeps that terminal outcome, does not settle uncertain over it, and refunds only the unattempted suffix. Standalone `admit_segments/3` reservations without a checkpoint are never treated as unpublished. Snapshot format v6 writes dispatch metadata including closed compensation; v1–v5 restore as empty checkpoints with no auto-refund. An old v5 reader rejects v6 rather than silently dropping ownership. Atomic rename remains process-restart proof, not fsync/power-loss or exactly-once delivery.

The durability guarantee is a single local Router and its snapshot store. Atomic rename is process-restart proof; it is not an unverified power-loss/fsync guarantee, not multi-router exactly-once, and not external SMS delivery exactly-once. Final timeout charge/reconciliation is deferred.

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

This API does not activate HTTP segmentation, serialize SAR TLVs, update envelopes, bill segments, dispatch queues, implement retries, or aggregate multipart delivery receipts. Those integration boundaries require separate work.
