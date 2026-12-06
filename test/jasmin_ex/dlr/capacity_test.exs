defmodule JasminEx.Dlr.CapacityTest do
  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag timeout: 60_000

  alias JasminEx.Dlr.{Aggregate, ClosedRecord}
  alias JasminEx.Dlr.Map, as: DlrMap
  alias JasminEx.StateStore.Key
  alias JasminEx.StateStoreHarness

  defmodule Clock do
    def now_ms(value), do: value
  end

  test "measures Redis MEMORY USAGE for open message, segment, reverse key, and closed marker" do
    harness = StateStoreHarness.start!()
    on_exit(fn -> StateStoreHarness.stop!(harness) end)

    {_module, ctx} = store = StateStoreHarness.store(harness)
    clock = {Clock, 1_760_487_600_000}

    # 1. Open request record (1-segment and 3-segment)
    request_1 = %{
      gateway_id: "0195a0b0-1111-7000-8000-000000000001",
      connector_id: "smpp-primary",
      correlation_group: "smsc-group-a",
      url: "https://callbacks.example.com/v1/jasmin/dlr",
      level: 3,
      method: "POST",
      total_segments: 1,
      deadline_s: 3_600,
      closed_retention_s: 3_600,
      expiry_s: 10_800
    }

    assert :ok = DlrMap.register(store, request_1, clock)
    req_bytes = memory_usage!(ctx, DlrMap.request_key(request_1.gateway_id))

    # 2. Open aggregate record: 1 segment vs 3 segments (with submit + delivery evidence)
    agg_1 =
      Aggregate.new(request_1, 1_760_487_600_000)
      |> record_segment(1, "smsc-00000001", 1_760_487_600_100)

    assert :ok = Aggregate.persist(store, agg_1, clock)
    agg_1_bytes = memory_usage!(ctx, Aggregate.key(agg_1.gateway_id))

    request_3 = %{
      request_1
      | gateway_id: "0195a0b0-1111-7000-8000-000000000003",
        total_segments: 3
    }

    agg_3 =
      Aggregate.new(request_3, 1_760_487_600_000)
      |> record_segment(1, "smsc-00000001", 1_760_487_600_100)
      |> record_segment(2, "smsc-00000002", 1_760_487_600_200)
      |> record_segment(3, "smsc-00000003", 1_760_487_600_300)

    assert :ok = Aggregate.persist(store, agg_3, clock)
    agg_3_bytes = memory_usage!(ctx, Aggregate.key(agg_3.gateway_id))
    per_segment_bytes = div(agg_3_bytes - agg_1_bytes, 2)

    # 3. Reverse key
    assert :ok =
             DlrMap.put_reverse(
               store,
               %{
                 connector_id: "smpp-primary",
                 correlation_group: "smsc-group-a",
                 raw_smsc_id: "smsc-00000001",
                 gateway_id: request_3.gateway_id,
                 segment_index: 1,
                 expiry_s: 10_800
               },
               clock
             )

    {:ok, normalized} = DlrMap.normalize_smsc_id("smsc-00000001")
    rev_bytes = memory_usage!(ctx, DlrMap.reverse_key("smsc-group-a", normalized))

    # 4. Pending closed record vs shrunk compact closed marker
    {closed_agg, {:closed, 2, payload}} = Aggregate.expire_delivery(agg_3, 1_760_491_200_000)

    job = %{
      job_id: "deadline:#{closed_agg.gateway_id}:1760491200000:1",
      event_id: "deadline:#{closed_agg.gateway_id}:1760491200000:1",
      gateway_id: closed_agg.gateway_id,
      url: request_3.url,
      level: 2,
      created_at_ms: 1_760_491_200_000,
      deadline_ms: 1_760_494_800_000,
      payload: payload
    }

    pending = ClosedRecord.new_pending(job, 1_760_491_200_000, 3_600)
    assert :ok = ClosedRecord.persist(store, pending, {Clock, 1_760_491_200_000})
    pending_closed_bytes = memory_usage!(ctx, ClosedRecord.key(closed_agg.gateway_id, 2))

    shrunk = ClosedRecord.shrink(pending)
    assert :ok = ClosedRecord.persist(store, shrunk, {Clock, 1_760_491_200_000})
    shrunk_marker_bytes = memory_usage!(ctx, ClosedRecord.key(closed_agg.gateway_id, 2))

    IO.puts(
      "\n[DLR Capacity MEMORY USAGE] " <>
        "request=#{req_bytes}B, agg_1seg=#{agg_1_bytes}B, agg_3seg=#{agg_3_bytes}B, " <>
        "per_segment~#{per_segment_bytes}B, reverse_key=#{rev_bytes}B, " <>
        "closed_pending=#{pending_closed_bytes}B, closed_marker=#{shrunk_marker_bytes}B"
    )

    assert req_bytes > 0
    assert agg_1_bytes > 0
    assert agg_3_bytes > agg_1_bytes
    assert per_segment_bytes > 0
    assert rev_bytes > 0
    assert pending_closed_bytes > shrunk_marker_bytes
    assert shrunk_marker_bytes > 0
  end

  defp record_segment(agg, index, smsc_id, ts) do
    {agg, _} =
      Aggregate.record_submit(
        agg,
        %{
          segment_index: index,
          outcome: :accepted,
          status: "ESME_ROK",
          raw_smsc_id: smsc_id,
          submit_proven: true,
          uncorrelatable: false,
          dispatched_at_ms: ts
        },
        ts
      )

    {agg, _} =
      Aggregate.record_receipt(
        agg,
        %{
          segment_index: index,
          raw_smsc_id: smsc_id,
          status: "ACCEPTD",
          err: "000",
          sub: "001",
          dlvrd: "000",
          subdate: "2601011200",
          donedate: "2601011200",
          text: "hello segment sample",
          received_at_ms: ts + 500
        },
        ts + 500
      )

    agg
  end

  defp memory_usage!(ctx, logical_key) do
    physical_key = Key.encode(ctx.key_namespace, logical_key)

    case Redix.command(ctx.connection, ["MEMORY", "USAGE", physical_key]) do
      {:ok, bytes} when is_integer(bytes) -> bytes
    end
  end
end
