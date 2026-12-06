defmodule JasminEx.Dlr.AggregateTest do
  use ExUnit.Case, async: true

  alias JasminEx.Dlr.Aggregate

  defmodule Clock do
    def now_ms(value), do: value
  end

  defmodule MemoryStore do
    def put(table, key, value, ttl_ms) do
      :ets.insert(table, {key, value, ttl_ms})
      :ok
    end

    def fetch(table, key) do
      case :ets.lookup(table, key) do
        [{^key, value, _ttl_ms}] -> {:ok, value}
        [] -> :missing
      end
    end

    def delete(table, key) do
      case :ets.take(table, key) do
        [{^key, _value, _ttl_ms}] -> :deleted
        [] -> :missing
      end
    end
  end

  setup do
    table = :ets.new(:dlr_aggregate_store, [:set, :public])
    %{store: {MemoryStore, table}, table: table}
  end

  describe "initialization and persistence" do
    test "uses S11 safety TTL (deadline + retention + 1h margin) and round-trips", %{
      store: store,
      table: table
    } do
      request = request_fixture(%{total_segments: 3, deadline_s: 600, closed_retention_s: 300})
      agg = Aggregate.new(request, 10_000)

      assert agg.gateway_id == "G1"
      assert agg.total_segments == 3
      assert agg.acceptance.status == :open
      assert agg.delivery.status == :not_requested
      assert agg.first_dispatched_at_ms == nil
      assert agg.deadline_at_ms == nil
      assert agg.expires_at_ms == 10_000 + (600 + 300 + 3_600) * 1_000

      assert :ok = Aggregate.persist(store, agg, {Clock, 10_000})
      assert [{_key, _payload, 4_500_000}] = :ets.tab2list(table)
      assert {:ok, fetched} = Aggregate.fetch(store, "G1", {Clock, 10_000})
      assert fetched == agg
      assert :missing = Aggregate.fetch(store, "G1", {Clock, agg.expires_at_ms})
      assert :deleted = Aggregate.delete(store, "G1")
      assert :missing = Aggregate.fetch(store, "G1", {Clock, 10_000})
    end

    test "anchors first_dispatched_at_ms and deadline_at_ms to the earliest segment dispatch" do
      request =
        request_fixture(%{
          level: 3,
          total_segments: 2,
          deadline_s: 120,
          closed_retention_s: 60
        })

      agg = Aggregate.new(request, 1_000)

      {agg, :open} =
        Aggregate.record_submit(
          agg,
          submit_input(%{segment_index: 2, raw_smsc_id: "s2", dispatched_at_ms: 5_000}),
          5_100
        )

      assert agg.first_dispatched_at_ms == 5_000
      assert agg.deadline_at_ms == 5_000 + 120_000
      assert agg.expires_at_ms == 5_000 + (120 + 60 + 3_600) * 1_000

      # An earlier dispatch from segment 1 arriving out of order moves the anchor earlier.
      {agg, {:closed, 1, _payload}} =
        Aggregate.record_submit(
          agg,
          submit_input(%{segment_index: 1, raw_smsc_id: "s1", dispatched_at_ms: 4_000}),
          5_200
        )

      assert agg.first_dispatched_at_ms == 4_000
      assert agg.deadline_at_ms == 4_000 + 120_000
      assert agg.expires_at_ms == 4_000 + (120 + 60 + 3_600) * 1_000
    end

    test "later segments do not restart the deadline anchor" do
      agg = Aggregate.new(request_fixture(%{total_segments: 2, deadline_s: 120}), 1_000)

      {agg, :open} =
        Aggregate.record_submit(
          agg,
          submit_input(%{segment_index: 1, raw_smsc_id: "s1", dispatched_at_ms: 2_000}),
          2_100
        )

      {agg, {:closed, 1, _payload}} =
        Aggregate.record_submit(
          agg,
          submit_input(%{segment_index: 2, raw_smsc_id: "s2", dispatched_at_ms: 9_000}),
          9_100
        )

      assert agg.first_dispatched_at_ms == 2_000
      assert agg.deadline_at_ms == 2_000 + 120_000
    end

    test "rejects malformed or unsupported versions on decode" do
      assert {:error, {:malformed_aggregate, :unsupported_version}} =
               Aggregate.decode(~s({"version":2}))

      assert {:error, {:malformed_aggregate, :invalid_state}} =
               Aggregate.decode("not-json")
    end
  end

  describe "acceptance closure (level 1)" do
    test "closes as ACCEPTED when all segments receive ESME_ROK in index order" do
      agg = Aggregate.new(request_fixture(%{total_segments: 2}), 1_000)

      {agg, :open} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 2, raw_smsc_id: "s2"}), 1_100)

      {agg, {:closed, 1, payload}} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 1, raw_smsc_id: "s1"}), 1_200)

      assert agg.acceptance.status == :closed
      assert agg.acceptance.outcome == "ACCEPTED"
      assert Aggregate.all_closed?(agg)

      assert payload == %{
               "schema_version" => 1,
               "id" => "G1",
               "level" => 1,
               "status" => "ACCEPTED",
               "status_origin" => "gateway",
               "connector" => "c1",
               "total_segments" => 2,
               "segments" => [
                 %{"index" => 1, "id_smsc" => "s1", "message_status" => "ESME_ROK"},
                 %{"index" => 2, "id_smsc" => "s2", "message_status" => "ESME_ROK"}
               ]
             }
    end

    test "closes as FAILED when any segment is definitively rejected or unable to send" do
      agg = Aggregate.new(request_fixture(%{total_segments: 3}), 1_000)

      {agg, :open} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 1, raw_smsc_id: "s1"}), 1_100)

      {agg, :open} =
        Aggregate.record_submit(
          agg,
          submit_input(%{
            segment_index: 2,
            outcome: :failed,
            status: "ESME_RINVDSTADR",
            raw_smsc_id: nil,
            submit_proven: true
          }),
          1_200
        )

      {agg, {:closed, 1, payload}} =
        Aggregate.record_submit(
          agg,
          submit_input(%{
            segment_index: 3,
            outcome: :failed,
            status: nil,
            raw_smsc_id: nil,
            submit_proven: false
          }),
          1_300
        )

      assert agg.acceptance.outcome == "FAILED"
      assert payload["status"] == "FAILED"
      assert payload["connector"] == "c1"

      assert payload["segments"] == [
               %{"index" => 1, "id_smsc" => "s1", "message_status" => "ESME_ROK"},
               %{"index" => 2, "message_status" => "ESME_RINVDSTADR"},
               %{"index" => 3}
             ]
    end

    test "closes as UNRESOLVED when no segment failed and at least one is uncertain" do
      agg = Aggregate.new(request_fixture(%{total_segments: 2}), 1_000)

      {agg, :open} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 1, raw_smsc_id: "s1"}), 1_100)

      {agg, {:closed, 1, payload}} =
        Aggregate.record_submit(
          agg,
          submit_input(%{
            segment_index: 2,
            outcome: :unresolved,
            status: nil,
            raw_smsc_id: nil,
            submit_proven: false
          }),
          1_200
        )

      assert agg.acceptance.outcome == "UNRESOLVED"
      assert payload["status"] == "UNRESOLVED"
      assert payload["connector"] == "c1"
      refute Map.has_key?(payload, "reason")

      assert payload["segments"] == [
               %{"index" => 1, "id_smsc" => "s1", "message_status" => "ESME_ROK"},
               %{"index" => 2}
             ]
    end

    test "omits root connector when no segment had a proven submit" do
      agg = Aggregate.new(request_fixture(%{total_segments: 2}), 1_000)

      {agg, :open} =
        Aggregate.record_submit(
          agg,
          submit_input(%{
            segment_index: 1,
            outcome: :failed,
            status: nil,
            raw_smsc_id: nil,
            submit_proven: false
          }),
          1_100
        )

      {_agg, {:closed, 1, payload}} =
        Aggregate.record_submit(
          agg,
          submit_input(%{
            segment_index: 2,
            outcome: :unresolved,
            status: nil,
            raw_smsc_id: nil,
            submit_proven: false
          }),
          1_200
        )

      assert payload["status"] == "FAILED"
      refute Map.has_key?(payload, "connector")
      assert payload["segments"] == [%{"index" => 1}, %{"index" => 2}]
    end

    test "closed acceptance never reopens on duplicate submit events" do
      agg = Aggregate.new(request_fixture(%{total_segments: 1}), 1_000)

      {agg, {:closed, 1, _payload}} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 1, raw_smsc_id: "s1"}), 1_100)

      {again, :already_closed} =
        Aggregate.record_submit(
          agg,
          submit_input(%{
            segment_index: 1,
            outcome: :failed,
            status: "ESME_RSUBMITFAIL",
            raw_smsc_id: nil
          }),
          1_200
        )

      assert again.acceptance.outcome == "ACCEPTED"
      assert again.segments[1].submit.status == "ESME_ROK"
    end
  end

  defp request_fixture(overrides) do
    Map.merge(
      %{
        gateway_id: "G1",
        connector_id: "c1",
        correlation_group: "c1",
        url: "https://example.com/dlr",
        level: 1,
        method: "POST",
        total_segments: 1,
        deadline_s: 3_600,
        closed_retention_s: 3_600,
        expiry_s: 10_800
      },
      overrides
    )
  end

  defp submit_input(overrides) do
    Map.merge(
      %{
        segment_index: 1,
        outcome: :accepted,
        status: "ESME_ROK",
        raw_smsc_id: "s1",
        submit_proven: true,
        uncorrelatable: false,
        dispatched_at_ms: 1_000
      },
      overrides
    )
  end
end
