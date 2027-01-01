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
      assert %Aggregate{} = agg = Aggregate.new(request, 10_000)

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

  describe "delivery aggregation and early closure (level 2)" do
    test "closes as DELIVERED once every segment receives DELIVRD in index order" do
      agg = Aggregate.new(request_fixture(%{level: 2, total_segments: 2}), 1_000)

      {agg, :not_requested} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 1, raw_smsc_id: "s1"}), 1_100)

      {agg, :not_requested} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 2, raw_smsc_id: "s2"}), 1_200)

      {agg, :open} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{segment_index: 2, raw_smsc_id: "s2", received_at_ms: 2_000}),
          2_000
        )

      {agg, {:closed, 2, payload}} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{segment_index: 1, raw_smsc_id: "s1", received_at_ms: 2_500}),
          2_500
        )

      assert agg.delivery.status == :closed
      assert agg.delivery.outcome == "DELIVERED"
      assert Aggregate.all_closed?(agg)
      assert payload["status"] == "DELIVERED"
      assert payload["connector"] == "c1"
      assert payload["total_segments"] == 2
      refute Map.has_key?(payload, "reason")

      assert [
               %{
                 "index" => 1,
                 "id_smsc" => "s1",
                 "message_status" => "DELIVRD",
                 "received_at" => "1970-01-01T00:00:02.500Z"
               },
               %{
                 "index" => 2,
                 "id_smsc" => "s2",
                 "message_status" => "DELIVRD",
                 "received_at" => "1970-01-01T00:00:02.000Z"
               }
             ] = payload["segments"]
    end

    test "intermediate receipts update latest evidence without closing and remain visible on failure" do
      agg = Aggregate.new(request_fixture(%{level: 2, total_segments: 2}), 1_000)

      {agg, :open} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{
            segment_index: 1,
            raw_smsc_id: "s1",
            status: "ACCEPTD",
            received_at_ms: 2_000
          }),
          2_000
        )

      assert agg.delivery.status == :open
      assert agg.segments[1].delivery.status == "ACCEPTD"

      {_agg, {:closed, 2, payload}} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{
            segment_index: 2,
            raw_smsc_id: "s2",
            status: "UNDELIV",
            err: "010",
            received_at_ms: 2_500
          }),
          2_500
        )

      assert payload["status"] == "FAILED"
      refute Map.has_key?(payload, "reason")

      assert [
               %{"index" => 1, "id_smsc" => "s1", "message_status" => "ACCEPTD"},
               %{"index" => 2, "id_smsc" => "s2", "message_status" => "UNDELIV", "err" => "010"}
             ] = payload["segments"]
    end

    test "last observed receipt wins while open and closed delivery never reopens" do
      agg = Aggregate.new(request_fixture(%{level: 2, total_segments: 2}), 1_000)

      {agg, :open} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{segment_index: 1, raw_smsc_id: "s1", status: "DELIVRD"}),
          2_000
        )

      {agg, {:closed, 2, payload}} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{segment_index: 1, raw_smsc_id: "s1", status: "EXPIRED"}),
          2_100
        )

      assert payload["status"] == "FAILED"

      assert [%{"index" => 1, "message_status" => "EXPIRED"}, %{"index" => 2}] =
               payload["segments"]

      {again, :already_closed} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{segment_index: 1, raw_smsc_id: "s1", status: "DELIVRD"}),
          2_200
        )

      assert again.delivery.outcome == "FAILED"
      assert again.segments[1].delivery.status == "EXPIRED"
    end

    test "definitive submit failure closes delivery immediately while preserving sibling evidence" do
      agg = Aggregate.new(request_fixture(%{level: 2, total_segments: 2}), 1_000)

      {agg, :not_requested} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 1, raw_smsc_id: "s1"}), 1_100)

      {agg, :open} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{segment_index: 1, raw_smsc_id: "s1", status: "DELIVRD"}),
          1_500
        )

      {agg, :not_requested} =
        Aggregate.record_submit(
          agg,
          submit_input(%{
            segment_index: 2,
            outcome: :failed,
            status: "ESME_RINVDSTADR",
            raw_smsc_id: nil,
            submit_proven: true,
            uncorrelatable: true
          }),
          1_600
        )

      {agg, {:closed, 2, payload}} = Aggregate.evaluate_delivery(agg, 1_600)
      assert agg.delivery.outcome == "FAILED"
      assert payload["status"] == "FAILED"
      assert payload["connector"] == "c1"

      assert [
               %{"index" => 1, "id_smsc" => "s1", "message_status" => "DELIVRD"},
               %{"index" => 2, "message_status" => "ESME_RINVDSTADR"}
             ] = payload["segments"]
    end

    test "closes early as UNRESOLVED with SUBMIT_UNCONFIRMED once no segment can change outcome" do
      agg = Aggregate.new(request_fixture(%{level: 2, total_segments: 2}), 1_000)

      {agg, :not_requested} =
        Aggregate.record_submit(
          agg,
          submit_input(%{
            segment_index: 1,
            outcome: :unresolved,
            status: nil,
            raw_smsc_id: nil,
            submit_proven: false,
            uncorrelatable: true
          }),
          1_100
        )

      # Segment 2 is not submitted yet, so delivery stays open.
      {agg, :open} = Aggregate.evaluate_delivery(agg, 1_100)

      {agg, :not_requested} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 2, raw_smsc_id: "s2"}), 1_200)

      # Segment 2 can still receive a receipt, so delivery stays open.
      {agg, :open} = Aggregate.evaluate_delivery(agg, 1_200)

      # Intermediate receipt on segment 2 still leaves outcome undecided.
      {agg, :open} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{segment_index: 2, raw_smsc_id: "s2", status: "ENROUTE"}),
          1_300
        )

      # DELIVRD on segment 2 means every segment is decided or uncorrelatable -> SUBMIT_UNCONFIRMED.
      {agg, {:closed, 2, payload}} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{segment_index: 2, raw_smsc_id: "s2", status: "DELIVRD"}),
          1_400
        )

      assert agg.delivery.outcome == "UNRESOLVED"
      assert agg.delivery.reason == "SUBMIT_UNCONFIRMED"
      assert payload["status"] == "UNRESOLVED"
      assert payload["reason"] == "SUBMIT_UNCONFIRMED"
      assert payload["connector"] == "c1"

      assert [
               %{"index" => 1},
               %{"index" => 2, "id_smsc" => "s2", "message_status" => "DELIVRD"}
             ] = payload["segments"]
    end

    test "single uncorrelatable segment closes immediately without connector when submit unproven" do
      agg = Aggregate.new(request_fixture(%{level: 2, total_segments: 1}), 1_000)

      {agg, :not_requested} =
        Aggregate.record_submit(
          agg,
          submit_input(%{
            segment_index: 1,
            outcome: :unresolved,
            status: nil,
            raw_smsc_id: nil,
            submit_proven: false,
            uncorrelatable: true
          }),
          1_100
        )

      {_agg, {:closed, 2, payload}} = Aggregate.evaluate_delivery(agg, 1_100)
      assert payload["status"] == "UNRESOLVED"
      assert payload["reason"] == "SUBMIT_UNCONFIRMED"
      refute Map.has_key?(payload, "connector")
      assert payload["segments"] == [%{"index" => 1}]
    end

    test "expire_delivery closes open delivery as UNRESOLVED with DLR_TIMEOUT keeping intermediate evidence" do
      agg = Aggregate.new(request_fixture(%{level: 2, total_segments: 2}), 1_000)

      {agg, :not_requested} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 1, raw_smsc_id: "s1"}), 1_100)

      {agg, :not_requested} =
        Aggregate.record_submit(agg, submit_input(%{segment_index: 2, raw_smsc_id: "s2"}), 1_200)

      {agg, :open} =
        Aggregate.record_receipt(
          agg,
          receipt_input(%{
            segment_index: 1,
            raw_smsc_id: "s1",
            status: "ENROUTE",
            received_at_ms: 2_000
          }),
          2_000
        )

      {closed, {:closed, 2, payload}} = Aggregate.expire_delivery(agg, 3_601_000)
      assert closed.delivery.status == :closed
      assert closed.delivery.outcome == "UNRESOLVED"
      assert closed.delivery.reason == "DLR_TIMEOUT"
      assert payload["status"] == "UNRESOLVED"
      assert payload["reason"] == "DLR_TIMEOUT"
      assert payload["connector"] == "c1"

      assert [
               %{"index" => 1, "id_smsc" => "s1", "message_status" => "ENROUTE"},
               %{"index" => 2, "id_smsc" => "s2"}
             ] = payload["segments"]

      assert {^closed, :already_closed} = Aggregate.expire_delivery(closed, 3_602_000)
    end
  end

  describe "a segment that expired before it was sent" do
    test "closes both stages as FAILED with reason VALIDITY_EXPIRED" do
      agg = Aggregate.new(request_fixture(%{level: 3}), 1_000)

      expired =
        submit_input(%{
          outcome: :failed,
          status: nil,
          raw_smsc_id: nil,
          submit_proven: false,
          uncorrelatable: true,
          reason: "VALIDITY_EXPIRED"
        })

      {agg, {:closed, 1, acceptance}} = Aggregate.record_submit(agg, expired, 1_100)
      {:ok, payload} = Aggregate.encode(agg)
      {:ok, agg} = Aggregate.decode(payload)
      {agg, {:closed, 2, delivery}} = Aggregate.evaluate_delivery(agg, 1_100)

      for callback <- [acceptance, delivery] do
        assert %{"status" => "FAILED", "reason" => "VALIDITY_EXPIRED"} = callback
      end

      assert agg.delivery.reason == "VALIDITY_EXPIRED"
    end

    test "other submission failures carry no reason" do
      agg = Aggregate.new(request_fixture(%{level: 3}), 1_000)
      failed = submit_input(%{outcome: :failed, status: "ESME_RINVDSTADR", raw_smsc_id: nil})
      {agg, {:closed, 1, acceptance}} = Aggregate.record_submit(agg, failed, 1_100)
      {_agg, {:closed, 2, delivery}} = Aggregate.evaluate_delivery(agg, 1_100)

      refute Map.has_key?(acceptance, "reason")
      refute Map.has_key?(delivery, "reason")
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

  defp receipt_input(overrides) do
    Map.merge(
      %{
        segment_index: 1,
        raw_smsc_id: "s1",
        status: "DELIVRD",
        err: "000",
        sub: "001",
        dlvrd: "001",
        subdate: "2601011200",
        donedate: "2601011201",
        text: "hello",
        received_at_ms: 2_000
      },
      overrides
    )
  end
end
