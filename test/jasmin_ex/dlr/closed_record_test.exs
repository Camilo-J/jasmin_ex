defmodule JasminEx.Dlr.ClosedRecordTest do
  use ExUnit.Case, async: true

  alias JasminEx.Dlr.ClosedRecord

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
  end

  setup do
    table = :ets.new(:dlr_closed_record_store, [:set, :public])
    %{store: {MemoryStore, table}, table: table}
  end

  test "writes pending closed record with frozen payload, then shrinks to compact marker", %{
    store: store,
    table: table
  } do
    job = %{
      job_id: "ev-1",
      event_id: "ev-1",
      gateway_id: "G1",
      url: "https://example.com/dlr",
      level: 2,
      created_at_ms: 10_000,
      deadline_ms: 80_000,
      payload: %{
        "schema_version" => 1,
        "id" => "G1",
        "level" => 2,
        "status" => "UNRESOLVED",
        "reason" => "SUBMIT_UNCONFIRMED",
        "status_origin" => "gateway",
        "connector" => "c1",
        "total_segments" => 1,
        "segments" => [%{"index" => 1, "id_smsc" => "s1"}]
      }
    }

    pending = ClosedRecord.new_pending(job, 10_000, 300)

    assert %ClosedRecord{
             pending_publish: true,
             status: "UNRESOLVED",
             reason: "SUBMIT_UNCONFIRMED"
           } = pending

    assert pending.closed_at_ms == 10_000
    assert pending.expires_at_ms == 10_000 + 300_000
    assert pending.job == job

    assert :ok = ClosedRecord.persist(store, pending, {Clock, 10_000})
    assert [{_key, pending_json, 300_000}] = :ets.tab2list(table)
    assert {:ok, ^pending} = ClosedRecord.fetch(store, "G1", 2, {Clock, 10_000})

    shrunk = ClosedRecord.shrink(pending)
    assert %ClosedRecord{pending_publish: false, job: nil} = shrunk
    assert shrunk.status == "UNRESOLVED"
    assert shrunk.reason == "SUBMIT_UNCONFIRMED"
    assert shrunk.closed_at_ms == 10_000
    assert shrunk.expires_at_ms == 10_000 + 300_000

    assert :ok = ClosedRecord.persist(store, shrunk, {Clock, 10_000})
    assert [{_key, shrunk_json, 300_000}] = :ets.tab2list(table)
    assert byte_size(shrunk_json) < byte_size(pending_json)
    refute Map.has_key?(:json.decode(shrunk_json), "job")
    assert {:ok, ^shrunk} = ClosedRecord.fetch(store, "G1", 2, {Clock, 10_000})
    assert :missing = ClosedRecord.fetch(store, "G1", 2, {Clock, 310_000})
  end

  test "level 1 and level 2 closed records use distinct keys for the same gateway_id", %{
    store: store
  } do
    l1 = ClosedRecord.new_pending(job_fixture(1, "ACCEPTED"), 1_000, 60) |> ClosedRecord.shrink()
    l2 = ClosedRecord.new_pending(job_fixture(2, "DELIVERED"), 2_000, 60) |> ClosedRecord.shrink()

    assert :ok = ClosedRecord.persist(store, l1, {Clock, 1_000})
    assert :ok = ClosedRecord.persist(store, l2, {Clock, 2_000})

    assert {:ok, %{level: 1, status: "ACCEPTED"}} =
             ClosedRecord.fetch(store, "G1", 1, {Clock, 2_000})

    assert {:ok, %{level: 2, status: "DELIVERED"}} =
             ClosedRecord.fetch(store, "G1", 2, {Clock, 2_000})
  end

  test "rejects malformed or unsupported versions" do
    assert {:error, {:malformed_closed_record, :unsupported_version}} =
             ClosedRecord.decode(~s({"version":2}))

    assert {:error, {:malformed_closed_record, :invalid_state}} = ClosedRecord.decode("bad")
  end

  defp job_fixture(level, status) do
    %{
      job_id: "ev-#{level}",
      event_id: "ev-#{level}",
      gateway_id: "G1",
      url: "https://example.com/dlr",
      level: level,
      created_at_ms: 1_000,
      deadline_ms: 80_000,
      payload: %{
        "schema_version" => 1,
        "id" => "G1",
        "level" => level,
        "status" => status,
        "status_origin" => "gateway",
        "total_segments" => 1,
        "segments" => [%{"index" => 1}]
      }
    }
  end
end
