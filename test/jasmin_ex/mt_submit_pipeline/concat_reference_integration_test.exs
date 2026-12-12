defmodule JasminEx.MtSubmitPipeline.ConcatReferenceIntegrationTest do
  use ExUnit.Case, async: false
  @moduletag :integration

  alias JasminEx.MtSubmitPipeline.ConcatReference
  alias JasminEx.MtSubmitPipeline.ConcatReference.Lease
  alias JasminEx.MtSubmitPipeline.ConcatReference.Redix, as: RedixAllocator
  alias JasminEx.StateStore.Key
  alias JasminEx.StateStoreHarness

  setup_all do
    harness = StateStoreHarness.start!()
    on_exit(fn -> StateStoreHarness.stop!(harness) end)
    %{harness: harness}
  end

  defp concat_store(harness, namespace \\ nil) do
    {_module, state_context} = StateStoreHarness.store(harness)

    context =
      case namespace do
        nil -> state_context
        ns -> Map.put(state_context, :key_namespace, ns)
      end

    {RedixAllocator, context}
  end

  test "enforces concurrency and fail-closed exhaustion per destination on real Valkey", %{
    harness: harness
  } do
    store = concat_store(harness)
    clock = fn -> 1_700_000_000_000 end

    results =
      1..270
      |> Task.async_stream(
        fn _ -> ConcatReference.allocate(store, "+549111111", ttl_ms: 60_000, clock: clock) end,
        max_concurrency: 32
      )
      |> Enum.map(fn {:ok, result} -> result end)

    refs = for {:ok, %Lease{reference: ref}} <- results, do: ref
    exhausted = for {:error, :exhausted} <- results, do: :exhausted

    assert Enum.sort(refs) == Enum.to_list(1..255)
    assert length(exhausted) == 15

    # Separate destination has its own independent 1..255 space
    assert {:ok, %Lease{domain: "+549222222", reference: 1}} =
             ConcatReference.allocate(store, "+549222222", ttl_ms: 60_000, clock: clock)
  end

  test "preserves active leases and rotating cursor across client restarts", %{harness: harness} do
    namespace = {"restart-#{System.unique_integer([:positive])}", "v1"}
    {RedixAllocator, ctx1} = store1 = concat_store(harness, namespace)
    clock = fn -> 1_700_000_000_000 end

    assert {:ok, %Lease{reference: 1}} =
             ConcatReference.allocate(store1, "+549113333", ttl_ms: 60_000, clock: clock)

    assert {:ok, %Lease{reference: 2}} =
             ConcatReference.allocate(store1, "+549113333", ttl_ms: 60_000, clock: clock)

    # Simulate client/application restart by killing the first Redix connection and opening a fresh one
    :ok = GenServer.stop(ctx1.connection)

    store2 = concat_store(harness, namespace)

    assert {:ok, %Lease{reference: 3}} =
             ConcatReference.allocate(store2, "+549113333", ttl_ms: 60_000, clock: clock)

    for expected <- 4..255 do
      assert {:ok, %Lease{reference: ^expected}} =
               ConcatReference.allocate(store2, "+549113333", ttl_ms: 60_000, clock: clock)
    end

    assert {:error, :exhausted} =
             ConcatReference.allocate(store2, "+549113333", ttl_ms: 60_000, clock: clock)
  end

  test "reuses expired leases in cursor order without shrinking hash PTTL and cleans up idle keys",
       %{harness: harness} do
    {RedixAllocator, ctx} = store = concat_store(harness)
    now = System.system_time(:millisecond)

    assert {:ok, %Lease{reference: 1}} =
             ConcatReference.allocate(store, "+549114444", ttl_ms: 60_000, clock: fn -> now end)

    assert {:ok, %Lease{reference: 2}} =
             ConcatReference.allocate(store, "+549114444", ttl_ms: 150, clock: fn -> now end)

    # Hash PTTL must NOT have shrunk to 150ms because ref 1 has a 60s TTL
    physical_key = Key.encode(ctx.key_namespace, "concat_ref:v1:+549114444")
    assert {:ok, pttl} = Redix.command(ctx.connection, ["PTTL", physical_key])
    assert pttl > 10_000

    for expected <- 3..255 do
      assert {:ok, %Lease{reference: ^expected}} =
               ConcatReference.allocate(store, "+549114444", ttl_ms: 60_000, clock: fn -> now end)
    end

    assert {:error, :exhausted} =
             ConcatReference.allocate(store, "+549114444", ttl_ms: 60_000, clock: fn -> now end)

    # Advance past ref 2's expiry (150ms) -> skips active ref 1, allocates ref 2
    assert {:ok, %Lease{reference: 2}} =
             ConcatReference.allocate(store, "+549114444",
               ttl_ms: 60_000,
               clock: fn -> now + 150 end
             )

    # Idle key with short TTL auto-expires completely in Valkey
    assert {:ok, %Lease{reference: 1}} =
             ConcatReference.allocate(store, "+549115555", ttl_ms: 80)

    idle_key = Key.encode(ctx.key_namespace, "concat_ref:v1:+549115555")

    assert StateStoreHarness.eventually(fn ->
             Redix.command(ctx.connection, ["EXISTS", idle_key]) == {:ok, 0}
           end)
  end

  test "owner-checked release is idempotent and never revokes a newer owner's lease", %{
    harness: harness
  } do
    store = concat_store(harness)
    clock = fn -> 1_700_000_000_000 end

    assert {:ok, %Lease{reference: 1} = lease1} =
             ConcatReference.allocate(store, "+549116666",
               owner_id: "owner-old",
               ttl_ms: 60_000,
               clock: clock
             )

    assert :released = ConcatReference.release(store, lease1)
    assert :not_owned = ConcatReference.release(store, lease1)

    for expected <- 2..255 do
      assert {:ok, %Lease{reference: ^expected}} =
               ConcatReference.allocate(store, "+549116666", ttl_ms: 60_000, clock: clock)
    end

    assert {:ok, %Lease{reference: 1, owner_id: "owner-new"} = lease_new} =
             ConcatReference.allocate(store, "+549116666",
               owner_id: "owner-new",
               ttl_ms: 60_000,
               clock: clock
             )

    assert :not_owned = ConcatReference.release(store, lease1)

    assert {:error, :exhausted} =
             ConcatReference.allocate(store, "+549116666", ttl_ms: 60_000, clock: clock)

    assert :released = ConcatReference.release(store, lease_new)
  end

  test "treats corrupted hash entries and malformed cursors as fail-closed instead of silently reusing them",
       %{harness: harness} do
    {RedixAllocator, ctx} = store = concat_store(harness)
    physical_key = Key.encode(ctx.key_namespace, "concat_ref:v1:+549117777")

    assert {:ok, 3} =
             Redix.command(ctx.connection, [
               "HSET",
               physical_key,
               "1",
               "corrupted-no-expiry",
               "2",
               "-inf:bad",
               "cursor",
               "1.5"
             ])

    # Fractional cursor resets safely to 0, skips corrupted "1" and "-inf" "2", allocates 3
    assert {:ok, %Lease{reference: 3}} =
             ConcatReference.allocate(store, "+549117777", ttl_ms: 60_000)

    # NaN cursor also resets safely instead of wedging or duplicating active slot 3
    assert {:ok, 0} = Redix.command(ctx.connection, ["HSET", physical_key, "cursor", "nan"])

    assert {:ok, %Lease{reference: 4}} =
             ConcatReference.allocate(store, "+549117777", ttl_ms: 60_000)
  end

  test "fails closed during Valkey outage and recovers after Valkey restarts", %{
    harness: harness
  } do
    store = concat_store(harness)

    assert {:ok, %Lease{reference: 1} = lease} =
             ConcatReference.allocate(store, "+549118888", ttl_ms: 60_000)

    :ok = StateStoreHarness.stop_valkey!(harness)

    assert {:error, :unavailable} =
             ConcatReference.allocate(store, "+549118888", ttl_ms: 60_000)

    assert {:error, :unavailable} = ConcatReference.release(store, lease)

    :ok = StateStoreHarness.start_valkey!(harness)

    assert StateStoreHarness.eventually(fn ->
             match?(
               {:ok, %Lease{reference: _}},
               ConcatReference.allocate(store, "+549118888", ttl_ms: 60_000)
             )
           end)
  end
end
