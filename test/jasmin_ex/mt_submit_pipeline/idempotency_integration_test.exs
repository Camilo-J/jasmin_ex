defmodule JasminEx.MtSubmitPipeline.IdempotencyIntegrationTest do
  use ExUnit.Case, async: false
  @moduletag :integration

  alias JasminEx.MtSubmitPipeline.Idempotency
  alias JasminEx.MtSubmitPipeline.Idempotency.Claim
  alias JasminEx.MtSubmitPipeline.Idempotency.Redix, as: RedixStore
  alias JasminEx.StateStore.Key
  alias JasminEx.StateStoreHarness

  @t0 1_700_000_000_000

  setup_all do
    harness = StateStoreHarness.start!()
    on_exit(fn -> StateStoreHarness.stop!(harness) end)
    %{harness: harness}
  end

  setup %{harness: harness} do
    {_module, context} = StateStoreHarness.store(harness)
    %{store: {RedixStore, context}, context: context, digest: :crypto.strong_rand_bytes(32)}
  end

  defp claim(ctx, opts \\ []) do
    now = Keyword.get(opts, :now, @t0)

    Idempotency.claim(ctx.store, "u1", ctx.digest, Keyword.get(opts, :fingerprint, "fp"),
      message_id: Keyword.get(opts, :message_id, "mid-1"),
      retention_ms: 86_400_000,
      clock: fn -> now end
    )
  end

  defp pttl(ctx) do
    key =
      Key.encode(
        ctx.context.key_namespace,
        "idem:v1:" <> <<2::32, "u1", ctx.digest::binary>>
      )

    {:ok, ttl} = Redix.command(ctx.context.connection, ["PTTL", key])
    ttl
  end

  test "exactly one concurrent claim wins on real Valkey", ctx do
    results =
      1..32
      |> Task.async_stream(fn n -> claim(ctx, message_id: "mid-#{n}") end, max_concurrency: 32)
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.count(results, &match?({:ok, %Claim{}}, &1)) == 1
    assert Enum.count(results, &(&1 == {:error, :in_progress})) == 31
  end

  test "runs the record lifecycle without extending the retention", ctx do
    assert {:ok, first} = claim(ctx)
    assert pttl(ctx) in 86_300_000..86_400_000
    assert {:error, :reused} = claim(ctx, fingerprint: "other")

    checkpoint = %{connector_id: "c1", concat: :sar, reference: 9}
    assert :ok = Idempotency.checkpoint(ctx.store, first, checkpoint, clock: fn -> @t0 end)
    assert :ok = Idempotency.interrupt(ctx.store, first)

    assert {:ok, %Claim{message_id: "mid-1", checkpoint: ^checkpoint} = second} =
             claim(ctx, now: @t0 + 1, message_id: "mid-2")

    assert {:error, :not_owned} = Idempotency.release(ctx.store, first)
    assert {:error, :not_owned} = Idempotency.interrupt(ctx.store, first)

    assert {:error, :not_owned} =
             Idempotency.checkpoint(ctx.store, first, checkpoint, clock: fn -> @t0 end)

    assert :ok = Idempotency.interrupt(ctx.store, second)
    assert {:error, :unresolved} = claim(ctx, now: @t0 + 3_600_000)
    assert :ok = Idempotency.accept(ctx.store, first)
    assert {:replay, "mid-1"} = claim(ctx, now: @t0 + 4_000_000)
    assert pttl(ctx) <= 86_400_000
  end

  test "a record that never published starts fresh with a full retention", ctx do
    assert {:ok, first} = claim(ctx)
    key_ttl = pttl(ctx)
    late = @t0 + 3_600_000
    assert {:ok, %Claim{message_id: "mid-2"}} = claim(ctx, now: late, message_id: "mid-2")
    assert pttl(ctx) in (key_ttl - 1_000)..86_400_000
    assert {:error, :not_owned} = Idempotency.release(ctx.store, first)
    assert {:error, :reused} = claim(ctx, now: late, fingerprint: "other")
  end

  test "release deletes the record and transitions never create one", ctx do
    assert {:ok, first} = claim(ctx)
    checkpoint = %{connector_id: "c1", concat: nil, reference: nil}
    assert :ok = Idempotency.release(ctx.store, first)
    assert pttl(ctx) == -2
    assert {:error, :not_owned} = Idempotency.accept(ctx.store, first)

    assert {:error, :not_owned} =
             Idempotency.checkpoint(ctx.store, first, checkpoint, clock: fn -> @t0 end)

    assert pttl(ctx) == -2
    assert {:ok, %Claim{message_id: "mid-2"}} = claim(ctx, message_id: "mid-2")
  end
end
