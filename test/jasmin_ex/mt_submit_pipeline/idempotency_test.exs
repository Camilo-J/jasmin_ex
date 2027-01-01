defmodule JasminEx.MtSubmitPipeline.IdempotencyTest do
  use ExUnit.Case, async: true

  alias JasminEx.MtSubmitPipeline.Idempotency
  alias JasminEx.MtSubmitPipeline.Idempotency.Claim
  alias JasminEx.MtSubmitPipeline.Idempotency.Memory
  alias JasminEx.MtSubmitPipeline.Idempotency.Redix, as: RedixStore

  @t0 1_000_000
  @digest :crypto.hash(:sha256, "client-key")

  setup do
    {:ok, pid} = Memory.start_link()
    %{store: Memory.store(pid)}
  end

  defp claim(store, opts \\ []) do
    now = Keyword.get(opts, :now, @t0)

    Idempotency.claim(
      store,
      Keyword.get(opts, :uid, "u1"),
      Keyword.get(opts, :digest, @digest),
      Keyword.get(opts, :fingerprint, "fp-a"),
      message_id: Keyword.get(opts, :message_id, "mid-1"),
      retention_ms: Keyword.get(opts, :retention_ms, 86_400_000),
      clock: fn -> now end
    )
  end

  test "a new key is claimed and a live lease answers in progress", %{store: store} do
    assert {:ok, %Claim{message_id: "mid-1", checkpoint: nil}} = claim(store)
    assert {:error, :in_progress} = claim(store, now: @t0 + 29_999, message_id: "mid-2")
  end

  test "keys are scoped per user", %{store: store} do
    assert {:ok, %Claim{}} = claim(store)
    assert {:ok, %Claim{message_id: "mid-2"}} = claim(store, uid: "u2", message_id: "mid-2")
  end

  test "a different fingerprint is reported as reused in every state", %{store: store} do
    assert {:ok, claimed} = claim(store)
    assert {:error, :reused} = claim(store, fingerprint: "fp-b")
    assert :ok = Idempotency.accept(store, claimed)
    assert {:error, :reused} = claim(store, fingerprint: "fp-b")
  end

  test "an accepted record replays the message id until retention ends", %{store: store} do
    assert {:ok, claimed} = claim(store, retention_ms: 7_200_000)
    assert :ok = Idempotency.accept(store, claimed)
    assert {:replay, "mid-1"} = claim(store, now: @t0 + 7_199_999, retention_ms: 7_200_000)

    assert {:ok, %Claim{message_id: "mid-9"}} =
             claim(store, now: @t0 + 7_200_000, message_id: "mid-9", retention_ms: 7_200_000)
  end

  test "an expired lease is taken over keeping message id and checkpoint", %{store: store} do
    assert {:ok, first} = claim(store)
    checkpoint = %{connector_id: "c1", concat: :udh, reference: 7}
    assert :ok = Idempotency.checkpoint(store, first, checkpoint, clock: fn -> @t0 end)

    assert {:ok, %Claim{message_id: "mid-1", checkpoint: ^checkpoint} = second} =
             claim(store, now: @t0 + 30_000, message_id: "mid-2")

    assert {:error, :not_owned} =
             Idempotency.checkpoint(store, first, checkpoint, clock: fn -> @t0 + 30_001 end)

    assert {:error, :not_owned} = Idempotency.release(store, first)
    assert {:error, :not_owned} = Idempotency.interrupt(store, first)
    assert :ok = Idempotency.release(store, second)
  end

  test "a checkpoint renews the lease and interrupt expires it at once", %{store: store} do
    assert {:ok, first} = claim(store)
    checkpoint = %{connector_id: "c1", concat: nil, reference: nil}
    assert :ok = Idempotency.checkpoint(store, first, checkpoint, clock: fn -> @t0 + 20_000 end)
    assert {:error, :in_progress} = claim(store, now: @t0 + 49_999)
    assert :ok = Idempotency.interrupt(store, first)
    assert {:ok, %Claim{checkpoint: ^checkpoint}} = claim(store, now: @t0 + 20_000)
  end

  test "a checkpointed record older than the resume window is unresolved", %{store: store} do
    checkpoint = %{connector_id: "c1", concat: nil, reference: nil}
    assert {:ok, first} = claim(store)
    assert :ok = Idempotency.checkpoint(store, first, checkpoint, clock: fn -> @t0 end)
    assert :ok = Idempotency.interrupt(store, first)
    assert {:ok, %Claim{} = again} = claim(store, now: @t0 + 3_599_999)
    assert :ok = Idempotency.interrupt(store, again)
    assert {:error, :unresolved} = claim(store, now: @t0 + 3_600_000)
  end

  test "a record that never published starts fresh after the resume window", %{store: store} do
    assert {:ok, first} = claim(store)
    late = @t0 + 3_600_000

    assert {:ok, %Claim{message_id: "mid-2", checkpoint: nil}} =
             claim(store, now: late, message_id: "mid-2")

    assert {:error, :not_owned} = Idempotency.release(store, first)
    assert {:error, :in_progress} = claim(store, now: late + 29_999)
    assert {:ok, %Claim{message_id: "mid-2"}} = claim(store, now: late + 3_599_999)
  end

  test "accept is not owner checked", %{store: store} do
    assert {:ok, first} = claim(store)
    assert {:ok, _second} = claim(store, now: @t0 + 30_000)
    assert :ok = Idempotency.accept(store, first)
    assert {:replay, "mid-1"} = claim(store, now: @t0 + 31_000)
  end

  test "exactly one of many concurrent claims wins", %{store: store} do
    results =
      1..50
      |> Task.async_stream(fn n -> claim(store, message_id: "mid-#{n}") end, max_concurrency: 50)
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.count(results, &match?({:ok, %Claim{}}, &1)) == 1
    assert Enum.count(results, &(&1 == {:error, :in_progress})) == 49
  end

  test "inspecting a claim exposes neither owner token nor key digest", %{store: store} do
    assert {:ok, claimed} = claim(store)
    text = inspect(claimed, limit: :infinity)
    refute text =~ "owner"
    refute text =~ "key_id"
  end

  test "an unreachable or missing store fails closed" do
    assert {:error, :unavailable} = claim(nil)
    assert {:error, :unavailable} = claim(Memory.store(:no_such_server))
  end

  test "the Valkey adapter maps errors to unavailable and expires an ambiguous claim" do
    parent = self()

    command = fn _connection, ["EVAL", script, "1", _key | _args], _timeout ->
      send(parent, {:eval, script})
      {:error, %Redix.ConnectionError{reason: :timeout}}
    end

    store =
      {RedixStore,
       %{command: command, connection: :none, command_timeout_ms: 1, key_namespace: {"t", "v1"}}}

    assert {:error, :unavailable} = claim(store)
    assert_received {:eval, claim_script}
    assert_received {:eval, interrupt_script}
    assert claim_script != interrupt_script
  end

  test "the Valkey adapter rejects corrupt replay or resume records missing message_id" do
    for reply <- [
          ["replay", nil],
          ["replay", ""],
          ["resume", nil, "", "", ""],
          ["resume", "", "", "", ""]
        ] do
      command = fn _connection, _args, _timeout -> {:ok, reply} end

      store =
        {RedixStore,
         %{command: command, connection: :none, command_timeout_ms: 1, key_namespace: {"t", "v1"}}}

      assert {:error, :unavailable} = claim(store)
    end
  end
end
