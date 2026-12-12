defmodule JasminEx.MtSubmitPipeline.ConcatReferenceTest do
  use ExUnit.Case, async: true

  alias JasminEx.MtSubmitPipeline.ConcatReference
  alias JasminEx.MtSubmitPipeline.ConcatReference.Lease
  alias JasminEx.MtSubmitPipeline.ConcatReference.Memory
  alias JasminEx.MtSubmitPipeline.ConcatReference.Redix, as: RedixAllocator
  alias JasminEx.StateStore.Config, as: StateStoreConfig
  alias JasminEx.StateStore.Key

  defp new_clock(initial_ms) do
    {:ok, agent} = Agent.start_link(fn -> initial_ms end)
    clock = fn -> Agent.get(agent, & &1) end
    {agent, clock}
  end

  defp advance_clock(agent, delta_ms) do
    Agent.update(agent, &(&1 + delta_ms))
  end

  describe "Memory adapter (domain ownership, concurrency, wrap, expiry, release)" do
    test "allocates 1..255 per destination domain and fails closed on exhaustion instead of silent wrap" do
      {:ok, pid} = Memory.start_link(name: nil)
      store = Memory.store(pid)
      {_clock_pid, clock} = new_clock(1_000_000)

      leases =
        for index <- 1..255 do
          assert {:ok, %Lease{domain: "+549111111", reference: ^index} = lease} =
                   ConcatReference.allocate(store, "+549111111",
                     ttl_ms: 60_000,
                     clock: clock
                   )

          assert lease.expires_at_ms == 1_060_000
          lease
        end

      assert length(Enum.uniq_by(leases, & &1.reference)) == 255

      # 256th allocation in the same destination fails closed instead of wrapping to 1
      assert {:error, :exhausted} =
               ConcatReference.allocate(store, "+549111111", ttl_ms: 60_000, clock: clock)

      # Independent destination domain has its own 1..255 space
      assert {:ok, %Lease{domain: "+549222222", reference: 1}} =
               ConcatReference.allocate(store, "+549222222", ttl_ms: 60_000, clock: clock)
    end

    test "serializes concurrent allocations within one destination without duplicate active references" do
      {:ok, pid} = Memory.start_link(name: nil)
      store = Memory.store(pid)
      {_clock_pid, clock} = new_clock(1_000_000)

      results =
        1..270
        |> Task.async_stream(
          fn _ -> ConcatReference.allocate(store, "+549111111", ttl_ms: 60_000, clock: clock) end,
          max_concurrency: 32
        )
        |> Enum.map(fn {:ok, result} -> result end)

      allocated =
        for {:ok, %Lease{reference: ref}} <- results, do: ref

      exhausted =
        for {:error, :exhausted} <- results, do: :exhausted

      assert Enum.sort(allocated) == Enum.to_list(1..255)
      assert length(exhausted) == 15
    end

    test "rotates past still-active leases and reuses expired leases only at or after expiry" do
      {:ok, pid} = Memory.start_link(name: nil)
      store = Memory.store(pid)
      {clock_pid, clock} = new_clock(1_000_000)

      # Allocate ref 1 with long TTL, ref 2 with short TTL, refs 3..255 with long TTL
      assert {:ok, %Lease{reference: 1}} =
               ConcatReference.allocate(store, "dest", ttl_ms: 3_600_000, clock: clock)

      assert {:ok, %Lease{reference: 2}} =
               ConcatReference.allocate(store, "dest", ttl_ms: 1_000, clock: clock)

      for expected <- 3..255 do
        assert {:ok, %Lease{reference: ^expected}} =
                 ConcatReference.allocate(store, "dest", ttl_ms: 3_600_000, clock: clock)
      end

      # Just before ref 2 expires -> still exhausted
      advance_clock(clock_pid, 999)

      assert {:error, :exhausted} =
               ConcatReference.allocate(store, "dest", ttl_ms: 3_600_000, clock: clock)

      # At exact expiry boundary of ref 2 -> skips active ref 1, allocates ref 2
      advance_clock(clock_pid, 1)

      assert {:ok, %Lease{reference: 2}} =
               ConcatReference.allocate(store, "dest", ttl_ms: 3_600_000, clock: clock)

      # Now all 255 are active again -> exhausted
      assert {:error, :exhausted} =
               ConcatReference.allocate(store, "dest", ttl_ms: 3_600_000, clock: clock)
    end

    test "owner-checked release frees only the owned reference without resetting cursor or affecting newer owners" do
      {:ok, pid} = Memory.start_link(name: nil)
      store = Memory.store(pid)
      {clock_pid, clock} = new_clock(1_000_000)

      assert {:ok, %Lease{reference: 1} = lease1} =
               ConcatReference.allocate(store, "dest",
                 owner_id: "owner-1",
                 ttl_ms: 60_000,
                 clock: clock
               )

      assert :released = ConcatReference.release(store, lease1)
      # Releasing again is idempotent
      assert :not_owned = ConcatReference.release(store, lease1)

      # Cursor stayed at 1, so next allocation rotates to 2
      assert {:ok, %Lease{reference: 2}} =
               ConcatReference.allocate(store, "dest",
                 owner_id: "owner-2",
                 ttl_ms: 60_000,
                 clock: clock
               )

      # Fill 3..255, then wrap picks up freed ref 1 with a new owner
      for _ <- 3..255 do
        assert {:ok, _} = ConcatReference.allocate(store, "dest", ttl_ms: 60_000, clock: clock)
      end

      assert {:ok, %Lease{reference: 1, owner_id: "owner-new"} = new_lease1} =
               ConcatReference.allocate(store, "dest",
                 owner_id: "owner-new",
                 ttl_ms: 60_000,
                 clock: clock
               )

      # Late release from old owner-1 must NOT delete owner-new's lease
      assert :not_owned = ConcatReference.release(store, lease1)

      assert {:error, :exhausted} =
               ConcatReference.allocate(store, "dest", ttl_ms: 60_000, clock: clock)

      # Releasing with the actual owner succeeds
      assert :released = ConcatReference.release(store, new_lease1)

      # Also verify clock tuple format {module, ctx} works
      defmodule TupleClock do
        def now_ms(pid), do: Agent.get(pid, & &1)
      end

      assert {:ok, %Lease{reference: 1}} =
               ConcatReference.allocate(store, "dest",
                 ttl_ms: 60_000,
                 clock: {TupleClock, clock_pid}
               )
    end

    test "fails closed when Memory process stops or inputs are invalid" do
      {:ok, pid} = Memory.start_link(name: nil)
      store = Memory.store(pid)
      assert :ok = GenServer.stop(pid)

      assert {:error, :unavailable} = ConcatReference.allocate(store, "dest")

      assert {:error, :unavailable} =
               ConcatReference.release(store, %Lease{
                 domain: "dest",
                 reference: 1,
                 owner_id: "o1",
                 expires_at_ms: 2_000
               })

      assert {:error, {:invalid_argument, :domain}} = ConcatReference.allocate(store, "")

      assert {:error, {:invalid_argument, :ttl_ms}} =
               ConcatReference.allocate(store, "dest", ttl_ms: 0)

      assert {:error, :unavailable} = ConcatReference.allocate(nil, "dest")
    end
  end

  describe "Redix adapter (command encoding, Lua contract, fail-closed errors)" do
    test "builds namespaced EVAL command for allocate and release" do
      parent = self()
      config = StateStoreConfig.new!(prefix: "prod", version: "v1")

      context =
        config
        |> RedixAllocator.context()
        |> Map.put(:command, fn conn, cmd, timeout ->
          send(parent, {:cmd, conn, cmd, timeout})

          case cmd do
            ["EVAL", _script, "1", _key, _now, _ttl, _exp, _owner] -> {:ok, 7}
            ["EVAL", _script, "1", _key, "7", "own-1"] -> {:ok, 1}
          end
        end)

      store = {RedixAllocator, context}

      assert {:ok,
              %Lease{domain: "+549111", reference: 7, owner_id: "own-1", expires_at_ms: 3_601_000} =
                lease} =
               ConcatReference.allocate(store, "+549111",
                 owner_id: "own-1",
                 ttl_ms: 3_600_000,
                 clock: fn -> 1_000 end
               )

      expected_key = Key.encode({"prod", "v1"}, "concat_ref:v1:+549111")

      assert_receive {:cmd, JasminEx.StateStore.Connection,
                      [
                        "EVAL",
                        alloc_script,
                        "1",
                        ^expected_key,
                        "1000",
                        "3600000",
                        "3601000",
                        "own-1"
                      ], timeout}

      assert is_binary(alloc_script)
      assert timeout == config.command_timeout_ms

      assert :released = ConcatReference.release(store, lease)

      assert_receive {:cmd, JasminEx.StateStore.Connection,
                      ["EVAL", release_script, "1", ^expected_key, "7", "own-1"], ^timeout}

      assert is_binary(release_script)
    end

    test "maps 0 to :exhausted and store errors, timeouts, exits, or malformed values to :unavailable" do
      config = StateStoreConfig.new!([])

      make_store = fn reply_fun ->
        ctx =
          config
          |> RedixAllocator.context()
          |> Map.put(:command, fn _conn, _cmd, _timeout -> reply_fun.() end)

        {RedixAllocator, ctx}
      end

      assert {:error, :exhausted} =
               ConcatReference.allocate(make_store.(fn -> {:ok, 0} end), "dest")

      for fault <- [
            fn -> {:error, %Redix.ConnectionError{reason: :closed}} end,
            fn -> {:error, %Redix.ConnectionError{reason: :timeout}} end,
            fn -> {:error, %Redix.Error{message: "READONLY"}} end,
            fn -> {:ok, 256} end,
            fn -> {:ok, "unexpected"} end,
            fn -> exit(:noproc) end
          ] do
        assert {:error, :unavailable} = ConcatReference.allocate(make_store.(fault), "dest")
      end

      lease = %Lease{domain: "dest", reference: 3, owner_id: "own", expires_at_ms: 2_000}

      assert :not_owned = ConcatReference.release(make_store.(fn -> {:ok, 0} end), lease)

      assert {:error, :unavailable} =
               ConcatReference.release(
                 make_store.(fn -> {:error, %Redix.ConnectionError{reason: :timeout}} end),
                 lease
               )
    end
  end
end
