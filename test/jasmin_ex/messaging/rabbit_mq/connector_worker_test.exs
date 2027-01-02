defmodule JasminEx.Messaging.RabbitMQ.ConnectorWorkerTest do
  use ExUnit.Case, async: true

  alias JasminEx.Messaging.{Envelope, SettlementJournal, StateStoreJournal}
  alias JasminEx.Messaging.RabbitMQ.{Config, Connection, ConnectorWorker}
  alias JasminEx.Smpp.PDU.Tlv
  alias JasminEx.Smpp.SubmitLimiter

  @future "2099-01-01T00:00:00Z"
  @past "2020-01-01T00:00:00Z"

  defmodule JournalStore do
    def put(table, key, value, ttl_ms) do
      true = :ets.insert(table, {key, value, ttl_ms})
      :ok
    end

    def put_new(table, key, value, ttl_ms),
      do: if(:ets.insert_new(table, {key, value, ttl_ms}), do: :ok, else: :exists)

    def fetch(table, key) do
      case :ets.lookup(table, key) do
        [{^key, value, _ttl_ms}] -> {:ok, value}
        [] -> :missing
      end
    end
  end

  defmodule FailingStore do
    def put(a, _k, _v, _t) when is_pid(a), do: Agent.get_and_update(a, &List.pop_at(&1, 0))
    def put(_table, _key, _value, _ttl_ms), do: {:error, :unavailable}
    def put_new(context, key, value, ttl_ms), do: put(context, key, value, ttl_ms)
    def fetch(_table, _key), do: :missing
  end

  defmodule ProductionSnapshotOps do
    @moduledoc false

    alias JasminEx.Routing.FileOps

    def fail_dir!(dir), do: :persistent_term.put({__MODULE__, dir}, true)
    def clear_dir!(dir), do: :persistent_term.erase({__MODULE__, dir})
    def mkdir_p(path), do: FileOps.mkdir_p(path)
    def chmod(path, mode), do: FileOps.chmod(path, mode)
    def read(path), do: FileOps.read(path)
    def fsync(path), do: FileOps.fsync(path)
    def rename(from, to), do: FileOps.rename(from, to)

    def write(path, data) do
      if :persistent_term.get({__MODULE__, Path.dirname(path)}, false),
        do: {:error, :eio},
        else: FileOps.write(path, data)
    end
  end

  defmodule ScriptedJournalStore do
    def put_new(context, key, value, ttl_ms), do: put(context, key, value, ttl_ms)

    def put({table, script}, key, value, ttl_ms) do
      Agent.get_and_update(script, fn
        [result | rest] ->
          if result == :ok, do: :ets.insert(table, {key, value, ttl_ms})
          {result, rest}

        [] ->
          :ets.insert(table, {key, value, ttl_ms})
          {:ok, []}
      end)
    end

    def fetch({table, _script}, key) do
      case :ets.lookup(table, key) do
        [{^key, value, _ttl_ms}] -> {:ok, value}
        [] -> :missing
      end
    end
  end

  defmodule Fake do
    def start(fail_at \\ nil) do
      {:ok, agent} =
        Agent.start_link(fn ->
          %{events: [], next: 1, prefetch: nil, consumers: %{}, pids: %{}, fail_at: fail_at}
        end)

      agent
    end

    def events(agent), do: Agent.get(agent, &Enum.reverse(&1.events))
    def connection(agent), do: %{pid: self(), agent: agent}

    def open_connection(opts) do
      {:ok, pid} = Agent.start_link(fn -> :open end)
      {:ok, %{pid: pid, agent: Keyword.fetch!(opts, :channel_agent)}}
    end

    def close_connection(%{pid: pid}) do
      if Process.alive?(pid), do: Agent.stop(pid)
      :ok
    catch
      :exit, _ -> :ok
    end

    def connection_pid(%{pid: pid}), do: pid
    def channel_pid(agent, id), do: Agent.get(agent, & &1.pids[id])

    def open_channel(%{agent: agent}) do
      id = next_id(agent)
      pid = spawn(fn -> Process.sleep(:infinity) end)
      track(agent, {:open_channel, id})
      Agent.update(agent, &%{&1 | pids: Map.put(&1.pids, id, pid)})
      {:ok, %{agent: agent, channel_id: id, pid: pid}}
    end

    def close_channel(%{agent: agent, channel_id: id, pid: pid}) do
      if Process.alive?(pid), do: Process.exit(pid, :shutdown)
      track(agent, {:close_channel, id})
      :ok
    end

    def declare_queue(%{agent: agent}, name, opts) do
      track(agent, {:declare_queue, name, opts})
      {:ok, %{queue: name, message_count: 0}}
    end

    def qos(%{agent: agent, channel_id: id}, opts) do
      track(agent, {:qos, id, opts})

      case Agent.get(agent, & &1.fail_at) do
        :qos ->
          {:error, :qos_failed}

        _ ->
          Agent.update(agent, &%{&1 | prefetch: Keyword.get(opts, :prefetch_count)})
          :ok
      end
    end

    def consume(%{agent: agent, channel_id: id}, queue, consumer, opts) do
      tag = "ctag-#{id}"
      track(agent, {:consume, id, queue, consumer, opts})

      case Agent.get(agent, & &1.fail_at) do
        :consume ->
          {:error, :consume_failed}

        _ ->
          Agent.update(agent, &%{&1 | consumers: Map.put(&1.consumers, id, {consumer, tag})})
          {:ok, tag}
      end
    end

    def cancel(%{agent: agent, channel_id: id}, tag) do
      track(agent, {:cancel, id, tag})
      Agent.update(agent, &%{&1 | consumers: Map.delete(&1.consumers, id)})
      {:ok, tag}
    end

    def deliver(agent, payload) do
      Agent.get_and_update(agent, fn state ->
        unacked = Map.get(state, :unacked, 0)
        next_tag = Map.get(state, :next_tag, 1)

        case {(state.prefetch || 0) > 0 and unacked < state.prefetch, Map.values(state.consumers)} do
          {true, [{pid, _} | _]} ->
            send(pid, {:basic_deliver, payload, %{delivery_tag: next_tag}})
            {:ok, Map.merge(state, %{unacked: unacked + 1, next_tag: next_tag + 1})}

          _ ->
            {:rejected, state}
        end
      end)
    end

    def ack(%{agent: agent, channel_id: id}, tag) do
      track(agent, {:ack, id, tag})

      case Agent.get(agent, & &1.fail_at) do
        :ack ->
          {:error, :channel_closed}

        _ ->
          Agent.update(agent, &%{&1 | unacked: max(Map.get(&1, :unacked, 0) - 1, 0)})
          :ok
      end
    end

    def reject(%{agent: agent, channel_id: id}, tag, opts) do
      track(agent, {:reject, id, tag, opts})

      case Agent.get(agent, & &1.fail_at) do
        :reject ->
          {:error, :channel_closed}

        _ ->
          Agent.update(agent, &%{&1 | unacked: max(Map.get(&1, :unacked, 0) - 1, 0)})
          :ok
      end
    end

    def record(agent, event), do: track(agent, event)

    defp next_id(agent),
      do:
        Agent.get_and_update(agent, fn state -> {state.next, %{state | next: state.next + 1}} end)

    defp track(agent, event),
      do: Agent.update(agent, fn state -> %{state | events: [event | state.events]} end)
  end

  setup do
    {:ok,
     config:
       Config.new!(
         host: "b",
         username: "u",
         password: "p",
         queue_prefix: "jasmin.work",
         confirm_timeout_ms: 50
       )}
  end

  test "does not consume before a matching smpp_bound", %{config: config} do
    {worker, agent} = start(config, "alpha")
    assert Fake.events(agent) == []
    send(worker, {:smpp_bound, "beta", :initial})
    assert ConnectorWorker.inflight(worker) == nil
    assert Fake.events(agent) == []
    stop(worker, agent)
  end

  test "opens a dedicated prefetch-1 manual-ack consumer after bind", %{config: config} do
    {alpha, beta, agent} = start_pair(config)
    send(alpha, {:smpp_bound, "alpha", :initial})
    _ = ConnectorWorker.inflight(alpha)
    send(beta, {:smpp_bound, "beta", :reconnect})
    _ = ConnectorWorker.inflight(beta)
    events = Fake.events(agent)
    assert {:qos, 1, [prefetch_count: 1]} = find(events, :qos)
    assert {:consume, 1, "jasmin.work.alpha", ^alpha, aopts} = find(events, :consume)
    assert aopts[:no_ack] == false
    assert {:qos, 2, [prefetch_count: 1]} = find(events, :qos, 1)
    assert {:consume, 2, "jasmin.work.beta", ^beta, bopts} = find(events, :consume, 1)
    assert bopts[:no_ack] == false
    assert {:open_channel, 1} in events and {:open_channel, 2} in events
    stop_pair(alpha, beta, agent)
  end

  test "cancels and closes only this channel on matching bind_lost", %{config: config} do
    {alpha, beta, agent} = start_pair(config)
    bind_both(alpha, beta)
    send(alpha, {:smpp_bind_lost, "alpha", :tcp_closed})
    _ = ConnectorWorker.inflight(alpha)
    events = Fake.events(agent)
    assert {:cancel, 1, "ctag-1"} in events
    assert {:close_channel, 1} in events
    refute {:cancel, 2, "ctag-2"} in events
    refute {:close_channel, 2} in events
    assert {:consume, 2, "jasmin.work.beta", ^beta, _} = find(events, :consume, 1)
    stop_pair(alpha, beta, agent)
  end

  test "ignores irrelevant lifecycle messages and repeated events", %{config: config} do
    {worker, agent} = start(config, "alpha")
    send(worker, {:smpp_bound, "alpha", :initial})
    _ = ConnectorWorker.inflight(worker)
    send(worker, {:smpp_bound, "alpha", :reconnect})
    send(worker, {:smpp_bind_lost, "gamma", :tcp_closed})
    send(worker, {:smpp_bound, "beta", :initial})
    _ = ConnectorWorker.inflight(worker)
    events = Fake.events(agent)
    assert Enum.count(events, &match?({:open_channel, _}, &1)) == 1
    assert Enum.count(events, &match?({:consume, _, _, _, _}, &1)) == 1
    send(worker, {:smpp_bind_lost, "alpha", :tcp_closed})
    send(worker, {:smpp_bind_lost, "alpha", :tcp_closed})
    _ = ConnectorWorker.inflight(worker)
    events = Fake.events(agent)
    assert Enum.count(events, &match?({:cancel, _, _}, &1)) == 1
    assert Enum.count(events, &match?({:close_channel, _}, &1)) == 1
    stop(worker, agent)
  end

  test "retains at most one unsubmitted valid delivery without store or submit", %{
    config: config
  } do
    {worker, agent} = start(config, "alpha")
    send(worker, {:smpp_bound, "alpha", :initial})
    _ = ConnectorWorker.inflight(worker)
    {_envelope, payload} = valid_payload(%{gateway_id: "gw-hold"})
    assert :ok = Fake.deliver(agent, payload)
    assert {:basic_deliver, ^payload, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
    assert :rejected = Fake.deliver(agent, "two")
    assert {:basic_deliver, ^payload, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
    refute_received {:submit_sm, _}
    events = Fake.events(agent)
    refute Enum.any?(events, &match?({:ack, _, _}, &1))
    refute Enum.any?(events, &match?({:reject, _, _, _}, &1))
    stop(worker, agent)
  end

  test "leaves opaque bodies unsubmitted when a submit stub is injected", %{config: config} do
    {store, _} = journal_store()
    test = self()
    submit = fn env -> send(test, {:submitted, env}) && {:ok, "nope"} end
    {worker, agent} = start_bound(config, "alpha", store: store, submit: submit)
    assert :ok = Fake.deliver(agent, "one")
    assert ConnectorWorker.inflight(worker) == nil
    refute_received {:submitted, _}
    assert StateStoreJournal.read(store, "gateway-1", 1) == :missing
    events = Fake.events(agent)
    assert {:reject, 1, 1, [requeue: false]} in events
    refute Enum.any?(events, &match?({:ack, _, _}, &1))
    stop(worker, agent)
  end

  test "the pre-send dispatching record carries the dispatch time", %{config: config} do
    {store, _} = journal_store()
    test = self()

    submit = fn env ->
      send(test, {:submit_seen, StateStoreJournal.read(store, env.gateway_id, env.attempt)})
      {:ok, "smsc-time"}
    end

    {worker, agent} =
      start_bound(config, "alpha",
        store: store,
        submit: submit,
        dlr_clock: {__MODULE__.FixedClock, 42_000}
      )

    {_envelope, payload} = valid_payload(%{gateway_id: "gw-time", attempt: 1})
    assert :ok = Fake.deliver(agent, payload)
    assert ConnectorWorker.inflight(worker) == nil

    assert_received {:submit_seen, {:ok, %{state: :dispatching, dispatched_at_ms: 42_000}}}
    stop(worker, agent)
  end

  test "journal records outlive the resume window whatever the configured TTLs" do
    config =
      Config.new!(
        host: "b",
        username: "u",
        password: "p",
        default_expiry_ms: 1_000,
        confirm_timeout_ms: 50
      )

    {store, table} = journal_store()

    {worker, agent} =
      start_bound(config, "alpha",
        store: store,
        submit: fn
          %{gateway_id: "gw-known"} -> {:ok, "smsc-ttl"}
          _env -> {:unknown, :response_timeout}
        end,
        dlr_outcome_ttl_ms: 60_000,
        republish: fn _action -> :ok end
      )

    for gateway_id <- ["gw-known", "gw-unresolved"] do
      {_envelope, payload} = valid_payload(%{gateway_id: gateway_id, expires_at: @future})
      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
    end

    ttls = for {_key, _value, ttl_ms} <- :ets.tab2list(table), do: ttl_ms
    assert ttls == [7_200_000, 7_200_000]
    stop(worker, agent)
  end

  defmodule FixedClock do
    def now_ms(ms), do: ms
  end

  test "journals a valid envelope before submit and acks known success", %{config: config} do
    {store, _} = journal_store()
    test = self()

    submit = fn env ->
      send(
        test,
        {:submit_seen, env.gateway_id, StateStoreJournal.read(store, env.gateway_id, env.attempt)}
      )

      {:ok, "smsc-ok"}
    end

    {worker, agent} = start_bound(config, "alpha", store: store, submit: submit)
    {_envelope, payload} = valid_payload(%{gateway_id: "gw-ok", attempt: 1})
    assert :ok = Fake.deliver(agent, payload)
    assert ConnectorWorker.inflight(worker) == nil

    assert_received {:submit_seen, "gw-ok",
                     {:ok, %{state: :dispatching, gateway_id: "gw-ok", attempt: 1}}}

    assert {:ok, %{state: :dispatching}} = StateStoreJournal.read(store, "gw-ok", 1)
    assert {:ack, 1, 1} in Fake.events(agent)
    {_second, payload2} = valid_payload(%{gateway_id: "gw-ok-2", attempt: 1})
    assert :ok = Fake.deliver(agent, payload2)
    assert ConnectorWorker.inflight(worker) == nil
    assert_received {:submit_seen, "gw-ok-2", {:ok, %{state: :dispatching}}}
    assert {:ack, 1, 2} in Fake.events(agent)
    stop(worker, agent)
  end

  test "rejects explicit submit rejection without requeue", %{config: config} do
    {store, _} = journal_store()
    submit = fn _env -> {:error, {:submit_rejected, :ESME_RINVDESTADR}} end
    {worker, agent} = start_bound(config, "alpha", store: store, submit: submit)
    {_envelope, payload} = valid_payload(%{gateway_id: "gw-rej"})
    assert :ok = Fake.deliver(agent, payload)
    assert ConnectorWorker.inflight(worker) == nil
    events = Fake.events(agent)
    assert {:reject, 1, 1, [requeue: false]} in events
    refute Enum.any?(events, &match?({:ack, _, _}, &1))
    stop(worker, agent)
  end

  test "settles classified inflight before cancel and close", %{config: config} do
    for {result, expected} <- [
          {{:ok, "smsc-td"}, {:ack, 1, 1}},
          {{:error, {:submit_rejected, :ESME_RINVDESTADR}}, {:reject, 1, 1, [requeue: false]}}
        ] do
      {store, _} = journal_store()
      {worker, agent} = start_bound(config, "alpha", store: store, submit: fn _ -> result end)
      {_envelope, payload} = valid_payload(%{gateway_id: "gw-td"})
      assert :ok = Fake.deliver(agent, payload)
      _ = ConnectorWorker.inflight(worker)
      send(worker, {:smpp_bind_lost, "alpha", :tcp_closed})
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)
      settle_at = Enum.find_index(events, &(&1 == expected))
      cancel_at = Enum.find_index(events, &match?({:cancel, 1, _}, &1))
      close_at = Enum.find_index(events, &match?({:close_channel, 1}, &1))
      assert is_integer(settle_at)
      assert is_integer(cancel_at) and settle_at < cancel_at
      assert is_integer(close_at) and settle_at < close_at
      stop(worker, agent)
    end
  end

  test "does not clear inflight or complete teardown when broker settlement fails", %{
    config: config
  } do
    for {fail_at, result, expected_event, decision} <- [
          {:ack, {:ok, "smsc-ok"}, {:ack, 1, 1}, :ack},
          {:reject, {:error, {:submit_rejected, :ESME_RINVDESTADR}},
           {:reject, 1, 1, [requeue: false]}, :reject}
        ] do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", [store: store, submit: fn _ -> result end], fail_at)

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-settle-fail"})
      assert :ok = Fake.deliver(agent, payload)
      assert {:classified, ^decision, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
      {_next, payload2} = valid_payload(%{gateway_id: "gw-next"})
      assert :rejected = Fake.deliver(agent, payload2)
      events = Fake.events(agent)
      assert expected_event in events
      refute {:cancel, 1, "ctag-1"} in events
      refute {:close_channel, 1} in events
      send(worker, {:smpp_bind_lost, "alpha", :tcp_closed})
      assert {:classified, ^decision, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
      events = Fake.events(agent)
      refute {:cancel, 1, "ctag-1"} in events
      refute {:close_channel, 1} in events
      pid = Fake.channel_pid(agent, 1)
      if is_pid(pid) and Process.alive?(pid), do: Process.exit(pid, :kill)
      stop(worker, agent)
    end
  end

  test "closes the opened channel when qos or consume setup fails", %{config: config} do
    for fail_at <- [:qos, :consume] do
      {worker, agent} = start(config, "alpha", fail_at)
      send(worker, {:smpp_bound, "alpha", :initial})
      assert ConnectorWorker.inflight(worker) == nil
      assert Process.alive?(worker)
      pid = Fake.channel_pid(agent, 1)
      events = Fake.events(agent)
      assert {:open_channel, 1} in events
      assert {:qos, 1, [prefetch_count: 1]} = find(events, :qos)
      assert {:close_channel, 1} in events
      refute Process.alive?(pid)
      refute Enum.any?(events, &match?({:cancel, _, _}, &1))

      assert Enum.count(events, &match?({:consume, _, _, _, _}, &1)) ==
               if(fail_at == :consume, do: 1, else: 0)

      stop(worker, agent)
    end
  end

  test "retries proven never-reached work only after confirmed republish", %{config: config} do
    for {result, republish_result, expect_ack?} <- [
          {{:error, :disconnected}, :ok, true},
          {{:error, :unbinding}, {:error, :timeout}, false}
        ] do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ -> result end,
            republish: fn action ->
              Fake.record(agent, {:republish, action})
              republish_result
            end
          ]
        end)

      {_envelope, payload} =
        valid_payload(%{
          gateway_id: "gw-retry",
          attempt: 1,
          max_attempts: 3,
          expires_at: @future
        })

      assert :ok = Fake.deliver(agent, payload)
      _ = ConnectorWorker.inflight(worker)
      events = Fake.events(agent)
      assert {:republish, {:retry, next}} = find(events, :republish)
      assert next.attempt == 2
      assert next.gateway_id == "gw-retry"
      assert next.max_attempts == 4
      assert next.expires_at == @future
      refute Enum.any?(events, &match?({:republish, {:quarantine, _, _}}, &1))

      if expect_ack? do
        assert ConnectorWorker.inflight(worker) == nil
        republish_at = Enum.find_index(events, &match?({:republish, {:retry, _}}, &1))
        ack_at = Enum.find_index(events, &(&1 == {:ack, 1, 1}))
        assert is_integer(republish_at) and is_integer(ack_at) and republish_at < ack_at
        assert {:ok, %{state: :not_sent}} = StateStoreJournal.read(store, "gw-retry", 1)
      else
        assert {:basic_deliver, ^payload, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
        refute Enum.any?(events, &match?({:ack, _, _}, &1))
      end

      stop(worker, agent)
    end
  end

  test "does not retry expired envelopes, whatever attempts remain", %{config: config} do
    for {overrides, result} <- [
          {%{gateway_id: "gw-max", attempt: 3, max_attempts: 3, expires_at: @past},
           {:error, :disconnected}},
          {%{gateway_id: "gw-exp", attempt: 1, max_attempts: 3, expires_at: @past},
           {:error, :unbinding}}
        ] do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [store: store, submit: fn _ -> result end, republish: republish_ok(agent)]
        end)

      {_envelope, payload} = valid_payload(overrides)
      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)
      assert {:republish, {:quarantine, env, evidence}} = find(events, :republish)
      assert env.gateway_id == overrides.gateway_id
      assert env.connector_id == "alpha"
      assert evidence.stage == :pre_write
      assert evidence.gateway_id == env.gateway_id
      assert evidence.connector_id == env.connector_id
      assert evidence.source_addr == env.submit_sm.source_addr
      assert evidence.destination_addr == env.submit_sm.destination_addr
      refute Enum.any?(events, &match?({:republish, {:retry, _}}, &1))
      republish_at = Enum.find_index(events, &match?({:republish, {:quarantine, _, _}}, &1))
      ack_at = Enum.find_index(events, &(&1 == {:ack, 1, 1}))
      assert is_integer(republish_at) and is_integer(ack_at) and republish_at < ack_at
      stop(worker, agent)
    end
  end

  test "quarantines timeout and uncertain outcomes after confirmed publish", %{config: config} do
    for {result, reason} <- [
          {{:unknown, :response_timeout}, :response_timeout},
          {{:unknown, :disconnected}, :disconnected}
        ] do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [store: store, submit: fn _ -> result end, republish: republish_ok(agent)]
        end)

      {_envelope, payload} =
        valid_payload(%{gateway_id: "gw-q", expires_at: @future})

      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)
      assert {:republish, {:quarantine, env, evidence}} = find(events, :republish)

      assert {:declare_queue, "jasmin.work.alpha.quarantine", qopts} =
               find(events, :declare_queue)

      assert qopts[:durable] == true
      assert {"x-queue-type", :longstr, "classic"} in Keyword.get(qopts, :arguments, [])
      assert env.gateway_id == "gw-q"
      assert evidence.stage == :post_write
      assert evidence.reason == reason
      assert evidence.gateway_id == "gw-q"
      assert evidence.connector_id == "alpha"
      assert evidence.source_addr == env.submit_sm.source_addr
      assert evidence.destination_addr == env.submit_sm.destination_addr
      refute Enum.any?(events, &match?({:republish, {:retry, _}}, &1))
      republish_at = Enum.find_index(events, &match?({:republish, {:quarantine, _, _}}, &1))
      ack_at = Enum.find_index(events, &(&1 == {:ack, 1, 1}))
      assert is_integer(republish_at) and is_integer(ack_at) and republish_at < ack_at
      assert {:ok, %{state: :sent, evidence: stored}} = StateStoreJournal.read(store, "gw-q", 1)
      assert stored["stage"] == "post_write"
      assert stored["reason"] == Atom.to_string(reason)
      stop(worker, agent)
    end
  end

  test "rejects unsupported and malformed envelopes without silent drop", %{config: config} do
    test = self()

    for payload <- [
          ~s({"version":99,"connector_id":"alpha"}),
          "one"
        ] do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn env -> send(test, {:submitted, env}) && {:ok, "nope"} end,
            republish: republish_ok(agent)
          ]
        end)

      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      refute_received {:submitted, _}
      events = Fake.events(agent)
      assert {:reject, 1, 1, [requeue: false]} in events
      refute Enum.any?(events, &match?({:ack, _, _}, &1))
      refute Enum.any?(events, &match?({:republish, _}, &1))
      stop(worker, agent)
    end
  end

  test "submits exact decoded binary from a v2 envelope", %{config: config} do
    {store, _} = journal_store()
    test = self()
    message = <<0, 255, 0x1B, 0x14, 0xFF, 0xFE>>

    submit = fn env ->
      send(test, {:submitted, env})
      {:ok, "smsc-ok"}
    end

    {worker, agent} = start_bound(config, "alpha", store: store, submit: submit)
    payload = v2_payload(message, %{"gateway_id" => "gw-bin"})
    assert :ok = Fake.deliver(agent, payload)
    assert ConnectorWorker.inflight(worker) == nil
    assert_received {:submitted, env}
    assert env.submit_sm.short_message === message
    assert env.gateway_id == "gw-bin"
    assert {:ok, %{state: :dispatching}} = StateStoreJournal.read(store, "gw-bin", 1)
    assert {:ack, 1, 1} in Fake.events(agent)
    assert Process.alive?(worker)
    stop(worker, agent)
  end

  test "malformed v2 does not submit, journal, or republish and stays alive", %{config: config} do
    test = self()

    {_envelope, encoded} = valid_payload(%{gateway_id: "gw-missing"})

    missing_short_message_base64 =
      encoded
      |> :json.decode()
      |> Map.update!("submit_sm", &Map.delete(&1, "short_message_base64"))
      |> :json.encode()
      |> IO.iodata_to_binary()

    for payload <- [
          v2_payload("hello", %{"gateway_id" => "gw-bad"}, %{"short_message_base64" => "!!!!"}),
          v2_payload("hello", %{"gateway_id" => "gw-conflict"}, %{"short_message" => "hello"}),
          v2_payload("hello", %{"gateway_id" => "gw-opt"}, %{
            "optional_parameters_base64" => "!!!!"
          }),
          v2_payload("hello", %{"gateway_id" => "gw-opt-raw"}, %{"optional_parameters" => "AA=="}),
          missing_short_message_base64
        ] do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn env -> send(test, {:submitted, env}) && {:ok, "nope"} end,
            republish: republish_ok(agent)
          ]
        end)

      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      refute_received {:submitted, _}
      assert StateStoreJournal.read(store, "gw-bad", 1) == :missing
      assert StateStoreJournal.read(store, "gw-conflict", 1) == :missing
      assert StateStoreJournal.read(store, "gw-opt", 1) == :missing
      assert StateStoreJournal.read(store, "gw-opt-raw", 1) == :missing
      assert StateStoreJournal.read(store, "gw-missing", 1) == :missing
      events = Fake.events(agent)
      assert {:reject, 1, 1, [requeue: false]} in events
      refute Enum.any?(events, &match?({:ack, _, _}, &1))
      refute Enum.any?(events, &match?({:republish, _}, &1))
      assert Process.alive?(worker)
      stop(worker, agent)
    end
  end

  test "legacy v1 submit keeps original text bytes and retries as v2 bytes", %{config: config} do
    {store, _} = journal_store()
    test = self()

    {worker, agent} =
      start_bound(config, "alpha", fn agent ->
        [
          store: store,
          submit: fn env ->
            send(test, {:submitted, env})
            {:error, :disconnected}
          end,
          republish: republish_ok(agent)
        ]
      end)

    payload =
      ~s({"version":1,"gateway_id":"gw-v1","connector_id":"alpha","attempt":1,"max_attempts":3,"enqueued_at":"2026-08-01T15:00:00Z","expires_at":"2099-01-01T00:00:00Z","submit_sm":{"source_addr":"+12025550100","destination_addr":"+12025550101","short_message":"aGVsbG8="}})

    assert :ok = Fake.deliver(agent, payload)
    assert ConnectorWorker.inflight(worker) == nil
    assert_received {:submitted, env}
    assert env.submit_sm.short_message === "aGVsbG8="
    refute env.submit_sm.short_message === "hello"
    events = Fake.events(agent)
    assert {:republish, {:retry, next}} = find(events, :republish)
    assert next.attempt == 2
    assert next.submit_sm.short_message === "aGVsbG8="
    assert next.gateway_id == "gw-v1"
    assert next.max_attempts == 4

    # Encoder contract on the captured in-memory retry. The worker does not
    # encode, and this is not an AMQP transport observation. Adapter
    # work_queue_test already covers the published wire.
    assert {:ok, encoded_retry} = Envelope.encode(next)
    retry_wire = :json.decode(encoded_retry)
    assert retry_wire["version"] === 2
    refute Map.has_key?(retry_wire["submit_sm"], "short_message")

    assert retry_wire["submit_sm"]["short_message_base64"] ==
             Base.encode64("aGVsbG8=")

    refute retry_wire["submit_sm"]["short_message_base64"] == "aGVsbG8="
    assert Process.alive?(worker)
    stop(worker, agent)
  end

  test "retries preserve optional_parameters from a v2 envelope", %{config: config} do
    {store, _} = journal_store()
    test = self()

    {:ok, optional} =
      Tlv.encode(
        sar_msg_ref_num: 42,
        sar_total_segments: 2,
        sar_segment_seqnum: 1
      )

    {worker, agent} =
      start_bound(config, "alpha", fn agent ->
        [
          store: store,
          submit: fn env ->
            send(test, {:submitted, env})
            {:error, :disconnected}
          end,
          republish: republish_ok(agent)
        ]
      end)

    {_envelope, payload} =
      valid_payload(%{
        gateway_id: "gw-sar",
        attempt: 1,
        max_attempts: 3,
        expires_at: @future,
        submit_sm: %{
          source_addr: "+12025550100",
          destination_addr: "+12025550101",
          short_message: "hello",
          optional_parameters: optional
        }
      })

    assert :ok = Fake.deliver(agent, payload)
    assert ConnectorWorker.inflight(worker) == nil
    assert_received {:submitted, env}
    assert env.submit_sm.optional_parameters === optional
    events = Fake.events(agent)
    assert {:republish, {:retry, next}} = find(events, :republish)
    assert next.attempt == 2
    assert next.submit_sm.optional_parameters === optional
    assert next.gateway_id == "gw-sar"

    assert {:ok, encoded_retry} = Envelope.encode(next)
    retry_wire = :json.decode(encoded_retry)
    assert retry_wire["version"] === 2
    refute Map.has_key?(retry_wire["submit_sm"], "optional_parameters")

    assert retry_wire["submit_sm"]["optional_parameters_base64"] ==
             Base.encode64(optional)

    assert Process.alive?(worker)
    stop(worker, agent)
  end

  test "retries preserve esm_class and UDH short_message from a v2 envelope", %{config: config} do
    {store, _} = journal_store()
    test = self()
    message = <<5, 0, 3, 42, 2, 1, 255>>

    {worker, agent} =
      start_bound(config, "alpha", fn agent ->
        [
          store: store,
          submit: fn env ->
            send(test, {:submitted, env})
            {:error, :disconnected}
          end,
          republish: republish_ok(agent)
        ]
      end)

    {_envelope, payload} =
      valid_payload(%{
        gateway_id: "gw-udh",
        attempt: 1,
        max_attempts: 3,
        expires_at: @future,
        submit_sm: %{
          source_addr: "+12025550100",
          destination_addr: "+12025550101",
          short_message: message,
          esm_class: 0x40
        }
      })

    assert :ok = Fake.deliver(agent, payload)
    assert ConnectorWorker.inflight(worker) == nil
    assert_received {:submitted, env}
    assert env.submit_sm.esm_class == 0x40
    assert env.submit_sm.short_message === message
    events = Fake.events(agent)
    assert {:republish, {:retry, next}} = find(events, :republish)
    assert next.attempt == 2
    assert next.submit_sm.esm_class == 0x40
    assert next.submit_sm.short_message === message
    assert next.gateway_id == "gw-udh"

    assert {:ok, encoded_retry} = Envelope.encode(next)
    retry_wire = :json.decode(encoded_retry)
    assert retry_wire["version"] === 2
    assert retry_wire["submit_sm"]["esm_class"] == 0x40

    assert retry_wire["submit_sm"]["short_message_base64"] == Base.encode64(message)

    assert Process.alive?(worker)
    stop(worker, agent)
  end

  test "retries preserve segment bind, child gateway_id, and submit bytes", %{config: config} do
    {store, _} = journal_store()
    test = self()
    message = <<5, 0, 3, 42, 2, 1, 255>>

    {:ok, optional} =
      Tlv.encode(sar_msg_ref_num: 42, sar_total_segments: 2, sar_segment_seqnum: 1)

    segment = %{
      message_id: "message-parent",
      index: 1,
      count: 2
    }

    {worker, agent} =
      start_bound(config, "alpha", fn agent ->
        [
          store: store,
          submit: fn env ->
            send(test, {:submitted, env})
            {:error, :disconnected}
          end,
          republish: republish_ok(agent)
        ]
      end)

    {_envelope, payload} =
      valid_payload(%{
        gateway_id: "gw-child",
        attempt: 1,
        max_attempts: 3,
        expires_at: @future,
        segment: segment,
        submit_sm: %{
          source_addr: "+12025550100",
          destination_addr: "+12025550101",
          short_message: message,
          esm_class: 0x40,
          optional_parameters: optional
        }
      })

    assert :ok = Fake.deliver(agent, payload)
    assert ConnectorWorker.inflight(worker) == nil
    assert_received {:submitted, env}
    assert env.gateway_id == "gw-child"
    assert env.segment == segment
    assert env.submit_sm.esm_class == 0x40
    assert env.submit_sm.optional_parameters === optional
    assert env.submit_sm.short_message === message
    events = Fake.events(agent)
    assert {:republish, {:retry, next}} = find(events, :republish)
    assert next.attempt == 2
    assert next.gateway_id == "gw-child"
    assert next.segment == segment
    assert next.segment.index == 1
    assert next.attempt != next.segment.index
    assert next.submit_sm.esm_class == 0x40
    assert next.submit_sm.optional_parameters === optional
    assert next.submit_sm.short_message === message

    assert {:ok, encoded_retry} = Envelope.encode(next)
    retry_wire = :json.decode(encoded_retry)
    assert retry_wire["version"] === 4
    assert retry_wire["segment"]["message_id"] == "message-parent"
    assert retry_wire["gateway_id"] == "gw-child"
    assert Process.alive?(worker)
    stop(worker, agent)
  end

  test "quarantine preserves version 3 segment metadata and overflow does not crash", %{
    config: config
  } do
    {store, _} = journal_store()
    test = self()

    segment = %{
      message_id: "message-parent",
      index: 2,
      count: 2
    }

    {worker, agent} =
      start_bound(config, "alpha", fn agent ->
        [
          store: store,
          submit: fn env ->
            send(test, {:submitted, env})
            {:error, :disconnected}
          end,
          republish: republish_ok(agent)
        ]
      end)

    {_envelope, payload} =
      valid_payload(%{
        gateway_id: "gw-child",
        attempt: 3,
        max_attempts: 3,
        expires_at: @past,
        segment: segment
      })

    assert :ok = Fake.deliver(agent, payload)
    assert ConnectorWorker.inflight(worker) == nil
    refute_received {:submitted, _}
    events = Fake.events(agent)
    assert {:republish, {:quarantine, quarantined, evidence}} = find(events, :republish)
    assert quarantined.gateway_id == "gw-child"
    assert quarantined.attempt == 3
    assert quarantined.segment == segment
    assert quarantined.segment.index == 2
    assert evidence.stage == :pre_write
    refute Enum.any?(events, &match?({:republish, {:retry, _}}, &1))
    assert Process.alive?(worker)
    stop(worker, agent)
  end

  test "journal write failure stalls without submit or settlement", %{config: config} do
    test = self()

    {worker, agent} =
      start_bound(config, "alpha", fn agent ->
        [
          store: {FailingStore, :unused},
          submit: fn env -> send(test, {:submitted, env}) && {:ok, "nope"} end,
          republish: republish_ok(agent)
        ]
      end)

    {_envelope, payload} = valid_payload(%{gateway_id: "gw-stall", expires_at: @future})
    assert :ok = Fake.deliver(agent, payload)
    assert {:basic_deliver, ^payload, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
    refute_received {:submitted, _}
    events = Fake.events(agent)
    refute Enum.any?(events, &match?({:ack, _, _}, &1))
    refute Enum.any?(events, &match?({:reject, _, _, _}, &1))
    refute Enum.any?(events, &match?({:republish, _}, &1))
    stop(worker, agent)
  end

  test "preserves stalled inflight on bind-lost instead of silent close", %{config: config} do
    test = self()
    unavailable = {:error, :unavailable}
    {:ok, store} = Agent.start_link(fn -> [unavailable, :ok, :ok, unavailable, unavailable] end)

    {worker, agent} =
      start_bound(config, "alpha", fn agent ->
        [
          store: {FailingStore, store},
          submit: fn
            %{gateway_id: "gw-stall-lost"} = env ->
              send(test, {:submitted, env}) && {:ok, "smsc-ok"}

            _env ->
              :unsupported
          end,
          republish: republish_ok(agent)
        ]
      end)

    {_envelope, payload} = valid_payload(%{gateway_id: "gw-stall-lost", expires_at: @future})
    assert :ok = Fake.deliver(agent, payload)
    assert {:basic_deliver, ^payload, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
    send(worker, {:smpp_bind_lost, "alpha", :tcp_closed})
    assert {:basic_deliver, ^payload, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
    refute_received {:submitted, _}
    events = Fake.events(agent)
    refute {:cancel, 1, "ctag-1"} in events
    refute {:close_channel, 1} in events
    refute Enum.any?(events, &match?({:republish, _}, &1))
    refute Enum.any?(events, &match?({:ack, _, _}, &1))
    send(worker, {:smpp_bound, "alpha", :reconnect})
    assert ConnectorWorker.inflight(worker) == nil
    assert_received {:submitted, %{gateway_id: "gw-stall-lost"}}
    events = Fake.events(agent)
    assert {:ack, 1, 1} in events
    assert {:cancel, 1, "ctag-1"} in events
    assert {:close_channel, 1} in events
    assert Enum.count(events, &match?({:consume, _, "jasmin.work.alpha", ^worker, _}, &1)) == 2
    {_envelope, risky} = valid_payload(%{gateway_id: "gw-maybe-sent"})
    assert :ok = Fake.deliver(agent, risky)
    send(worker, {:smpp_bind_lost, "alpha", :tcp_closed})
    assert {:basic_deliver, ^risky, %{delivery_tag: 2}} = ConnectorWorker.inflight(worker)
    events = Fake.events(agent)
    refute {:ack, 2, 2} in events
    refute {:cancel, 2, "ctag-2"} in events
    refute {:close_channel, 2} in events
    stop(worker, agent)
  end

  test "quarantines recoverable unclassified inflight then closes only C", %{config: config} do
    agent = Fake.start()
    conn = Fake.connection(agent)
    {store, _} = journal_store()
    extra = [store: store, submit: fn _ -> :unsupported end, republish: republish_ok(agent)]
    {:ok, alpha} = start_one(config, "alpha", conn, extra)
    {:ok, beta} = start_one(config, "beta", conn)
    bind_both(alpha, beta)
    {_envelope, payload} = valid_payload(%{gateway_id: "gw-unclassified", expires_at: @future})
    assert :ok = Fake.deliver(agent, payload)
    assert {:basic_deliver, ^payload, %{delivery_tag: 1}} = ConnectorWorker.inflight(alpha)
    send(alpha, {:smpp_bind_lost, "alpha", :tcp_closed})
    assert ConnectorWorker.inflight(alpha) == nil
    events = Fake.events(agent)
    assert {:republish, {:quarantine, env, evidence}} = find(events, :republish)
    assert env.gateway_id == "gw-unclassified"
    assert env.connector_id == "alpha"
    assert evidence.stage == :post_write
    assert evidence.reason == :bind_lost
    assert evidence.gateway_id == "gw-unclassified"
    assert evidence.connector_id == "alpha"
    republish_at = Enum.find_index(events, &match?({:republish, {:quarantine, _, _}}, &1))
    ack_at = Enum.find_index(events, &(&1 == {:ack, 1, 1}))
    cancel_at = Enum.find_index(events, &match?({:cancel, 1, _}, &1))
    close_at = Enum.find_index(events, &match?({:close_channel, 1}, &1))
    assert is_integer(republish_at) and is_integer(ack_at) and republish_at < ack_at
    assert is_integer(cancel_at) and ack_at < cancel_at
    assert is_integer(close_at) and ack_at < close_at
    refute {:cancel, 2, "ctag-2"} in events
    refute {:close_channel, 2} in events
    assert {:consume, 2, "jasmin.work.beta", ^beta, _} = find(events, :consume, 1)
    stop_pair(alpha, beta, agent)
  end

  test "channel down replaces stale classified work and replays the remembered response", %{
    config: config
  } do
    {store, _} = journal_store()
    test = self()

    {worker, agent} =
      start_bound(
        config,
        "alpha",
        fn agent ->
          [
            store: store,
            submit: fn env -> send(test, {:submitted, env}) && {:ok, "smsc-ok"} end,
            republish: republish_ok(agent)
          ]
        end,
        :ack
      )

    {_envelope, payload} = valid_payload(%{gateway_id: "gw-down-classified"})
    assert :ok = Fake.deliver(agent, payload)
    assert {:classified, :ack, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
    assert_received {:submitted, %{gateway_id: "gw-down-classified"}}
    pid = Fake.channel_pid(agent, 1)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}
    assert ConnectorWorker.inflight(worker) == nil
    events = Fake.events(agent)
    assert Enum.count(events, &match?({:consume, _, "jasmin.work.alpha", ^worker, _}, &1)) == 2
    refute {:cancel, 1, "ctag-1"} in events
    send(worker, {:basic_deliver, payload, %{delivery_tag: 2, redelivered: true}})

    assert {:classified, :ack, %{delivery_tag: 2, redelivered: true}} =
             ConnectorWorker.inflight(worker)

    refute_received {:submitted, _}
    events = Fake.events(agent)
    refute Enum.any?(events, &match?({:republish, _}, &1))
    assert {:ack, 2, 2} in events
    stop(worker, agent)
  end

  test "restores exactly one consumer after same-connector down while bound", %{config: config} do
    agent = Fake.start()

    {:ok, conn} =
      Connection.start_link(
        config: config,
        client: Fake,
        client_opts: [channel_agent: agent],
        name: nil
      )

    {:ok, alpha} = start_one(config, "alpha", nil, connection_server: conn)
    {:ok, beta} = start_one(config, "beta", nil, connection_server: conn)
    bind_both(alpha, beta)
    pid = Fake.channel_pid(agent, 1)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}
    _ = ConnectorWorker.inflight(alpha)
    assert Process.alive?(beta) and Process.alive?(conn)
    assert {:ok, _} = Connection.get(conn)
    events = Fake.events(agent)
    assert Enum.count(events, &match?({:open_channel, _}, &1)) == 3
    assert Enum.count(events, &match?({:consume, _, "jasmin.work.alpha", ^alpha, _}, &1)) == 2
    assert Enum.count(events, &match?({:consume, _, "jasmin.work.beta", ^beta, _}, &1)) == 1
    refute {:cancel, 2, "ctag-2"} in events
    refute {:close_channel, 2} in events
    stop_pair(alpha, beta, agent)
    GenServer.stop(conn)
  end

  test "channel failure of A leaves B and Connection alive", %{config: config} do
    agent = Fake.start()

    {:ok, conn} =
      Connection.start_link(
        config: config,
        client: Fake,
        client_opts: [channel_agent: agent],
        name: nil
      )

    {:ok, alpha} = start_one(config, "alpha", nil, connection_server: conn)
    {:ok, beta} = start_one(config, "beta", nil, connection_server: conn)
    bind_both(alpha, beta)
    pid = Fake.channel_pid(agent, 1)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}
    _ = ConnectorWorker.inflight(alpha)
    assert Process.alive?(beta) and Process.alive?(conn)
    assert {:ok, _} = Connection.get(conn)
    events = Fake.events(agent)
    refute {:cancel, 2, "ctag-2"} in events
    refute {:close_channel, 2} in events
    assert {:consume, 2, "jasmin.work.beta", ^beta, _} = find(events, :consume, 1)
    stop_pair(alpha, beta, agent)
    GenServer.stop(conn)
  end

  describe "DLR known-response checkpoint" do
    test "checkpoint failure does not ACK MT or publish a DLR event", %{config: config} do
      table = :ets.new(:ckpt_fail, [:set, :public])
      {:ok, script} = Agent.start_link(fn -> [:ok, {:error, :unavailable}] end)
      store = {ScriptedJournalStore, {table, script}}
      submits = Agent.start_link(fn -> 0 end) |> elem(1)

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _env ->
              Agent.update(submits, &(&1 + 1))
              {:ok, "smsc-ok"}
            end,
            dlr_enabled: true,
            dlr_publisher: dlr_publisher(agent, :ok)
          ]
        end)

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-ckpt-fail"})
      assert :ok = Fake.deliver(agent, payload)
      _ = ConnectorWorker.inflight(worker)
      assert Agent.get(submits, & &1) == 1
      events = Fake.events(agent)
      refute Enum.any?(events, &match?({:ack, _, _}, &1))
      refute Enum.any?(events, &match?({:dlr_publish, _, _}, &1))
      stop(worker, agent)
    end

    test "publish nack, return, or timeout does not ACK MT", %{config: config} do
      for publish_result <- [{:error, :non_ok}, {:error, :unroutable}, {:ambiguous, :timeout}] do
        {store, _} = journal_store()
        submits = Agent.start_link(fn -> 0 end) |> elem(1)

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _env ->
                Agent.update(submits, &(&1 + 1))
                {:ok, "smsc-ok"}
              end,
              dlr_enabled: true,
              dlr_publisher: dlr_publisher(agent, publish_result)
            ]
          end)

        {_envelope, payload} = valid_payload(%{gateway_id: "gw-pub-fail"})
        assert :ok = Fake.deliver(agent, payload)
        _ = ConnectorWorker.inflight(worker)
        assert Agent.get(submits, & &1) == 1
        events = Fake.events(agent)
        assert {:dlr_publish, "dlr.submit_sm_resp", _payload} = find(events, :dlr_publish)
        refute Enum.any?(events, &match?({:ack, _, _}, &1))
        refute Enum.any?(events, &match?({:republish, {:retry, _}}, &1))
        stop(worker, agent)
      end
    end

    test "crash after checkpoint replays saved response and submit count stays 1", %{
      config: config
    } do
      {store, _} = journal_store()
      submits = Agent.start_link(fn -> 0 end) |> elem(1)

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _env ->
              Agent.update(submits, &(&1 + 1))
              {:ok, "00ab12"}
            end,
            dlr_enabled: true,
            dlr_publisher: dlr_publisher(agent, {:error, :unroutable})
          ]
        end)

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-replay"})
      assert :ok = Fake.deliver(agent, payload)
      _ = ConnectorWorker.inflight(worker)
      assert Agent.get(submits, & &1) == 1
      assert {:ok, record} = StateStoreJournal.read(store, "gw-replay", 1)
      assert {:ok, known} = SettlementJournal.known_response(record)
      assert known["smsc_id"] == "00ab12"
      stop(worker, agent)

      {worker2, agent2} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _env ->
              Agent.update(submits, &(&1 + 1))
              {:ok, "should-not-submit"}
            end,
            dlr_enabled: true,
            dlr_publisher: dlr_publisher(agent, :ok)
          ]
        end)

      assert :ok = Fake.deliver(agent2, payload)
      assert ConnectorWorker.inflight(worker2) == nil
      assert Agent.get(submits, & &1) == 1
      events = Fake.events(agent2)
      assert {:dlr_publish, "dlr.submit_sm_resp", published} = find(events, :dlr_publish)
      assert {:ack, 1, 1} in events
      decoded = :json.decode(published)
      assert decoded["event_id"] == known["event_id"]
      assert decoded["gateway_id"] == "gw-replay"
      refute Enum.any?(events, &match?({:republish, {:retry, _}}, &1))
      stop(worker2, agent2)
    end

    test "ACK failure after confirmed DLR publish is settlement-only", %{config: config} do
      {store, _} = journal_store()
      submits = Agent.start_link(fn -> 0 end) |> elem(1)

      {worker, agent} =
        start_bound(
          config,
          "alpha",
          fn agent ->
            [
              store: store,
              submit: fn _env ->
                Agent.update(submits, &(&1 + 1))
                {:ok, "smsc-ok"}
              end,
              dlr_enabled: true,
              dlr_publisher: dlr_publisher(agent, :ok)
            ]
          end,
          :ack
        )

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-ack-fail"})
      assert :ok = Fake.deliver(agent, payload)
      assert {:classified, :ack, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
      assert Agent.get(submits, & &1) == 1
      events = Fake.events(agent)
      assert {:dlr_publish, "dlr.submit_sm_resp", _payload} = find(events, :dlr_publish)
      assert {:ack, 1, 1} in events
      stop(worker, agent)
    end

    test "timeout or unknown SMSC outcome is not converted into a DLR submit-response", %{
      config: config
    } do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ -> {:unknown, :response_timeout} end,
            republish: republish_ok(agent),
            dlr_enabled: true,
            dlr_clock: {__MODULE__.FixedClock, 42_000},
            dlr_publisher: dlr_publisher(agent, :ok)
          ]
        end)

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-unknown", expires_at: @future})
      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)
      refute Enum.any?(events, &match?({:dlr_publish, "dlr.submit_sm_resp", _}, &1))
      assert {:dlr_publish, "dlr.submit_outcome", outcome_payload} = find(events, :dlr_publish)
      decoded = :json.decode(outcome_payload)
      assert decoded["gateway_id"] == "gw-unknown"
      assert decoded["outcome"] == "unresolved"
      assert decoded["reason"] == "response_timeout"
      assert decoded["dispatched_at_ms"] == 42_000
      assert {:republish, {:quarantine, _env, _evidence}} = find(events, :republish)
      assert {:ok, record} = StateStoreJournal.read(store, "gw-unknown", 1)
      assert SettlementJournal.known_response(record) == :none
      stop(worker, agent)
    end

    test "an expired envelope publishes a failed DLR submit_outcome", %{config: config} do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ -> {:error, :disconnected} end,
            republish: republish_ok(agent),
            dlr_enabled: true,
            dlr_clock: {__MODULE__.FixedClock, 42_000},
            dlr_publisher: dlr_publisher(agent, :ok)
          ]
        end)

      {_envelope, payload} =
        valid_payload(%{
          gateway_id: "gw-prewrite",
          attempt: 3,
          max_attempts: 3,
          expires_at: @past
        })

      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)
      refute Enum.any?(events, &match?({:dlr_publish, "dlr.submit_sm_resp", _}, &1))
      assert {:dlr_publish, "dlr.submit_outcome", outcome_payload} = find(events, :dlr_publish)
      decoded = :json.decode(outcome_payload)
      assert decoded["gateway_id"] == "gw-prewrite"
      assert decoded["outcome"] == "failed"
      assert decoded["reason"] == "VALIDITY_EXPIRED"
      assert decoded["dispatched_at_ms"] == 42_000
      stop(worker, agent)
    end

    test "DLR-disabled retains current settlement without topic publish", %{config: config} do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ -> {:ok, "smsc-ok"} end,
            dlr_publisher: dlr_publisher(agent, :ok)
          ]
        end)

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-disabled"})
      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)
      assert {:ack, 1, 1} in events
      refute Enum.any?(events, &match?({:dlr_publish, _, _}, &1))
      stop(worker, agent)
    end

    test "receipts are never published to an MT work queue", %{config: config} do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ -> {:ok, "smsc-ok"} end,
            republish: republish_ok(agent),
            dlr_enabled: true,
            dlr_publisher: dlr_publisher(agent, :ok)
          ]
        end)

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-no-mt"})
      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)
      assert {:dlr_publish, "dlr.submit_sm_resp", _payload} = find(events, :dlr_publish)
      refute Enum.any?(events, &match?({:republish, _}, &1))

      refute Enum.any?(events, fn
               {:dlr_publish, key, _} -> String.starts_with?(key, "jasmin.work")
               _ -> false
             end)

      stop(worker, agent)
    end
  end

  describe "segment outcomes" do
    test "persists the known SMSC response for accepted and rejected", %{config: config} do
      for {result, decision, status, dlr_enabled} <- [
            {{:ok, "smsc-ok"}, {:ack, 1, 1}, "ESME_ROK", true},
            {{:ok, "smsc-ok"}, {:ack, 1, 1}, "ESME_ROK", false},
            {{:error, {:submit_rejected, :ESME_RINVDESTADR}}, {:reject, 1, 1, [requeue: false]},
             "ESME_RINVDESTADR", true},
            {{:error, {:submit_rejected, :ESME_RINVDESTADR}}, {:reject, 1, 1, [requeue: false]},
             "ESME_RINVDESTADR", false}
          ] do
        {store, _} = journal_store()
        gateway_id = "gw-seg-known"

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ -> result end,
              dlr_enabled: dlr_enabled,
              dlr_publisher: dlr_publisher(agent, :ok)
            ]
          end)

        {_envelope, payload} = segment_payload(%{gateway_id: gateway_id})
        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        events = Fake.events(agent)

        assert {:ok, record} = StateStoreJournal.read(store, gateway_id, 1)
        assert {:ok, known} = SettlementJournal.known_response(record)
        assert known["status"] == status
        assert known["gateway_id"] == gateway_id
        assert known["message_id"] == "message-parent"
        assert known["segment_index"] == 1
        assert known["total_segments"] == 2
        assert decision in events
        done_at = Enum.find_index(events, &(&1 == decision))

        if dlr_enabled do
          assert {:dlr_publish, "dlr.submit_sm_resp", published} = find(events, :dlr_publish)
          published_map = :json.decode(published)
          assert published_map["message_id"] == "message-parent"
          assert published_map["segment_index"] == 1
          assert published_map["total_segments"] == 2
          assert is_integer(published_map["dispatched_at_ms"])
          dlr_at = Enum.find_index(events, &match?({:dlr_publish, _, _}, &1))
          assert dlr_at < done_at
        else
          refute Enum.any?(events, &match?({:dlr_publish, _, _}, &1))
        end

        stop(worker, agent)
      end
    end

    test "unknown SMSC outcome is quarantined without synthesizing a known response", %{
      config: config
    } do
      {store, _} = journal_store()
      gateway_id = "gw-seg-unknown"

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ -> {:unknown, :response_timeout} end,
            republish: republish_ok(agent)
          ]
        end)

      {_envelope, payload} = segment_payload(%{gateway_id: gateway_id, expires_at: @future})
      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)

      assert {:republish, {:quarantine, _env, _ev}} = find(events, :republish)
      republish_at = Enum.find_index(events, &match?({:republish, {:quarantine, _, _}}, &1))
      ack_at = Enum.find_index(events, &(&1 == {:ack, 1, 1}))
      assert republish_at < ack_at
      assert {:ok, record} = StateStoreJournal.read(store, gateway_id, 1)
      assert record.state == :sent
      assert record.evidence["stage"] == "post_write"
      assert SettlementJournal.known_response(record) == :none
      stop(worker, agent)
    end

    test "exhausted or expired pre-write failures are quarantined as not sent", %{config: config} do
      for {overrides, result} <- [
            {%{gateway_id: "gw-seg-max", attempt: 3, max_attempts: 3, expires_at: @past},
             {:error, :disconnected}},
            {%{gateway_id: "gw-seg-exp", attempt: 1, max_attempts: 3, expires_at: @past},
             {:error, :unbinding}}
          ] do
        {store, _} = journal_store()
        gateway_id = overrides.gateway_id

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ -> result end,
              republish: republish_ok(agent)
            ]
          end)

        {_envelope, payload} = segment_payload(overrides)
        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        events = Fake.events(agent)

        assert {:ok, record} = StateStoreJournal.read(store, gateway_id, overrides.attempt)
        assert record.state == :not_sent
        assert record.evidence["stage"] == "pre_write"
        assert {:republish, {:quarantine, env, ev}} = find(events, :republish)
        assert env.gateway_id == gateway_id
        assert ev.stage == :pre_write
        refute Enum.any?(events, &match?({:republish, {:retry, _}}, &1))
        stop(worker, agent)
      end
    end

    test "retryable pre-write failure is republished and acked only after confirm", %{
      config: config
    } do
      for {republish_result, expect_ack?} <- [{:ok, true}, {{:error, :timeout}, false}] do
        {store, _} = journal_store()
        submits = Agent.start_link(fn -> 0 end) |> elem(1)

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ ->
                Agent.update(submits, &(&1 + 1))
                {:error, :disconnected}
              end,
              republish: fn action ->
                Fake.record(agent, {:republish, action})
                republish_result
              end
            ]
          end)

        {_envelope, payload} =
          segment_payload(%{
            gateway_id: "gw-seg-retry",
            attempt: 1,
            max_attempts: 3,
            expires_at: @future
          })

        assert :ok = Fake.deliver(agent, payload)
        _ = ConnectorWorker.inflight(worker)
        events = Fake.events(agent)
        assert {:republish, {:retry, next}} = find(events, :republish)
        assert next.attempt == 2
        assert next.segment.index == 1
        assert next.segment.message_id == "message-parent"
        assert Agent.get(submits, & &1) == 1

        if expect_ack? do
          assert ConnectorWorker.inflight(worker) == nil
          assert {:ack, 1, 1} in events
        else
          assert {:basic_deliver, ^payload, %{delivery_tag: 1}} =
                   ConnectorWorker.inflight(worker)

          refute Enum.any?(events, &match?({:ack, _, _}, &1))
        end

        stop(worker, agent)
      end
    end

    test "known journal persist failure does not ack", %{config: config} do
      table = :ets.new(:seg_ckpt_fail, [:set, :public])
      {:ok, script} = Agent.start_link(fn -> [:ok, {:error, :unavailable}] end)
      store = {ScriptedJournalStore, {table, script}}
      submits = Agent.start_link(fn -> 0 end) |> elem(1)

      {worker, agent} =
        start_bound(config, "alpha", fn _agent ->
          [
            store: store,
            submit: fn _ ->
              Agent.update(submits, &(&1 + 1))
              {:ok, "smsc-ok"}
            end
          ]
        end)

      {_envelope, payload} = segment_payload(%{gateway_id: "gw-seg-ckpt"})
      assert :ok = Fake.deliver(agent, payload)
      _ = ConnectorWorker.inflight(worker)
      assert Agent.get(submits, & &1) == 1
      events = Fake.events(agent)
      refute Enum.any?(events, &match?({:ack, _, _}, &1))
      refute Enum.any?(events, &match?({:reject, _, _, _}, &1))
      assert {:ok, record} = StateStoreJournal.read(store, "gw-seg-ckpt", 1)
      assert record.state == :dispatching
      assert SettlementJournal.known_response(record) == :none
      stop(worker, agent)
    end

    test "a second copy of a message is dropped whatever happened to the first", %{
      config: config
    } do
      evidence = %{stage: :pre_write, reason: :disconnected}
      late = %{evidence | stage: :post_write, reason: :response_timeout}

      outcomes = [
        dispatching: & &1,
        not_sent: &elem(SettlementJournal.record_outcome(&1, {:not_sent, evidence}), 1),
        unresolved: &elem(SettlementJournal.record_outcome(&1, {:sent, late}), 1),
        known:
          &elem(
            SettlementJournal.record_known_response(&1, %{
              gateway_id: "gw-copy",
              connector_id: "alpha",
              attempt: 1,
              smsc_id: "smsc-ok",
              status: :ESME_ROK,
              observed_at_ms: 1
            }),
            1
          )
      ]

      payloads = [
        single: &valid_payload/1,
        segment: &segment_payload/1
      ]

      for {_state, outcome} <- outcomes,
          {_kind, payload_fun} <- payloads,
          expires_at <- [@future, @past],
          dlr_enabled <- [true, false] do
        {store, _} = journal_store()
        first = SettlementJournal.dispatching("gw-copy", 1, 1, "2026-08-01T15:00:00Z")
        assert :ok = StateStoreJournal.write(store, outcome.(first), 60_000)
        {:ok, before} = StateStoreJournal.read(store, "gw-copy", 1)

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ -> flunk("a copy must never be submitted") end,
              republish: republish_ok(agent),
              dlr_enabled: dlr_enabled,
              dlr_publisher: dlr_publisher(agent, :ok)
            ]
          end)

        {_envelope, payload} =
          payload_fun.(%{
            gateway_id: "gw-copy",
            enqueued_at: "2026-08-01T15:10:00Z",
            expires_at: expires_at
          })

        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        events = Fake.events(agent)
        assert {:ack, 1, 1} in events
        refute Enum.any?(events, &match?({:republish, _}, &1))
        refute Enum.any?(events, &match?({:dlr_publish, _, _}, &1))
        assert StateStoreJournal.read(store, "gw-copy", 1) == {:ok, before}
        stop(worker, agent)
      end
    end

    test "a submit records which copy it belongs to and its own redelivery is not a copy", %{
      config: config
    } do
      {store, _} = journal_store()

      {worker, agent} =
        start_bound(config, "alpha", store: store, submit: fn _ -> {:ok, "smsc-ok"} end)

      {envelope, payload} = segment_payload(%{gateway_id: "gw-own"})
      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      assert {:ok, record} = StateStoreJournal.read(store, "gw-own", 1)
      assert record.copy == envelope.enqueued_at
      refute SettlementJournal.other_copy?(record, envelope.enqueued_at)
      stop(worker, agent)
    end

    test "a failed ack of an already journaled delivery survives the next bind", %{
      config: config
    } do
      {store, _} = journal_store()
      first = SettlementJournal.dispatching("gw-bind", 1, 1, "2026-08-01T14:00:00Z")
      assert :ok = StateStoreJournal.write(store, first, 60_000)

      {worker, agent} =
        start_bound(config, "alpha", [store: store, submit: fn _ -> {:ok, "x"} end], :ack)

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-bind"})
      assert :ok = Fake.deliver(agent, payload)
      assert {:classified, :ack, _meta} = ConnectorWorker.inflight(worker)
      send(worker, {:smpp_bound, "alpha", :rebind})
      assert {:classified, :ack, _meta} = ConnectorWorker.inflight(worker)
      assert Process.alive?(worker)
      stop(worker, agent)
    end

    test "redelivery of a known response finishes without resubmit", %{config: config} do
      for {status, decision} <- [
            {:ESME_ROK, {:ack, 1, 1}},
            {:ESME_RINVDESTADR, {:reject, 1, 1, [requeue: false]}}
          ] do
        {store, _} = journal_store()
        gateway_id = "gw-seg-replay"

        {:ok, recorded} =
          SettlementJournal.record_known_response(SettlementJournal.dispatching(gateway_id, 1), %{
            gateway_id: gateway_id,
            connector_id: "alpha",
            attempt: 1,
            smsc_id: "smsc-ok",
            status: status,
            observed_at_ms: 1
          })

        assert :ok = StateStoreJournal.write(store, recorded, 60_000)
        test = self()

        {worker, agent} =
          start_bound(config, "alpha",
            store: store,
            submit: fn envelope ->
              send(test, {:submitted, envelope})
              {:ok, "nope"}
            end
          )

        {_envelope, payload} = segment_payload(%{gateway_id: gateway_id})
        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        refute_received {:submitted, _}
        assert decision in Fake.events(agent)
        stop(worker, agent)
      end
    end

    test "unresolved dispatch and sent without known are quarantined without resubmit", %{
      config: config
    } do
      seeds = [
        {"gw-seg-unresolved",
         fn store ->
           record = SettlementJournal.dispatching("gw-seg-unresolved", 1)
           StateStoreJournal.write(store, record, 60_000)
         end},
        {"gw-seg-sent",
         fn store ->
           record = SettlementJournal.dispatching("gw-seg-sent", 1)

           {:ok, recorded} =
             SettlementJournal.record_outcome(
               record,
               {:sent, %{stage: :post_write, reason: :response_timeout}}
             )

           StateStoreJournal.write(store, recorded, 60_000)
         end}
      ]

      for {gateway_id, seed} <- seeds do
        {store, _} = journal_store()
        assert :ok = seed.(store)
        submits = Agent.start_link(fn -> 0 end) |> elem(1)

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ ->
                Agent.update(submits, &(&1 + 1))
                {:ok, "should-not-submit"}
              end,
              republish: republish_ok(agent)
            ]
          end)

        {_envelope, payload} = segment_payload(%{gateway_id: gateway_id, expires_at: @future})
        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        assert Agent.get(submits, & &1) == 0
        events = Fake.events(agent)

        assert {:republish, {:quarantine, _env, _ev}} = find(events, :republish)
        stop(worker, agent)
      end
    end

    test "single messages keep DLR on and off behavior", %{
      config: config
    } do
      for {dlr_enabled, expect_dlr?} <- [{true, true}, {false, false}] do
        {store, _} = journal_store()

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ -> {:ok, "smsc-ok"} end,
              dlr_enabled: dlr_enabled,
              dlr_publisher: dlr_publisher(agent, :ok)
            ]
          end)

        {_envelope, payload} = valid_payload(%{gateway_id: "gw-v2-settle"})
        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        events = Fake.events(agent)
        assert {:ack, 1, 1} in events

        if expect_dlr? do
          assert {:dlr_publish, "dlr.submit_sm_resp", _} = find(events, :dlr_publish)
          assert {:ok, record} = StateStoreJournal.read(store, "gw-v2-settle", 1)
          assert {:ok, known} = SettlementJournal.known_response(record)
          assert known["status"] == "ESME_ROK"
        else
          refute Enum.any?(events, &match?({:dlr_publish, _, _}, &1))
        end

        stop(worker, agent)
      end
    end

    test "DLR publish failure replays the journal without submit", %{
      config: config
    } do
      {store, _} = journal_store()
      submits = Agent.start_link(fn -> 0 end) |> elem(1)
      gateway_id = "gw-seg-dlr-fail"

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ ->
              Agent.update(submits, &(&1 + 1))
              {:ok, "smsc-ok"}
            end,
            dlr_enabled: true,
            dlr_publisher: dlr_publisher(agent, {:error, :unroutable})
          ]
        end)

      {_envelope, payload} = segment_payload(%{gateway_id: gateway_id})
      assert :ok = Fake.deliver(agent, payload)
      _ = ConnectorWorker.inflight(worker)
      assert Agent.get(submits, & &1) == 1
      events = Fake.events(agent)
      assert {:dlr_publish, "dlr.submit_sm_resp", _} = find(events, :dlr_publish)
      refute Enum.any?(events, &match?({:ack, _, _}, &1))
      assert {:ok, record} = StateStoreJournal.read(store, gateway_id, 1)
      assert {:ok, _} = SettlementJournal.known_response(record)
      stop(worker, agent)

      {worker2, agent2} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ ->
              Agent.update(submits, &(&1 + 1))
              {:ok, "should-not"}
            end,
            dlr_enabled: true,
            dlr_publisher: dlr_publisher(agent, :ok)
          ]
        end)

      assert :ok = Fake.deliver(agent2, payload)
      assert ConnectorWorker.inflight(worker2) == nil
      assert Agent.get(submits, & &1) == 1
      events2 = Fake.events(agent2)
      assert {:dlr_publish, "dlr.submit_sm_resp", _} = find(events2, :dlr_publish)
      assert {:ack, 1, 1} in events2
      stop(worker2, agent2)
    end
  end

  defmodule BlindStore do
    def put(table, key, value, ttl_ms), do: JournalStore.put(table, key, value, ttl_ms)
    def put_new(table, key, value, ttl_ms), do: JournalStore.put_new(table, key, value, ttl_ms)

    # Both racers read before either one creates the record.
    def fetch(table, key) do
      if :ets.insert_new(table, {{:read, self(), key}, true, 0}),
        do: :missing,
        else: JournalStore.fetch(table, key)
    end
  end

  defmodule AmbiguousStore do
    def put(_context, _key, _value, _ttl_ms), do: :ok
    def put_new(_context, _key, _value, _ttl_ms), do: {:ambiguous, :timeout}
    def fetch(_context, _key), do: :missing
  end

  defmodule RecordingLimiter do
    use GenServer

    def start_link(test), do: GenServer.start_link(__MODULE__, test)
    def init(test), do: {:ok, test}

    def handle_call(request, _from, test) do
      send(test, {:limiter, request})
      {:reply, :ok, test}
    end
  end

  describe "journal creation" do
    test "two workers racing on one message submit it once", %{config: config} do
      table = :ets.new(:race, [:set, :public])
      test = self()

      submit = fn env ->
        send(test, {:submitted, self(), env.gateway_id})

        receive do
          :answer -> {:ok, "smsc-race"}
        end
      end

      {first, agent} = start_bound(config, "alpha", store: {BlindStore, table}, submit: submit)

      {second, agent2} =
        start_bound(config, "alpha",
          store: {BlindStore, table},
          submit: submit,
          response_timeout_ms: 300,
          settle_margin_ms: 0
        )

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-race", expires_at: @future})
      assert :ok = Fake.deliver(agent, payload)
      assert_receive {:submitted, ^first, "gw-race"}
      assert :ok = Fake.deliver(agent2, payload)
      assert ConnectorWorker.inflight(second) != nil
      refute_received {:submitted, _, _}

      send(first, :answer)
      assert ConnectorWorker.inflight(first) == nil
      await(fn -> ConnectorWorker.inflight(second) == nil end)
      assert {:ack, 1, 1} in Fake.events(agent)
      assert {:ack, 1, 1} in Fake.events(agent2)
      refute_received {:submitted, _, _}
      stop(first, agent)
      stop(second, agent2)
    end

    test "an ambiguous creation does not send and leaves the message in the broker", %{
      config: config
    } do
      {worker, agent} =
        start_bound(config, "alpha",
          store: {AmbiguousStore, nil},
          submit: fn _ -> flunk("must not send") end
        )

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-amb", expires_at: @future})
      assert :ok = Fake.deliver(agent, payload)
      assert {:basic_deliver, ^payload, _} = ConnectorWorker.inflight(worker)
      refute Enum.any?(Fake.events(agent), &match?({kind, _, _} when kind == :ack, &1))
      stop(worker, agent)
    end
  end

  describe "a delivery handed over while the first submit awaits its response" do
    test "is not reported when the response arrives in time, for DLR on and off", %{
      config: config
    } do
      for {dlr_enabled, response, decision} <- [
            {false, {:ok, "smsc-late"}, :ack},
            {true, {:ok, "smsc-late"}, :ack},
            {false, {:error, {:submit_rejected, :ESME_RINVDSTADR}}, :reject}
          ] do
        {store, _} = journal_store()
        test = self()

        submit = fn _ ->
          send(test, :sending)

          receive do
            :answer -> response
          end
        end

        opts = fn agent ->
          [
            store: store,
            submit: submit,
            dlr_enabled: dlr_enabled,
            dlr_publisher: dlr_publisher(agent, :ok),
            republish: republish_ok(agent),
            response_timeout_ms: 300,
            settle_margin_ms: 0
          ]
        end

        {first, agent} = start_bound(config, "alpha", opts)
        {second, agent2} = start_bound(config, "alpha", opts)
        {_envelope, payload} = valid_payload(%{gateway_id: "gw-hand", expires_at: @future})
        assert :ok = Fake.deliver(agent, payload)
        assert_receive :sending
        assert :ok = Fake.deliver(agent2, payload)
        assert ConnectorWorker.inflight(second) != nil
        send(first, :answer)
        await(fn -> ConnectorWorker.inflight(second) == nil end)

        events = Fake.events(agent2)
        assert Enum.any?(events, &(is_tuple(&1) and elem(&1, 0) == decision))
        refute Enum.any?(events, &match?({:republish, _}, &1))
        refute Enum.any?(events, &match?({:dlr_publish, "dlr.submit_outcome", _}, &1))
        refute_received :sending
        stop(first, agent)
        stop(second, agent2)
      end
    end

    test "is quarantined only after the response time when no answer ever comes", %{
      config: config
    } do
      {store, _} = journal_store()
      first = SettlementJournal.dispatching("gw-lost", 1, System.system_time(:millisecond), nil)
      assert :ok = StateStoreJournal.write(store, first, 60_000)
      started = System.monotonic_time(:millisecond)

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ -> flunk("must not send") end,
            republish: republish_ok(agent),
            response_timeout_ms: 150,
            settle_margin_ms: 50
          ]
        end)

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-lost", expires_at: @future})
      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) != nil
      refute Enum.any?(Fake.events(agent), &match?({:republish, _}, &1))
      await(fn -> ConnectorWorker.inflight(worker) == nil end)
      assert System.monotonic_time(:millisecond) - started >= 190
      assert {:republish, {:quarantine, _, evidence}} = find(Fake.events(agent), :republish)
      assert evidence.reason == :unresolved_dispatch
      stop(worker, agent)
    end

    test "bind loss is handled at once and returns the delivery to the broker", %{config: config} do
      {store, _} = journal_store()
      first = SettlementJournal.dispatching("gw-wait", 1, System.system_time(:millisecond), nil)
      assert :ok = StateStoreJournal.write(store, first, 60_000)

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ -> flunk("must not send") end,
            republish: republish_ok(agent),
            response_timeout_ms: 60_000
          ]
        end)

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-wait", expires_at: @future})
      assert :ok = Fake.deliver(agent, payload)
      send(worker, {:smpp_bind_lost, "alpha", :tcp_closed})
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)
      assert {:close_channel, 1} in events
      refute Enum.any?(events, &match?({:ack, _, _}, &1))
      refute Enum.any?(events, &match?({:republish, _}, &1))
      assert {:ok, %{state: :dispatching}} = StateStoreJournal.read(store, "gw-wait", 1)
      stop(worker, agent)
    end
  end

  describe "temporary carrier errors" do
    test "throttled, full queue and unwritten submits retry past max_attempts", %{
      config: config
    } do
      for {result, reason, pause?} <- [
            {{:error, {:submit_rejected, :ESME_RTHROTTLED}}, "throttled", true},
            {{:error, {:submit_rejected, :ESME_RMSGQFUL}}, "queue_full", false},
            {{:error, :disconnected}, "disconnected", false},
            {{:error, :unbinding}, "unbinding", false}
          ] do
        {store, _} = journal_store()
        {:ok, limiter} = RecordingLimiter.start_link(self())

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ -> result end,
              republish: republish_ok(agent),
              limiter: limiter,
              dlr_enabled: true,
              dlr_publisher: dlr_publisher(agent, :ok)
            ]
          end)

        {_envelope, payload} =
          valid_payload(%{gateway_id: "gw-tmp", attempt: 3, max_attempts: 3, expires_at: @future})

        assert :ok = Fake.deliver(agent, payload)
        await(fn -> ConnectorWorker.inflight(worker) == nil end)
        events = Fake.events(agent)
        assert {:republish, {:retry, next}} = find(events, :republish)
        assert {next.attempt, next.max_attempts} == {4, 4}
        assert {:ack, 1, 1} in events
        refute Enum.any?(events, &match?({:dlr_publish, _, _}, &1))

        assert {:ok, %{state: :not_sent, evidence: %{"reason" => ^reason}}} =
                 StateStoreJournal.read(store, "gw-tmp", 3)

        assert_received {:limiter, {:acquire, _}}

        if pause?,
          do: assert_received({:limiter, :throttled}),
          else: refute_received({:limiter, :throttled})

        stop(worker, agent)
      end
    end

    test "a system error is retried up to max_attempts and then rejected", %{config: config} do
      result = {:error, {:submit_rejected, :ESME_RSYSERR}}

      for {attempt, retried?} <- [{1, true}, {2, true}, {3, false}] do
        {store, _} = journal_store()

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ -> result end,
              republish: republish_ok(agent),
              dlr_enabled: true,
              dlr_publisher: dlr_publisher(agent, :ok)
            ]
          end)

        {_envelope, payload} =
          valid_payload(%{gateway_id: "gw-sys", attempt: attempt, expires_at: @future})

        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        events = Fake.events(agent)

        if retried? do
          assert {:republish, {:retry, next}} = find(events, :republish)
          assert {next.attempt, next.max_attempts} == {attempt + 1, 3}
          refute Enum.any?(events, &match?({:dlr_publish, _, _}, &1))
        else
          assert {:reject, 1, 1, [requeue: false]} in events
          assert {:dlr_publish, "dlr.submit_sm_resp", _} = find(events, :dlr_publish)
          refute Enum.any?(events, &match?({:republish, _}, &1))
        end

        stop(worker, agent)
      end
    end
  end

  describe "validity" do
    test "an expired message is never sent, takes no rate and fails as VALIDITY_EXPIRED", %{
      config: config
    } do
      for attempt <- [1, 2] do
        {store, _} = journal_store()
        {:ok, limiter} = RecordingLimiter.start_link(self())

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ -> flunk("an expired message must not be sent") end,
              republish: republish_ok(agent),
              limiter: limiter,
              dlr_enabled: true,
              dlr_publisher: dlr_publisher(agent, :ok)
            ]
          end)

        {_envelope, payload} =
          valid_payload(%{gateway_id: "gw-old", attempt: attempt, expires_at: @past})

        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        events = Fake.events(agent)
        assert {:republish, {:quarantine, _, evidence}} = find(events, :republish)
        assert evidence.reason == :validity_expired
        assert {:dlr_publish, "dlr.submit_outcome", json} = find(events, :dlr_publish)

        assert %{"outcome" => "failed", "reason" => "VALIDITY_EXPIRED"} = :json.decode(json)
        assert {:ack, 1, 1} in events
        refute_received {:limiter, _}

        assert {:ok, %{state: :not_sent}} = StateStoreJournal.read(store, "gw-old", attempt)
        stop(worker, agent)
      end
    end

    test "a message turned away by the limiter as expired is not sent", %{config: config} do
      {store, _} = journal_store()
      {:ok, limiter} = SubmitLimiter.start_link(throughput: 0.001)
      assert SubmitLimiter.acquire(limiter) == :ok

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ -> flunk("must not send") end,
            republish: republish_ok(agent),
            limiter: limiter
          ]
        end)

      expires_at = DateTime.utc_now() |> DateTime.add(100, :millisecond) |> DateTime.to_iso8601()
      {_envelope, payload} = valid_payload(%{gateway_id: "gw-soon", expires_at: expires_at})
      assert :ok = Fake.deliver(agent, payload)
      await(fn -> ConnectorWorker.inflight(worker) == nil end)
      assert {:republish, {:quarantine, _, evidence}} = find(Fake.events(agent), :republish)
      assert evidence.reason == :validity_expired
      stop(worker, agent)
    end
  end

  defp await(fun, tries \\ 400) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("condition never held")
      true -> Process.sleep(5) && await(fun, tries - 1)
    end
  end

  defp dlr_publisher(agent, result) do
    fn routing_key, payload ->
      Fake.record(agent, {:dlr_publish, routing_key, payload})
      result
    end
  end

  defp start(config, id, fail_at \\ nil) do
    agent = Fake.start(fail_at)
    {:ok, worker} = start_one(config, id, Fake.connection(agent))
    {worker, agent}
  end

  defp start_bound(config, id, extra, fail_at \\ nil) do
    agent = Fake.start(fail_at)
    extra = if is_function(extra, 1), do: extra.(agent), else: extra
    {:ok, worker} = start_one(config, id, Fake.connection(agent), extra)
    send(worker, {:smpp_bound, id, :initial})
    _ = ConnectorWorker.inflight(worker)
    {worker, agent}
  end

  defp republish_ok(agent) do
    fn action ->
      Fake.record(agent, {:republish, action})
      :ok
    end
  end

  defp journal_store do
    table = :ets.new(:pr3d_journal, [:set, :public])
    {{JournalStore, table}, table}
  end

  defp valid_payload(overrides) do
    attributes =
      Map.merge(
        %{
          gateway_id: "gateway-1",
          connector_id: "alpha",
          attempt: 1,
          max_attempts: 3,
          enqueued_at: "2026-08-01T15:00:00Z",
          expires_at: @future,
          submit_sm: %{
            source_addr: "+12025550100",
            destination_addr: "+12025550101",
            short_message: "hello"
          }
        },
        overrides
      )

    {:ok, envelope} = Envelope.new(attributes)
    {:ok, payload} = Envelope.encode(envelope)
    {envelope, payload}
  end

  defp segment_payload(overrides) do
    valid_payload(Map.put_new(overrides, :segment, parent_segment()))
  end

  defp parent_segment do
    %{
      message_id: "message-parent",
      index: 1,
      count: 2
    }
  end

  defp v2_payload(message, envelope_overrides, submit_overrides \\ %{}) do
    submit =
      %{
        "source_addr" => "+12025550100",
        "destination_addr" => "+12025550101",
        "short_message_base64" => Base.encode64(message)
      }
      |> Map.merge(submit_overrides)

    %{
      "version" => 2,
      "gateway_id" => "gateway-1",
      "connector_id" => "alpha",
      "attempt" => 1,
      "max_attempts" => 3,
      "enqueued_at" => "2026-08-01T15:00:00Z",
      "expires_at" => "2099-01-01T00:00:00Z",
      "submit_sm" => submit
    }
    |> Map.merge(envelope_overrides)
    |> :json.encode()
    |> IO.iodata_to_binary()
  end

  defp start_pair(config) do
    agent = Fake.start()
    conn = Fake.connection(agent)
    {:ok, alpha} = start_one(config, "alpha", conn)
    {:ok, beta} = start_one(config, "beta", conn)
    {alpha, beta, agent}
  end

  defp start_one(config, connector_id, connection, extra \\ []) do
    ConnectorWorker.start_link(
      Keyword.merge(
        [
          config: config,
          client: Fake,
          connection: connection,
          connector_id: connector_id,
          name: nil
        ],
        extra
      )
    )
  end

  defp bind_both(alpha, beta) do
    send(alpha, {:smpp_bound, "alpha", :initial})
    _ = ConnectorWorker.inflight(alpha)
    send(beta, {:smpp_bound, "beta", :initial})
    _ = ConnectorWorker.inflight(beta)
  end

  defp find(events, kind, skip \\ 0) do
    events
    |> Enum.filter(&(is_tuple(&1) and elem(&1, 0) == kind))
    |> Enum.drop(skip)
    |> List.first() || flunk("missing #{kind}")
  end

  defp stop_pair(alpha, beta, agent) do
    if Process.alive?(alpha), do: GenServer.stop(alpha)
    if Process.alive?(beta), do: GenServer.stop(beta)
    Agent.stop(agent)
  end

  defp stop(worker, agent) do
    if Process.alive?(worker), do: GenServer.stop(worker)
    Agent.stop(agent)
  end
end
