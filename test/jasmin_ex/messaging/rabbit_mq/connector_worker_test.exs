defmodule JasminEx.Messaging.RabbitMQ.ConnectorWorkerTest do
  use ExUnit.Case, async: true

  alias JasminEx.Billing.Admission
  alias JasminEx.Billing.Bill
  alias JasminEx.Billing.Fingerprint
  alias JasminEx.Messaging.{Envelope, SettlementJournal, StateStoreJournal}
  alias JasminEx.Messaging.RabbitMQ.{Config, Connection, ConnectorWorker}
  alias JasminEx.Routing
  alias JasminEx.Routing.Config, as: RoutingConfig
  alias JasminEx.Routing.ConnectorRef
  alias JasminEx.Routing.Router
  alias JasminEx.Smpp.ConnectorSupervisor.Instance
  alias JasminEx.Smpp.PDU.Tlv

  @future "2099-01-01T00:00:00Z"
  @past "2020-01-01T00:00:00Z"

  defmodule JournalStore do
    def put(table, key, value, ttl_ms) do
      true = :ets.insert(table, {key, value, ttl_ms})
      :ok
    end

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
      assert next.max_attempts == 3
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

  test "does not retry exhausted attempt or expired envelopes", %{config: config} do
    for {overrides, result} <- [
          {%{gateway_id: "gw-max", attempt: 3, max_attempts: 3, expires_at: @future},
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
    assert next.max_attempts == 3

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
      bill_id: "bill-parent",
      index: 1,
      count: 2,
      fingerprint_version: 1,
      fingerprint_digest_base64: Base.encode64(:binary.copy(<<1>>, 32))
    }

    {worker, agent} =
      start_bound(config, "alpha", fn agent ->
        [
          store: store,
          submit: fn env ->
            send(test, {:submitted, env})
            {:error, :disconnected}
          end,
          settle_segment: fn _, _, _, _ -> {:ok, :duplicate} end,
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
    assert retry_wire["version"] === 3
    assert retry_wire["segment"]["bill_id"] == "bill-parent"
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
      bill_id: "bill-parent",
      index: 2,
      count: 2,
      fingerprint_version: 1,
      fingerprint_digest_base64: Base.encode64(:binary.copy(<<1>>, 32))
    }

    {worker, agent} =
      start_bound(config, "alpha", fn agent ->
        [
          store: store,
          submit: fn env ->
            send(test, {:submitted, env})
            {:error, :disconnected}
          end,
          settle_segment: fn _, _, _, _ -> {:ok, :duplicate} end,
          republish: republish_ok(agent)
        ]
      end)

    {_envelope, payload} =
      valid_payload(%{
        gateway_id: "gw-child",
        attempt: 3,
        max_attempts: 3,
        expires_at: @future,
        segment: segment
      })

    assert :ok = Fake.deliver(agent, payload)
    assert ConnectorWorker.inflight(worker) == nil
    assert_received {:submitted, env}
    assert env.segment == segment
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

  test "channel down replaces stale classified work and quarantines unresolved redelivery", %{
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
    assert {:republish, {:quarantine, env, evidence}} = find(events, :republish)
    assert env.gateway_id == "gw-down-classified"
    assert evidence.reason == :unresolved_dispatch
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

    test "exhausted pre-write failure publishes a failed DLR submit_outcome", %{config: config} do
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
          expires_at: @future
        })

      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)
      refute Enum.any?(events, &match?({:dlr_publish, "dlr.submit_sm_resp", _}, &1))
      assert {:dlr_publish, "dlr.submit_outcome", outcome_payload} = find(events, :dlr_publish)
      decoded = :json.decode(outcome_payload)
      assert decoded["gateway_id"] == "gw-prewrite"
      assert decoded["outcome"] == "failed"
      assert decoded["reason"] == "disconnected"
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

  describe "v3 segment settlement" do
    test "persists known SMSC proof before ledger for accepted and rejected", %{config: config} do
      for {result, outcome, decision, status, dlr_enabled} <- [
            {{:ok, "smsc-ok"}, :accepted, {:ack, 1, 1}, "ESME_ROK", true},
            {{:ok, "smsc-ok"}, :accepted, {:ack, 1, 1}, "ESME_ROK", false},
            {{:error, {:submit_rejected, :ESME_RINVDESTADR}}, :rejected,
             {:reject, 1, 1, [requeue: false]}, "ESME_RINVDESTADR", true},
            {{:error, {:submit_rejected, :ESME_RINVDESTADR}}, :rejected,
             {:reject, 1, 1, [requeue: false]}, "ESME_RINVDESTADR", false}
          ] do
        {store, _} = journal_store()
        gateway_id = "gw-seg-known"

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ -> result end,
              settle_segment: settle_after_journal(agent, store, gateway_id, 1),
              dlr_enabled: dlr_enabled,
              dlr_publisher: dlr_publisher(agent, :ok)
            ]
          end)

        {_envelope, payload} = v3_payload(%{gateway_id: gateway_id})
        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        events = Fake.events(agent)

        assert {:segment_settle, "bill-parent", fingerprint, 1, ^outcome,
                {:sent, {:ok, known}, _evidence}} = find(events, :segment_settle)

        assert %Fingerprint{version: 1, digest: digest} = fingerprint
        assert digest == :binary.copy(<<7>>, 32)
        assert Base.encode64(digest) == digest_b64()
        assert known["status"] == status
        assert known["gateway_id"] == gateway_id
        assert decision in events
        settle_at = Enum.find_index(events, &match?({:segment_settle, _, _, _, _, _}, &1))
        done_at = Enum.find_index(events, &(&1 == decision))
        assert settle_at < done_at

        if dlr_enabled do
          assert {:dlr_publish, "dlr.submit_sm_resp", published} = find(events, :dlr_publish)
          published_map = :json.decode(published)
          assert published_map["message_id"] == "bill-parent"
          assert published_map["segment_index"] == 1
          assert published_map["total_segments"] == 2
          assert is_integer(published_map["dispatched_at_ms"])
          dlr_at = Enum.find_index(events, &match?({:dlr_publish, _, _}, &1))
          assert settle_at < dlr_at
          assert dlr_at < done_at
        else
          refute Enum.any?(events, &match?({:dlr_publish, _, _}, &1))
        end

        stop(worker, agent)
      end
    end

    test "unknown SMSC outcome settles uncertain without synthesizing known", %{config: config} do
      {store, _} = journal_store()
      gateway_id = "gw-seg-unknown"

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ -> {:unknown, :response_timeout} end,
            settle_segment: settle_after_journal(agent, store, gateway_id, 1),
            republish: republish_ok(agent)
          ]
        end)

      {_envelope, payload} = v3_payload(%{gateway_id: gateway_id, expires_at: @future})
      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      events = Fake.events(agent)

      assert {:segment_settle, "bill-parent", _fp, 1, :uncertain, {:sent, :none, evidence}} =
               find(events, :segment_settle)

      assert evidence["stage"] == "post_write"
      assert {:republish, {:quarantine, _env, _ev}} = find(events, :republish)
      settle_at = Enum.find_index(events, &match?({:segment_settle, _, _, _, _, _}, &1))
      republish_at = Enum.find_index(events, &match?({:republish, {:quarantine, _, _}}, &1))
      ack_at = Enum.find_index(events, &(&1 == {:ack, 1, 1}))
      assert settle_at < republish_at
      assert republish_at < ack_at
      assert {:ok, record} = StateStoreJournal.read(store, gateway_id, 1)
      assert SettlementJournal.known_response(record) == :none
      stop(worker, agent)
    end

    test "exhausted or expired pre-write settles rejected from journal proof", %{config: config} do
      for {overrides, result} <- [
            {%{gateway_id: "gw-seg-max", attempt: 3, max_attempts: 3, expires_at: @future},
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
              settle_segment: settle_after_journal(agent, store, gateway_id, overrides.attempt),
              republish: republish_ok(agent)
            ]
          end)

        {_envelope, payload} = v3_payload(overrides)
        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        events = Fake.events(agent)

        assert {:segment_settle, "bill-parent", _fp, 1, :rejected, {:not_sent, :none, evidence}} =
                 find(events, :segment_settle)

        assert evidence["stage"] == "pre_write"
        assert {:republish, {:quarantine, env, ev}} = find(events, :republish)
        assert env.gateway_id == gateway_id
        assert ev.stage == :pre_write
        refute Enum.any?(events, &match?({:republish, {:retry, _}}, &1))
        stop(worker, agent)
      end
    end

    test "retryable pre-write does not settle and republish failure does not refund", %{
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
              settle_segment: settle_record(agent),
              republish: fn action ->
                Fake.record(agent, {:republish, action})
                republish_result
              end
            ]
          end)

        {_envelope, payload} =
          v3_payload(%{
            gateway_id: "gw-seg-retry",
            attempt: 1,
            max_attempts: 3,
            expires_at: @future
          })

        assert :ok = Fake.deliver(agent, payload)
        _ = ConnectorWorker.inflight(worker)
        events = Fake.events(agent)
        refute Enum.any?(events, &match?({:segment_settle, _, _, _, _}, &1))
        assert {:republish, {:retry, next}} = find(events, :republish)
        assert next.attempt == 2
        assert next.segment.index == 1
        assert next.segment.bill_id == "bill-parent"
        assert next.segment.fingerprint_digest_base64 == digest_b64()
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

    test "known journal persist failure does not settle or ack", %{config: config} do
      table = :ets.new(:seg_ckpt_fail, [:set, :public])
      {:ok, script} = Agent.start_link(fn -> [:ok, {:error, :unavailable}] end)
      store = {ScriptedJournalStore, {table, script}}
      submits = Agent.start_link(fn -> 0 end) |> elem(1)

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ ->
              Agent.update(submits, &(&1 + 1))
              {:ok, "smsc-ok"}
            end,
            settle_segment: settle_record(agent)
          ]
        end)

      {_envelope, payload} = v3_payload(%{gateway_id: "gw-seg-ckpt"})
      assert :ok = Fake.deliver(agent, payload)
      _ = ConnectorWorker.inflight(worker)
      assert Agent.get(submits, & &1) == 1
      events = Fake.events(agent)
      refute Enum.any?(events, &match?({:segment_settle, _, _, _, _}, &1))
      refute Enum.any?(events, &match?({:ack, _, _}, &1))
      refute Enum.any?(events, &match?({:reject, _, _, _}, &1))
      assert {:ok, record} = StateStoreJournal.read(store, "gw-seg-ckpt", 1)
      assert record.state == :dispatching
      assert SettlementJournal.known_response(record) == :none
      stop(worker, agent)
    end

    test "ledger failure keeps known and replays settlement without resubmit", %{config: config} do
      for {result, outcome, status, decision} <- [
            {{:ok, "smsc-ok"}, :accepted, "ESME_ROK", {:ack, 1, 1}},
            {{:error, {:submit_rejected, :ESME_RINVDESTADR}}, :rejected, "ESME_RINVDESTADR",
             {:reject, 1, 1, [requeue: false]}}
          ] do
        {store, _} = journal_store()
        submits = Agent.start_link(fn -> 0 end) |> elem(1)
        {:ok, script} = Agent.start_link(fn -> [{:error, :unavailable}] end)
        gateway_id = "gw-seg-ledger"

        extra = fn agent ->
          [
            store: store,
            submit: fn _ ->
              Agent.update(submits, &(&1 + 1))
              result
            end,
            settle_segment: settle_script(agent, script)
          ]
        end

        {worker, agent} = start_bound(config, "alpha", extra)
        {_envelope, payload} = v3_payload(%{gateway_id: gateway_id})
        assert :ok = Fake.deliver(agent, payload)
        _ = ConnectorWorker.inflight(worker)
        assert Agent.get(submits, & &1) == 1
        events = Fake.events(agent)
        assert {:segment_settle, "bill-parent", _fp, 1, ^outcome} = find(events, :segment_settle)
        refute Enum.any?(events, &match?({:ack, _, _}, &1))
        refute Enum.any?(events, &match?({:reject, _, _, _}, &1))
        assert {:ok, record} = StateStoreJournal.read(store, gateway_id, 1)
        assert {:ok, known} = SettlementJournal.known_response(record)
        assert known["status"] == status
        stop(worker, agent)

        {worker2, agent2} = start_bound(config, "alpha", extra)
        assert :ok = Fake.deliver(agent2, payload)
        assert ConnectorWorker.inflight(worker2) == nil
        assert Agent.get(submits, & &1) == 1
        events2 = Fake.events(agent2)

        assert {:segment_settle, "bill-parent", _fp2, 1, ^outcome} =
                 find(events2, :segment_settle)

        assert decision in events2
        stop(worker2, agent2)
      end
    end

    test "billing_conflict keeps known without resend or ack", %{config: config} do
      {store, _} = journal_store()
      submits = Agent.start_link(fn -> 0 end) |> elem(1)

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ ->
              Agent.update(submits, &(&1 + 1))
              {:ok, "smsc-ok"}
            end,
            settle_segment: settle_record(agent, {:error, :billing_conflict})
          ]
        end)

      {_envelope, payload} = v3_payload(%{gateway_id: "gw-seg-conflict"})
      assert :ok = Fake.deliver(agent, payload)
      _ = ConnectorWorker.inflight(worker)
      assert Agent.get(submits, & &1) == 1
      assert Process.alive?(worker)
      events = Fake.events(agent)
      assert {:segment_settle, "bill-parent", _fp, 1, :accepted} = find(events, :segment_settle)
      refute Enum.any?(events, &match?({:ack, _, _}, &1))
      assert {:ok, record} = StateStoreJournal.read(store, "gw-seg-conflict", 1)
      assert {:ok, _known} = SettlementJournal.known_response(record)
      stop(worker, agent)
    end

    test "missing settle_segment fails closed without a fresh submit", %{config: config} do
      {store, _} = journal_store()
      submits = Agent.start_link(fn -> 0 end) |> elem(1)
      test = self()

      {worker, agent} =
        start_bound(config, "alpha",
          store: store,
          submit: fn env ->
            Agent.update(submits, &(&1 + 1))
            send(test, {:submitted, env})
            {:ok, "smsc-ok"}
          end
        )

      {_envelope, payload} = v3_payload(%{gateway_id: "gw-seg-missing"})
      assert :ok = Fake.deliver(agent, payload)
      assert {:basic_deliver, ^payload, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker)
      refute_received {:submitted, _}
      assert Agent.get(submits, & &1) == 0
      assert StateStoreJournal.read(store, "gw-seg-missing", 1) == :missing
      refute Enum.any?(Fake.events(agent), &match?({:ack, _, _}, &1))
      stop(worker, agent)

      record = SettlementJournal.dispatching("gw-seg-known-missing", 1)

      {:ok, recorded} =
        SettlementJournal.record_known_response(record, %{
          gateway_id: "gw-seg-known-missing",
          connector_id: "alpha",
          attempt: 1,
          smsc_id: "smsc-ok",
          status: :ESME_ROK,
          observed_at_ms: 1
        })

      assert :ok = StateStoreJournal.write(store, recorded, 60_000)
      {_envelope, payload2} = v3_payload(%{gateway_id: "gw-seg-known-missing"})

      {worker2, agent2} =
        start_bound(config, "alpha",
          store: store,
          submit: fn env ->
            Agent.update(submits, &(&1 + 1))
            send(test, {:submitted, env})
            {:ok, "nope"}
          end
        )

      assert :ok = Fake.deliver(agent2, payload2)
      assert {:basic_deliver, ^payload2, %{delivery_tag: 1}} = ConnectorWorker.inflight(worker2)
      refute_received {:submitted, _}
      assert Agent.get(submits, & &1) == 0
      assert {:ok, kept} = StateStoreJournal.read(store, "gw-seg-known-missing", 1)
      assert {:ok, _} = SettlementJournal.known_response(kept)
      refute Enum.any?(Fake.events(agent2), &match?({:ack, _, _}, &1))
      stop(worker2, agent2)
    end

    test "unresolved dispatch and sent without known settle uncertain without resubmit", %{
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
              settle_segment: settle_after_journal(agent, store, gateway_id, 1),
              republish: republish_ok(agent)
            ]
          end)

        {_envelope, payload} = v3_payload(%{gateway_id: gateway_id, expires_at: @future})
        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        assert Agent.get(submits, & &1) == 0
        events = Fake.events(agent)

        assert {:segment_settle, "bill-parent", _fp, 1, :uncertain, {_state, :none, _evidence}} =
                 find(events, :segment_settle)

        refute Enum.any?(events, &match?({:segment_settle, _, _, _, :accepted, _}, &1))
        assert {:republish, {:quarantine, _env, _ev}} = find(events, :republish)
        stop(worker, agent)
      end
    end

    test "duplicate and late_ignored settlement finish without resubmit", %{config: config} do
      for result <- [{:ok, :duplicate}, {:ok, :late_ignored}] do
        {store, _} = journal_store()
        submits = Agent.start_link(fn -> 0 end) |> elem(1)

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ ->
                Agent.update(submits, &(&1 + 1))
                {:ok, "smsc-ok"}
              end,
              settle_segment: settle_record(agent, result)
            ]
          end)

        {_envelope, payload} = v3_payload(%{gateway_id: "gw-seg-dup"})
        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        assert Agent.get(submits, & &1) == 1
        events = Fake.events(agent)
        assert {:segment_settle, "bill-parent", _fp, 1, :accepted} = find(events, :segment_settle)
        assert {:ack, 1, 1} in events
        stop(worker, agent)
      end
    end

    test "legacy v2 never calls settle_segment and keeps DLR on and off behavior", %{
      config: config
    } do
      for {dlr_enabled, expect_dlr?} <- [{true, true}, {false, false}] do
        {store, _} = journal_store()

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ -> {:ok, "smsc-ok"} end,
              settle_segment: settle_record(agent),
              dlr_enabled: dlr_enabled,
              dlr_publisher: dlr_publisher(agent, :ok)
            ]
          end)

        {_envelope, payload} = valid_payload(%{gateway_id: "gw-v2-settle"})
        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        events = Fake.events(agent)
        refute Enum.any?(events, &match?({:segment_settle, _, _, _, _}, &1))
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

    test "DLR publish failure after settlement replays journal and ledger without submit", %{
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
            settle_segment: settle_record(agent),
            dlr_enabled: true,
            dlr_publisher: dlr_publisher(agent, {:error, :unroutable})
          ]
        end)

      {_envelope, payload} = v3_payload(%{gateway_id: gateway_id})
      assert :ok = Fake.deliver(agent, payload)
      _ = ConnectorWorker.inflight(worker)
      assert Agent.get(submits, & &1) == 1
      events = Fake.events(agent)
      assert {:segment_settle, "bill-parent", _fp, 1, :accepted} = find(events, :segment_settle)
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
            settle_segment: settle_record(agent),
            dlr_enabled: true,
            dlr_publisher: dlr_publisher(agent, :ok)
          ]
        end)

      assert :ok = Fake.deliver(agent2, payload)
      assert ConnectorWorker.inflight(worker2) == nil
      assert Agent.get(submits, & &1) == 1
      events2 = Fake.events(agent2)
      assert {:segment_settle, "bill-parent", _fp2, 1, :accepted} = find(events2, :segment_settle)
      assert {:dlr_publish, "dlr.submit_sm_resp", _} = find(events2, :dlr_publish)
      assert {:ack, 1, 1} in events2
      stop(worker2, agent2)
    end

    test "malformed, unsupported, or crashing settle_segment fails closed", %{config: config} do
      for settle <- [
            fn _bill, _fp, _index, _outcome -> :ok end,
            fn _bill, _fp, _index, _outcome -> {:ok} end,
            fn _bill, _fp, _index, _outcome -> raise "boom" end,
            fn _bill, _fp, _index, _outcome -> exit(:boom) end
          ] do
        {store, _} = journal_store()
        submits = Agent.start_link(fn -> 0 end) |> elem(1)

        {worker, agent} =
          start_bound(config, "alpha",
            store: store,
            submit: fn _ ->
              Agent.update(submits, &(&1 + 1))
              {:ok, "smsc-ok"}
            end,
            settle_segment: settle
          )

        {_envelope, payload} = v3_payload(%{gateway_id: "gw-seg-bad"})
        assert :ok = Fake.deliver(agent, payload)
        _ = ConnectorWorker.inflight(worker)
        assert Process.alive?(worker)
        assert Agent.get(submits, & &1) == 1
        refute Enum.any?(Fake.events(agent), &match?({:ack, _, _}, &1))
        assert {:ok, record} = StateStoreJournal.read(store, "gw-seg-bad", 1)
        assert {:ok, _} = SettlementJournal.known_response(record)
        stop(worker, agent)
      end
    end
  end

  describe "production Router settlement" do
    @describetag :tmp_dir

    test "injected production callback retains, refunds once, and holds uncertain", %{
      tmp_dir: tmp_dir,
      config: config
    } do
      for {result, outcome, balance, quota, decision} <- [
            {{:ok, "smsc-ok"}, :accepted, 300, 3, {:ack, 1, 1}},
            {{:error, {:submit_rejected, :ESME_RINVDESTADR}}, :rejected, 400, 4,
             {:reject, 1, 1, [requeue: false]}},
            {{:unknown, :response_timeout}, :uncertain, 300, 3, {:ack, 1, 1}}
          ] do
        {router, _routing} = start_production_router(tmp_dir, file: "routing-#{outcome}.json")
        {admission, reservation, segment} = admit_segments(router, "bill-#{outcome}")
        settle = production_settle_segment(router)
        {store, _} = journal_store()
        submits = Agent.start_link(fn -> 0 end) |> elem(1)
        gateway_id = "gw-prod-#{outcome}"

        {worker, agent} =
          start_bound(config, "alpha", fn agent ->
            [
              store: store,
              submit: fn _ ->
                Agent.update(submits, &(&1 + 1))
                result
              end,
              settle_segment: settle,
              republish: republish_ok(agent)
            ]
          end)

        {_envelope, payload} =
          valid_payload(%{
            gateway_id: gateway_id,
            expires_at: @future,
            segment: segment
          })

        assert :ok = Fake.deliver(agent, payload)
        assert ConnectorWorker.inflight(worker) == nil
        assert Agent.get(submits, & &1) == 1
        assert decision in Fake.events(agent)
        snap = Routing.snapshot(router)
        assert snap.users["u1"].balance_minor == balance
        assert snap.users["u1"].submit_quota == quota
        assert snap.reservations[admission.bill.bill_id].ledger.outcomes[1] == outcome
        assert reservation.fingerprint.digest != :binary.copy(<<7>>, 32)
        stop(worker, agent)
      end
    end

    test "snapshot failure withholds ACK then recovery settles without another send", %{
      tmp_dir: tmp_dir,
      config: config
    } do
      for {result, outcome, balance, quota, decision} <- [
            {{:ok, "smsc-ok"}, :accepted, 300, 3, {:ack, 1, 1}},
            {{:error, {:submit_rejected, :ESME_RINVDESTADR}}, :rejected, 400, 4,
             {:reject, 1, 1, [requeue: false]}}
          ] do
        {router, routing} =
          start_production_router(tmp_dir,
            file: "routing-fail-#{outcome}.json",
            file_ops: ProductionSnapshotOps
          )

        {_admission, _reservation, segment} = admit_segments(router, "bill-fail-#{outcome}")
        before = Routing.snapshot(router)
        settle = production_settle_segment(router)
        {store, _} = journal_store()
        submits = Agent.start_link(fn -> 0 end) |> elem(1)
        gateway_id = "gw-fail-#{outcome}"
        dir = Path.dirname(routing.snapshot_path)
        ProductionSnapshotOps.fail_dir!(dir)
        on_exit(fn -> ProductionSnapshotOps.clear_dir!(dir) end)

        extra = fn agent ->
          [
            store: store,
            submit: fn _ ->
              Agent.update(submits, &(&1 + 1))
              result
            end,
            settle_segment: settle,
            republish: republish_ok(agent)
          ]
        end

        {worker, agent} = start_bound(config, "alpha", extra)

        {_envelope, payload} =
          valid_payload(%{
            gateway_id: gateway_id,
            expires_at: @future,
            segment: segment
          })

        assert :ok = Fake.deliver(agent, payload)
        _ = ConnectorWorker.inflight(worker)
        assert Agent.get(submits, & &1) == 1
        events = Fake.events(agent)
        refute Enum.any?(events, &match?({:ack, _, _}, &1))
        refute Enum.any?(events, &match?({:reject, _, _, _}, &1))
        assert {:ok, record} = StateStoreJournal.read(store, gateway_id, 1)
        assert {:ok, _known} = SettlementJournal.known_response(record)

        assert Routing.snapshot(router).users["u1"].balance_minor ==
                 before.users["u1"].balance_minor

        assert Routing.snapshot(router).users["u1"].submit_quota ==
                 before.users["u1"].submit_quota

        stop(worker, agent)

        ProductionSnapshotOps.clear_dir!(dir)
        {worker2, agent2} = start_bound(config, "alpha", extra)
        assert :ok = Fake.deliver(agent2, payload)
        assert ConnectorWorker.inflight(worker2) == nil
        assert Agent.get(submits, & &1) == 1
        assert decision in Fake.events(agent2)
        snap = Routing.snapshot(router)
        assert snap.users["u1"].balance_minor == balance
        assert snap.users["u1"].submit_quota == quota
        assert snap.reservations["bill-fail-#{outcome}"].ledger.outcomes[1] == outcome
        stop(worker2, agent2)

        {worker3, agent3} = start_bound(config, "alpha", extra)
        assert :ok = Fake.deliver(agent3, payload)
        assert ConnectorWorker.inflight(worker3) == nil
        assert Agent.get(submits, & &1) == 1
        assert decision in Fake.events(agent3)
        again = Routing.snapshot(router)
        assert again.users["u1"].balance_minor == balance
        assert again.users["u1"].submit_quota == quota
        stop(worker3, agent3)
      end
    end

    test "legacy v2 never calls production settlement", %{tmp_dir: tmp_dir, config: config} do
      {router, _routing} = start_production_router(tmp_dir, file: "routing-v2.json")
      {_admission, _reservation, _segment} = admit_segments(router, "bill-legacy")
      before = Routing.snapshot(router)
      settle = production_settle_segment(router)
      {store, _} = journal_store()
      submits = Agent.start_link(fn -> 0 end) |> elem(1)

      {worker, agent} =
        start_bound(config, "alpha", fn agent ->
          [
            store: store,
            submit: fn _ ->
              Agent.update(submits, &(&1 + 1))
              {:ok, "smsc-ok"}
            end,
            settle_segment: settle,
            republish: republish_ok(agent)
          ]
        end)

      {_envelope, payload} = valid_payload(%{gateway_id: "gw-v2-prod", expires_at: @future})
      assert :ok = Fake.deliver(agent, payload)
      assert ConnectorWorker.inflight(worker) == nil
      assert Agent.get(submits, & &1) == 1
      assert {:ack, 1, 1} in Fake.events(agent)

      assert Routing.snapshot(router).users["u1"].balance_minor ==
               before.users["u1"].balance_minor

      assert Routing.snapshot(router).users["u1"].submit_quota == before.users["u1"].submit_quota
      assert Routing.snapshot(router).reservations["bill-legacy"].ledger.outcomes == %{}
      stop(worker, agent)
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
          expires_at: "2026-08-02T15:00:00Z",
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

  defp v3_payload(overrides) do
    valid_payload(Map.put_new(overrides, :segment, segment_bind()))
  end

  defp segment_bind do
    %{
      bill_id: "bill-parent",
      index: 1,
      count: 2,
      fingerprint_version: 1,
      fingerprint_digest_base64: digest_b64()
    }
  end

  defp digest_b64, do: Base.encode64(:binary.copy(<<7>>, 32))

  defp settle_record(agent, result \\ {:ok, :duplicate}) do
    fn bill_id, fingerprint, index, outcome ->
      Fake.record(agent, {:segment_settle, bill_id, fingerprint, index, outcome})
      result
    end
  end

  defp settle_script(agent, script) do
    fn bill_id, fingerprint, index, outcome ->
      Fake.record(agent, {:segment_settle, bill_id, fingerprint, index, outcome})

      Agent.get_and_update(script, fn
        [result | rest] -> {result, rest}
        [] -> {{:ok, :duplicate}, []}
      end)
    end
  end

  defp settle_after_journal(agent, store, gateway_id, attempt, result \\ {:ok, :duplicate}) do
    fn bill_id, fingerprint, index, outcome ->
      journal =
        case StateStoreJournal.read(store, gateway_id, attempt) do
          {:ok, record} ->
            {record.state, SettlementJournal.known_response(record), record.evidence}

          other ->
            other
        end

      Fake.record(agent, {:segment_settle, bill_id, fingerprint, index, outcome, journal})
      result
    end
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

  defp production_settle_segment(router) do
    opts =
      production_connector_config(1111)
      |> Keyword.put(:messaging, production_messaging())
      |> Keyword.put(:router, router)

    assert {:ok, {_flags, [_forwarder, _client, worker]}} = Instance.init(opts)
    assert {Instance, :start_worker, [worker_opts, "connector-1111"]} = worker.start
    settle = worker_opts[:settle_segment]
    assert is_function(settle, 4)
    settle
  end

  defp start_production_router(tmp_dir, opts) do
    config =
      RoutingConfig.new(
        snapshot_path: Path.join(tmp_dir, Keyword.get(opts, :file, "routing-v1.json")),
        file_ops: Keyword.get(opts, :file_ops)
      )

    router = start_supervised!({Router, name: nil, config: config}, id: make_ref())
    {:ok, group} = Routing.put_group(router, gid: "ops")

    {:ok, _} =
      Routing.put_user(router,
        uid: "u1",
        username: "alice",
        secret: "s3cret",
        group: group,
        balance_minor: 500,
        submit_quota: 5
      )

    {:ok, connector} = ConnectorRef.new("smpp-t")

    {:ok, _} =
      Routing.put_route(router,
        kind: :static,
        order: 10,
        connector: connector,
        filters: [],
        rate_minor: 100,
        precharge_percent: 10
      )

    {router, config}
  end

  defp admit_segments(router, bill_id) do
    {:ok, bill} =
      Bill.new(
        bill_id: bill_id,
        uid: "u1",
        route_order: 10,
        rate_minor: 100,
        precharge_percent: 10,
        segment_count: 2
      )

    {:ok, admission} = Admission.new(bill: bill, ttl_ms: 86_400_000)
    assert {:ok, reservation} = Routing.admit_segments(router, admission)
    fingerprint = reservation.fingerprint
    refute fingerprint.digest == :binary.copy(<<7>>, 32)

    segment = %{
      bill_id: bill_id,
      index: 1,
      count: 2,
      fingerprint_version: 1,
      fingerprint_digest_base64: Base.encode64(fingerprint.digest)
    }

    {admission, reservation, segment}
  end

  defp production_messaging do
    [
      enabled: true,
      host: "broker.example",
      username: "app",
      password: "secret",
      queue_prefix: "jasmin.work"
    ]
  end

  defp production_connector_config(port) do
    [
      connector_id: "connector-#{port}",
      host: ~c"localhost",
      port: port,
      system_id: "user",
      password: "pw",
      system_type: "type",
      bind_as: :transmitter,
      heartbeat_ms: 10_000,
      response_timeout_ms: 100,
      reconnect_base_ms: 5,
      reconnect_cap_ms: 5,
      reconnect_jitter: false
    ]
  end
end
