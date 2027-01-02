defmodule JasminEx.Messaging.RabbitMQ.ConnectorWorkerRecoveryTest do
  use ExUnit.Case, async: true

  alias JasminEx.Messaging.Envelope
  alias JasminEx.Messaging.RabbitMQ.Config
  alias JasminEx.Messaging.RabbitMQ.ConnectorWorker
  alias JasminEx.Messaging.SettlementJournal
  alias JasminEx.Messaging.StateStoreJournal
  alias JasminEx.Smpp.SubmitLimiter

  defmodule Store do
    def start, do: {__MODULE__, :ets.new(:recovery_store, [:public])}
    def fail({_module, table}, operation), do: :ets.insert(table, {operation, true})
    def heal({_module, table}, operation), do: :ets.delete(table, operation)

    def fetch(table, key) do
      with :ok <- up(table, :fetch) do
        case :ets.lookup(table, key) do
          [{^key, value}] -> {:ok, value}
          [] -> :missing
        end
      end
    end

    def put(table, key, value, _ttl_ms) do
      with :ok <- up(table, :put) do
        :ets.insert(table, {key, value})
        :ok
      end
    end

    def put_new(table, key, value, _ttl_ms) do
      with :ok <- up(table, :put_new) do
        if :ets.insert_new(table, {key, value}), do: :ok, else: :exists
      end
    end

    defp up(table, operation) do
      if :ets.member(table, operation), do: {:error, :unavailable}, else: :ok
    end
  end

  defmodule Broker do
    def open_channel({test, switch}) do
      if :ets.member(switch, :down) do
        {:error, :disconnected}
      else
        pid = spawn(fn -> Process.sleep(:infinity) end)
        {:ok, %{pid: pid, test: test}}
      end
    end

    def qos(_channel, _opts), do: :ok

    def consume(channel, _queue, _consumer, _opts) do
      tag = "ctag-#{System.unique_integer([:positive])}"
      send(channel.test, {:consuming, channel, tag})
      {:ok, tag}
    end

    def cancel(_channel, _tag), do: :ok

    def close_channel(channel) do
      send(channel.test, {:closed, channel.pid})
      Process.exit(channel.pid, :kill)
      :ok
    end

    def ack(channel, tag), do: send(channel.test, {:ack, tag}) && :ok
    def reject(channel, tag, _opts), do: send(channel.test, {:reject, tag}) && :ok
    def declare_queue(_channel, _queue, _opts), do: {:ok, %{message_count: 0}}
  end

  defmodule Limiter do
    use GenServer
    def init(test), do: {:ok, test}

    def handle_call({:acquire, _expires_in_ms}, from, test) do
      send(test, {:acquiring, from})
      {:noreply, test}
    end
  end

  setup do
    switch = :ets.new(:broker_switch, [:public])
    %{store: Store.start(), switch: switch}
  end

  defp start(ctx, opts \\ []) do
    test = self()

    submit = fn envelope ->
      send(test, {:submit, envelope.gateway_id, self()})
      receive do: ({:answer, result} -> result)
    end

    defaults = [
      id: make_ref(),
      name: nil,
      client: Broker,
      connection: {test, ctx.switch},
      connector_id: "c1",
      store: ctx.store,
      submit: submit,
      recover_after_ms: 20,
      republish: &(send(test, {:republish, elem(&1, 0)}) && :ok),
      dlr_publisher: fn key, payload ->
        send(test, {:dlr, key, :json.decode(payload)})
        :ok
      end,
      config: Config.new!(enabled: true, host: "x", username: "u", password: "p")
    ]

    worker = start_supervised!({ConnectorWorker, Keyword.merge(defaults, opts)})
    {worker, bind(worker)}
  end

  defp bind(worker) do
    send(worker, {:smpp_bound, "c1", :initial})
    assert_receive {:consuming, channel, tag}
    %{channel: channel, tag: tag}
  end

  defp deliver(worker, consumer, gateway_id, delivery_tag, overrides \\ %{}) do
    attributes = %{
      gateway_id: gateway_id,
      connector_id: "c1",
      attempt: 1,
      max_attempts: 3,
      enqueued_at: "2026-08-01T15:00:00Z",
      expires_at: "2099-01-01T00:00:00Z",
      submit_sm: %{source_addr: "1", destination_addr: "2", short_message: "x"}
    }

    {:ok, envelope} = Envelope.new(Map.merge(attributes, overrides))
    {:ok, payload} = Envelope.encode(envelope)
    meta = %{delivery_tag: delivery_tag, redelivered: false, consumer_tag: consumer.tag}
    send(worker, {:basic_deliver, payload, meta})
    envelope
  end

  defp waiting(limiter), do: :queue.len(:sys.get_state(limiter).waiting)

  defp answer(pid, result), do: send(pid, {:answer, result})

  test "a delivery left behind a bind loss is given back and the worker resumes", ctx do
    {worker, consumer} = start(ctx)
    deliver(worker, consumer, "one", 1)
    assert_receive {:submit, "one", submitter}
    send(worker, {:smpp_bind_lost, "c1", :tcp_closed})
    deliver(worker, consumer, "two", 2)
    answer(submitter, {:unknown, :disconnected})

    assert_receive {:ack, 1}
    refute_receive {:submit, "two", _pid}, 50
    assert ConnectorWorker.inflight(worker) == nil

    consumer = bind(worker)
    deliver(worker, consumer, "three", 1)
    assert_receive {:submit, "three", submitter}
    answer(submitter, {:ok, "smsc-3"})
    assert_receive {:ack, 1}
  end

  test "a delivery from a replaced channel is ignored", ctx do
    {worker, old} = start(ctx)
    Process.exit(old.channel.pid, :kill)
    assert_receive {:consuming, _channel, _tag}
    deliver(worker, old, "stale", 7)
    refute_receive {:submit, "stale", _pid}, 50
    assert ConnectorWorker.inflight(worker) == nil
  end

  for operation <- [:fetch, :put_new] do
    test "a store outage on #{operation} delays the message without another bind", ctx do
      {worker, consumer} = start(ctx)
      Store.fail(ctx.store, unquote(operation))
      deliver(worker, consumer, "one", 1)
      refute_receive {:submit, _id, _pid}, 60
      Store.heal(ctx.store, unquote(operation))
      assert_receive {:submit, "one", submitter}
      answer(submitter, {:ok, "smsc-1"})
      assert_receive {:ack, 1}
      refute_receive {:submit, _id, _pid}, 50
    end
  end

  for {result, status, settled} <- [
        {{:ok, "smsc-1"}, "ESME_ROK", :ack},
        {{:error, {:submit_rejected, :ESME_RINVDSTADR}}, "ESME_RINVDSTADR", :reject}
      ] do
    test "an answer of #{status} is kept through a store outage and reported once", ctx do
      {worker, consumer} = start(ctx, dlr_enabled: true)
      deliver(worker, consumer, "one", 1)
      assert_receive {:submit, "one", submitter}
      Store.fail(ctx.store, :fetch)
      answer(submitter, unquote(Macro.escape(result)))
      refute_receive {:dlr, _key, _payload}, 60
      Store.heal(ctx.store, :fetch)
      assert_receive {:dlr, "dlr.submit_sm_resp", %{"status" => unquote(status)}}
      assert_receive {unquote(settled), 1}
      refute_receive {:dlr, _key, _payload}, 50
      refute_receive {:submit, _id, _pid}, 0
    end
  end

  test "an answer kept through a store outage survives a bind loss", ctx do
    {worker, consumer} = start(ctx, dlr_enabled: true)
    deliver(worker, consumer, "one", 1)
    assert_receive {:submit, "one", submitter}
    Store.fail(ctx.store, :fetch)
    answer(submitter, {:ok, "smsc-1"})
    send(worker, {:smpp_bind_lost, "c1", :tcp_closed})
    refute_receive {:dlr, _key, _payload}, 60
    Store.heal(ctx.store, :fetch)
    assert_receive {:dlr, "dlr.submit_sm_resp", %{"status" => "ESME_ROK"}}
    assert_receive {:ack, 1}
    refute_receive {:republish, _action}, 50
    bind(worker)
  end

  test "consuming resumes when the broker returns without another bind", ctx do
    {_worker, consumer} = start(ctx)
    :ets.insert(ctx.switch, {:down, true})
    Process.exit(consumer.channel.pid, :kill)
    refute_receive {:consuming, _channel, _tag}, 60
    :ets.delete(ctx.switch, :down)
    assert_receive {:consuming, _channel, _tag}
  end

  test "a worker that runs out of time leaves a message another worker is sending", ctx do
    limiter =
      start_supervised!(%{id: :limiter, start: {GenServer, :start_link, [Limiter, self()]}})

    options = [limiter: limiter, dlr_enabled: true, response_timeout_ms: 50, settle_margin_ms: 50]
    {first, consumer} = start(ctx, options)
    {second, other_consumer} = start(ctx, options)

    deliver(first, consumer, "one", 1)
    assert_receive {:acquiring, first_slot}
    deliver(second, other_consumer, "one", 2)
    assert_receive {:acquiring, second_slot}

    GenServer.reply(first_slot, :ok)
    assert_receive {:submit, "one", submitter}
    GenServer.reply(second_slot, :expired)
    refute_receive {:dlr, _key, _payload}, 40
    answer(submitter, {:ok, "smsc-1"})

    assert_receive {:dlr, "dlr.submit_sm_resp", %{"status" => "ESME_ROK"}}
    assert_receive {:ack, 1}
    assert_receive {:ack, 2}
    refute_receive {:dlr, "dlr.submit_outcome", _payload}, 50
    refute_receive {:republish, _action}, 0
    assert {:ok, record} = StateStoreJournal.read(ctx.store, "one", 1)
    assert {:ok, %{"status" => "ESME_ROK"}} = SettlementJournal.known_response(record)
  end

  test "an expired copy of a message that another copy is sending is dropped", ctx do
    limiter =
      start_supervised!(%{id: :limiter, start: {GenServer, :start_link, [Limiter, self()]}})

    {worker, consumer} = start(ctx, limiter: limiter, dlr_enabled: true)
    deliver(worker, consumer, "one", 1, %{enqueued_at: "2026-08-01T15:00:09Z"})
    assert_receive {:acquiring, slot}

    sending = SettlementJournal.dispatching("one", 1, 1, "2026-08-01T15:00:00Z")
    assert :ok = StateStoreJournal.create(ctx.store, sending, 60_000)
    GenServer.reply(slot, :expired)

    assert_receive {:ack, 1}
    refute_receive {:dlr, _key, _payload}, 50
    assert StateStoreJournal.read(ctx.store, "one", 1) == {:ok, sending}
  end

  describe "waiting for a slot" do
    setup ctx do
      limiter = start_supervised!({SubmitLimiter, throughput: 0.01})
      assert :ok = SubmitLimiter.acquire(limiter)
      {worker, consumer} = start(ctx, limiter: limiter, id: :waiting_worker)
      deliver(worker, consumer, "one", 1)
      assert {:basic_deliver, _payload, _meta} = ConnectorWorker.inflight(worker)
      %{limiter: limiter, worker: worker, consumer: consumer}
    end

    test "a bind loss gives the message back at once and frees the place in line", ctx do
      assert waiting(ctx.limiter) == 1
      send(ctx.worker, {:smpp_bind_lost, "c1", :tcp_closed})
      assert ConnectorWorker.inflight(ctx.worker) == nil
      channel = ctx.consumer.channel.pid
      assert_receive {:closed, ^channel}
      assert waiting(ctx.limiter) == 0
      refute_receive {:submit, _id, _pid}, 20
      assert StateStoreJournal.read(ctx.store, "one", 1) == :missing
      bind(ctx.worker)
    end

    test "a lost channel frees the place in line and consuming resumes", ctx do
      Process.exit(ctx.consumer.channel.pid, :kill)
      assert_receive {:consuming, _channel, _tag}
      assert ConnectorWorker.inflight(ctx.worker) == nil
      assert waiting(ctx.limiter) == 0
    end

    test "a shutdown closes the channel without waiting for the slot", ctx do
      channel = ctx.consumer.channel.pid
      assert :ok = stop_supervised(:waiting_worker)
      assert_receive {:closed, ^channel}
      assert waiting(ctx.limiter) == 0
      assert StateStoreJournal.read(ctx.store, "one", 1) == :missing
    end
  end

  test "a limiter restart does not lose the message that waited for it", ctx do
    name = :"limiter_#{System.unique_integer([:positive])}"
    limiter = start_supervised!({SubmitLimiter, name: name, throughput: 0.01})
    assert :ok = SubmitLimiter.acquire(limiter)
    {worker, consumer} = start(ctx, limiter: name)
    deliver(worker, consumer, "one", 1)
    assert {:basic_deliver, _payload, _meta} = ConnectorWorker.inflight(worker)
    Process.exit(limiter, :kill)
    assert_receive {:submit, "one", submitter}
    answer(submitter, {:ok, "smsc-1"})
    assert_receive {:ack, 1}
  end

  test "crash reports show neither the message nor the recipient", ctx do
    {worker, consumer} = start(ctx)
    Store.fail(ctx.store, :fetch)
    submit_sm = %{source_addr: "1", destination_addr: "5550100", short_message: "secret text"}
    deliver(worker, consumer, "one", 1, %{submit_sm: submit_sm})
    {:basic_deliver, payload, _meta} = delivery = ConnectorWorker.inflight(worker)

    status = %{state: :sys.get_state(worker), message: delivery, reason: :boom, log: [delivery]}

    shown =
      inspect(ConnectorWorker.format_status(status), limit: :infinity, printable_limit: :infinity)

    refute shown =~ payload
    refute shown =~ "5550100"
    refute shown =~ Base.encode64("secret text")
    assert shown =~ "delivery_tag: 1"
  end
end
