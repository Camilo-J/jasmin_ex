defmodule JasminEx.Messaging.RabbitMQ.SubmitWindowE2ETest do
  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag timeout: 120_000

  alias JasminEx.Application, as: JasminApp
  alias JasminEx.Messaging.Envelope
  alias JasminEx.Messaging.RabbitMQ.{Config, Connection, Publisher}
  alias JasminEx.RabbitMQHarness
  alias JasminEx.Smpp.FakeSMSC
  alias JasminEx.StateStoreHarness

  @response_delay_ms 100

  setup do
    broker = RabbitMQHarness.new()
    :ok = RabbitMQHarness.start!(broker)
    on_exit(fn -> RabbitMQHarness.stop!(broker) end)

    state_store = StateStoreHarness.start!()
    on_exit(fn -> StateStoreHarness.stop!(state_store) end)

    env = Map.new(RabbitMQHarness.compose_environment(broker))

    messaging = [
      enabled: true,
      host: "127.0.0.1",
      port: RabbitMQHarness.port(broker),
      username: env["RABBITMQ_TEST_USER"],
      password: env["RABBITMQ_TEST_PASSWORD"]
    ]

    store_config = [
      host: "127.0.0.1",
      port: state_store.port,
      password:
        Map.fetch!(
          Map.new(StateStoreHarness.compose_environment(state_store)),
          "STATE_STORE_TEST_PASSWORD"
        ),
      prefix: "window-#{System.unique_integer([:positive])}"
    ]

    original =
      for key <- [:messaging, :state_store],
          into: %{},
          do: {key, Application.get_env(:jasmin_ex, key, :unset)}

    :ok = Application.stop(:jasmin_ex)
    Application.put_env(:jasmin_ex, :messaging, messaging)
    Application.put_env(:jasmin_ex, :state_store, store_config)

    on_exit(fn ->
      Enum.each(original, fn
        {key, :unset} -> Application.delete_env(:jasmin_ex, key)
        {key, value} -> Application.put_env(:jasmin_ex, key, value)
      end)

      {:ok, _} = Application.ensure_all_started(:jasmin_ex)
    end)

    {:ok, messaging: messaging, store_config: store_config}
  end

  test "a window of 10 is several times faster than 1 and a rate limit holds", context do
    window_one = measure(context, 30, submit_window: 1)
    window_ten = measure(context, 100, submit_window: 10)
    limited = measure(context, 60, submit_window: 10, submit_throughput: 20)

    IO.puts(
      "\nsubmit rate, SMSC answering after #{@response_delay_ms} ms: " <>
        "window 1 = #{round1(window_one)}/s, window 10 = #{round1(window_ten)}/s, " <>
        "window 10 limited to 20/s = #{round1(limited)}/s"
    )

    assert window_one <= 1_000 / @response_delay_ms
    assert window_ten >= 4 * window_one
    assert limited >= 17 and limited <= 21
  end

  defp measure(context, count, connector_opts) do
    connector_id = "window-#{System.unique_integer([:positive])}"

    {:ok, port, smsc} =
      FakeSMSC.start_link(script: %{submit_sm: {:delay_reply, @response_delay_ms}})

    ref = FakeSMSC.subscribe_pdus(smsc)
    publish!(context.messaging, connector_id, count)

    connector =
      [
        connector_id: connector_id,
        host: ~c"127.0.0.1",
        port: port,
        system_id: "user",
        password: "pw",
        system_type: "type",
        bind_as: :transceiver,
        messaging: context.messaging
      ] ++ connector_opts

    children =
      JasminApp.children(
        state_store: context.store_config,
        messaging: context.messaging,
        smpp_connectors: [connector]
      )

    {:ok, app} = Supervisor.start_link(children, strategy: :one_for_one)
    times = for _ <- 1..count, do: submit_time(ref)

    # Every message is sent exactly once.
    refute_receive {:fake_smsc_pdu, ^ref, %{command: :submit_sm}}, 500
    Supervisor.stop(app)
    GenServer.stop(smsc)

    (count - 1) * 1_000 / (List.last(times) - hd(times))
  end

  defp submit_time(ref) do
    assert_receive {:fake_smsc_pdu, ^ref, %{command: :submit_sm}}, 15_000
    System.monotonic_time(:millisecond)
  end

  defp publish!(messaging, connector_id, count) do
    config = Config.new!(messaging)
    {:ok, connection} = Connection.start_link(config: config, name: nil)

    {:ok, publisher} =
      Publisher.start_link(config: config, connection_server: connection, name: nil)

    wait_connected(connection)

    for index <- 1..count do
      {:ok, envelope} =
        Envelope.new(%{
          gateway_id: "#{connector_id}-#{index}",
          connector_id: connector_id,
          attempt: 1,
          max_attempts: 3,
          enqueued_at: DateTime.to_iso8601(DateTime.utc_now()),
          expires_at: "2099-01-01T00:00:00Z",
          submit_sm: %{source_addr: "1616", destination_addr: "21200000", short_message: "hi"}
        })

      {:ok, payload} = Envelope.encode(envelope)
      :ok = Publisher.publish(publisher, connector_id, payload)
    end

    GenServer.stop(publisher)
    GenServer.stop(connection)
  end

  defp wait_connected(connection, tries \\ 400) do
    case Connection.get(connection) do
      {:ok, _} ->
        :ok

      _ when tries > 0 ->
        Process.sleep(25)
        wait_connected(connection, tries - 1)
    end
  end

  defp round1(value), do: Float.round(value * 1.0, 1)
end
