defmodule JasminEx.Dlr.CorrelationGroupE2ETest do
  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag timeout: 120_000

  alias JasminEx.Application, as: JasminApp
  alias JasminEx.Dlr.Map, as: DlrMap
  alias JasminEx.Dlr.Readiness
  alias JasminEx.FakeDlrEndpoint
  alias JasminEx.HttpApi.Supervisor, as: HttpSupervisor
  alias JasminEx.Messaging.RabbitMQ.{Client, Config, ConnectorWorker, Publisher, WorkQueue}
  alias JasminEx.RabbitMQHarness
  alias JasminEx.Routing
  alias JasminEx.Routing.{ConnectorRef, Filter, Router}
  alias JasminEx.Smpp.FakeSMSC
  alias JasminEx.Smpp.PDU
  alias JasminEx.Smpp.PDU.Body
  alias JasminEx.StateStore.Config, as: StoreConfig
  alias JasminEx.StateStore.Redix, as: Store
  alias JasminEx.StateStoreHarness

  @tag :tmp_dir
  test "a receipt on another connector of the group reaches its message", %{tmp_dir: tmp_dir} do
    broker = RabbitMQHarness.new()
    :ok = RabbitMQHarness.start!(broker)
    on_exit(fn -> RabbitMQHarness.stop!(broker) end)

    state_store = StateStoreHarness.start!()
    on_exit(fn -> StateStoreHarness.stop!(state_store) end)

    {:ok, port_a, smsc_a} = FakeSMSC.start_link()
    {:ok, port_b, smsc_b} = FakeSMSC.start_link()
    on_exit(fn -> safe_stop(smsc_a, &GenServer.stop/1) end)
    on_exit(fn -> safe_stop(smsc_b, &GenServer.stop/1) end)
    submits = FakeSMSC.subscribe_pdus(smsc_a)
    receipts = FakeSMSC.subscribe_pdus(smsc_b)

    {:ok, endpoint} = FakeDlrEndpoint.start_link(script: [{:reply, 200, "ACK/Jasmin"}])
    on_exit(fn -> FakeDlrEndpoint.stop(endpoint) end)

    env = Map.new(RabbitMQHarness.compose_environment(broker))
    prefix = "jasmin_ex.dlr.group.#{System.unique_integer([:positive])}"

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
      prefix: prefix
    ]

    connector = fn id, port ->
      [
        connector_id: id,
        host: ~c"127.0.0.1",
        port: port,
        system_id: "user",
        password: "pw",
        system_type: "type",
        bind_as: :transceiver,
        dlr_correlation_group: "shared-account",
        messaging: messaging
      ]
    end

    declare_mt_queue!(messaging, "group-a")
    declare_mt_queue!(messaging, "group-b")

    original =
      for key <- [:messaging, :state_store],
          into: %{},
          do: {key, Application.get_env(:jasmin_ex, key, :unset)}

    assert :ok = Application.stop(:jasmin_ex)
    Application.put_env(:jasmin_ex, :messaging, messaging)
    Application.put_env(:jasmin_ex, :state_store, store_config)

    on_exit(fn ->
      Enum.each(original, fn
        {key, :unset} -> Application.delete_env(:jasmin_ex, key)
        {key, value} -> Application.put_env(:jasmin_ex, key, value)
      end)

      {:ok, _} = Application.ensure_all_started(:jasmin_ex)
    end)

    children =
      JasminApp.children(
        state_store: store_config,
        routing: [snapshot_path: Path.join(tmp_dir, "routing.json")],
        messaging: messaging,
        dlr: [
          enabled: true,
          queue_prefix: prefix,
          http_client:
            {JasminEx.Dlr.HttpClient.Mint,
             [
               resolver: {FakeDlrEndpoint.Resolver, %{"callback.test" => [{127, 0, 0, 1}]}},
               allow: [{"callback.test", {127, 0, 0, 1}}]
             ]}
        ],
        smpp_connectors: [connector.("group-a", port_a), connector.("group-b", port_b)],
        http_api: [enabled: true, port: 0, queue: {WorkQueue, %{publisher: Publisher}}]
      )

    {:ok, app} = Supervisor.start_link(children, strategy: :one_for_one)
    on_exit(fn -> safe_stop(app, &Supervisor.stop/1) end)

    assert eventually(fn -> Readiness.status().ready end, 8_000)
    configure_route("group-a")
    assert :ok = FakeSMSC.wait_connected(smsc_a, 5_000)
    assert :ok = FakeSMSC.wait_connected(smsc_b, 5_000)

    {HttpSupervisor, http_pid, :supervisor, _} =
      Enum.find(Supervisor.which_children(app), fn {id, _, _, _} -> id == HttpSupervisor end)

    {:ok, _} = Application.ensure_all_started(:inets)

    body =
      URI.encode_query(%{
        "username" => "alice",
        "password" => "s3cret",
        "to" => "21200000",
        "from" => "1616",
        "content" => "hello",
        "dlr" => "yes",
        "dlr-url" => FakeDlrEndpoint.url(endpoint, "callback.test"),
        "dlr-level" => "2",
        "dlr-method" => "POST"
      })

    url = ~c"http://127.0.0.1:#{HttpSupervisor.port(http_pid)}/send"

    assert {:ok, {{_, 200, _}, _, gateway_body}} =
             :httpc.request(:post, {url, [], ~c"application/x-www-form-urlencoded", body}, [],
               body_format: :binary
             )

    gateway_id = String.trim(gateway_body)
    assert_receive {:fake_smsc_pdu, ^submits, %{command: :submit_sm}}, 5_000

    store = {Store, Store.context(StoreConfig.new!(store_config))}
    clock = {ConnectorWorker, :system}

    assert eventually(
             fn ->
               match?(
                 {:ok, %{gateway_id: ^gateway_id}},
                 DlrMap.fetch_reverse(store, "shared-account", "fake-msg-id", clock)
               )
             end,
             8_000
           )

    assert :ok = FakeSMSC.send_bytes(smsc_b, receipt_bytes())

    assert_receive {:fake_smsc_pdu, ^receipts, %{command: :deliver_sm_resp, status: :ESME_ROK}},
                   5_000

    assert eventually(fn -> FakeDlrEndpoint.requests(endpoint) != [] end, 10_000)
    assert [%{body: callback}] = FakeDlrEndpoint.requests(endpoint)

    assert %{
             "id" => ^gateway_id,
             "level" => 2,
             "status" => "DELIVERED",
             "connector" => "group-a"
           } = :json.decode(callback)

    refute_received {:fake_smsc_pdu, ^receipts, %{command: :submit_sm}}
  end

  defp receipt_bytes do
    text =
      "id:fake-msg-id sub:001 dlvrd:001 submit date:2609231100 done date:2609231101 stat:DELIVRD err:000 Text:hello"

    receipt = %Body.DeliverSM{source_addr: "src", destination_addr: "1616", short_message: text}
    {:ok, body} = Body.encode(:deliver_sm, receipt)

    PDU.build(
      command: :deliver_sm,
      status: :ESME_ROK,
      sequence_number: 77,
      body: IO.iodata_to_binary(body)
    )
    |> PDU.encode()
    |> IO.iodata_to_binary()
  end

  defp configure_route(connector_id) do
    {:ok, group} = Routing.put_group(Router, gid: "ops")

    {:ok, _user} =
      Routing.put_user(Router,
        uid: "u1",
        username: "alice",
        secret: "s3cret",
        group: group
      )

    {:ok, ref} = ConnectorRef.new(connector_id)
    {:ok, filter} = Filter.Destination.new(address: "21200000")

    {:ok, _route} =
      Routing.put_route(Router,
        kind: :static,
        order: 10,
        connector: ref,
        filters: [filter]
      )
  end

  defp declare_mt_queue!(messaging, connector_id) do
    config = Config.new!(messaging)
    {:ok, connection} = Client.open_connection(Config.to_connection_options(config))
    {:ok, channel} = Client.open_channel(connection)

    assert {:ok, _} =
             Client.declare_queue(
               channel,
               "#{config.queue_prefix}.#{connector_id}",
               Client.queue_declare_opts()
             )

    :ok = Client.close_connection(connection)
  end

  defp eventually(predicate, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    poll(predicate, deadline)
  end

  defp safe_stop(pid, stop) do
    if Process.alive?(pid), do: stop.(pid)
  catch
    :exit, _reason -> :ok
  end

  defp poll(predicate, deadline) do
    cond do
      predicate.() ->
        true

      System.monotonic_time(:millisecond) >= deadline ->
        false

      true ->
        Process.sleep(25)
        poll(predicate, deadline)
    end
  end
end
