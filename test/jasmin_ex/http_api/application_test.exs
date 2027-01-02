defmodule JasminEx.HttpApi.ApplicationTest do
  use ExUnit.Case, async: true

  alias JasminEx.Application
  alias JasminEx.Dlr.Config, as: DlrConfig
  alias JasminEx.HttpApi.Supervisor, as: HttpSupervisor
  alias JasminEx.MtSubmitPipeline.ConcatReference.Redix, as: ConcatReferenceRedix
  alias JasminEx.Smpp.ConnectorSupervisor
  alias JasminEx.StateStore.Connection

  test "omits HTTP API when config is absent or disabled" do
    refute Enum.any?(Application.children([]), &http_child?/1)
    refute Enum.any?(Application.children(http_api: [enabled: false]), &http_child?/1)
    refute Enum.any?(Application.children(http_api: []), &http_child?/1)
    assert [%{id: Connection}, {JasminEx.Routing.Router, _}] = Application.children([])
  end

  test "places enabled HTTP API after existing children" do
    children =
      Application.children(
        smpp_connectors: [%{name: :connector}],
        http_api: [
          enabled: true,
          port: 0,
          concat: :sar,
          max_segments: 3,
          concat_reference_ttl_s: 120,
          idempotency_ttl_s: 7_200
        ]
      )

    assert [
             %{id: Connection},
             {JasminEx.Routing.Router, _},
             {ConnectorSupervisor, [%{name: :connector}]},
             {HttpSupervisor, opts}
           ] = children

    assert opts[:config].enabled
    assert opts[:config].port == 0
    assert opts[:config].host == {127, 0, 0, 1}
    assert opts[:config].concat == :sar
    assert opts[:config].max_segments == 3
    assert opts[:config].concat_reference_ttl_s == 120
    assert opts[:router] == JasminEx.Routing.Router

    assert {:ok,
            {_flags,
             [
               _metrics,
               _single_flight,
               %{start: {Bandit, :start_link, [[{:plug, {_router, plug_opts}} | _]]}}
             ]}} = HttpSupervisor.init(opts)

    assert plug_opts.concat == :sar
    assert plug_opts.max_segments == 3
    assert plug_opts.concat_reference_ttl_ms == 120_000
    assert plug_opts.pipeline == JasminEx.MtSubmitPipeline
    assert {ConcatReferenceRedix, %{connection: Connection}} = plug_opts.concat_reference
    assert plug_opts.idempotency_ttl_ms == 7_200_000

    assert {JasminEx.MtSubmitPipeline.Idempotency.Redix, %{connection: Connection}} =
             plug_opts.idempotency

    assert {JasminEx.StateStore.Redix, %{connection: Connection}} = plug_opts.journal_store

    assert [
             %{id: Connection},
             {JasminEx.Routing.Router, _},
             {HttpSupervisor, no_smpp}
           ] = Application.children(http_api: [enabled: true, port: 1401])

    assert no_smpp[:config].port == 1401
    assert no_smpp[:config].concat_reference_ttl_s == 3_600
    assert {ConcatReferenceRedix, %{connection: Connection}} = no_smpp[:concat_reference]
    refute Keyword.has_key?(no_smpp, :dlr_store)
    refute Keyword.has_key?(no_smpp, :dlr_config)
  end

  test "hands each connector's validity to the HTTP pipeline" do
    children =
      Application.children(
        smpp_connectors: [
          [connector_id: "fast", submit_validity: 60],
          [connector_id: "plain"]
        ],
        http_api: [enabled: true, port: 0]
      )

    {HttpSupervisor, opts} = List.last(children)
    assert opts[:submit_validity] == %{"fast" => 60, "plain" => 86_400}

    assert {:ok,
            {_flags,
             [_metrics, _single_flight, %{start: {Bandit, :start_link, [[{:plug, plug} | _]]}}]}} =
             HttpSupervisor.init(opts)

    assert {_router, %{submit_validity: %{"fast" => 60}}} = plug
  end

  test "rejects malformed HTTP multipart configuration before assembling children" do
    assert_raise ArgumentError, "HTTP API concat must be :udh or :sar", fn ->
      Application.children(http_api: [enabled: true, concat: :invalid])
    end

    assert_raise ArgumentError, "HTTP API max_segments must be an integer from 1 to 5", fn ->
      Application.children(http_api: [enabled: true, max_segments: 6])
    end

    assert_raise ArgumentError,
                 "HTTP API concat_reference_ttl_s must be a positive integer",
                 fn ->
                   Application.children(http_api: [enabled: true, concat_reference_ttl_s: 0])
                 end

    assert_raise ArgumentError,
                 "HTTP API concat_reference_ttl_s must be a positive integer",
                 fn ->
                   Application.children(http_api: [enabled: true, concat_reference_ttl_s: "60"])
                 end
  end

  test "passes enabled DLR store and config dependencies to HTTP API" do
    store = {TestStore, :store_context}

    children =
      Application.children(
        messaging: [
          enabled: true,
          host: "broker.example",
          username: "app",
          password: "secret"
        ],
        dlr: [enabled: true, store: store],
        http_api: [enabled: true, port: 0]
      )

    assert {HttpSupervisor, opts} = List.last(children)
    assert opts[:dlr_store] == store
    assert %DlrConfig{enabled: true} = opts[:dlr_config]
  end

  defp http_child?({HttpSupervisor, _opts}), do: true
  defp http_child?(_child), do: false
end
