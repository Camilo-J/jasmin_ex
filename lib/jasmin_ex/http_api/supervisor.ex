defmodule JasminEx.HttpApi.Supervisor do
  @moduledoc false
  use Supervisor

  alias JasminEx.HttpApi.Metrics
  alias JasminEx.HttpApi.Router
  alias JasminEx.Routing.Router, as: RoutingRouter
  alias JasminEx.Routing.SingleFlight
  alias JasminEx.Routing.VerifiedCredentials

  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts), do: Supervisor.start_link(__MODULE__, opts, name_opts(opts))

  @spec port(Supervisor.supervisor()) :: :inet.port_number()
  def port(supervisor) do
    {{Bandit, _ref}, pid, _type, _modules} =
      Enum.find(Supervisor.which_children(supervisor), fn
        {{Bandit, _ref}, pid, _type, _modules} when is_pid(pid) -> true
        _other -> false
      end)

    {:ok, {_ip, port}} = ThousandIsland.listener_info(pid)
    port
  end

  @impl true
  def init(opts) do
    config = Keyword.fetch!(opts, :config)
    metrics = Keyword.get(opts, :metrics, Metrics)
    single_flight = Keyword.get(opts, :single_flight, SingleFlight)
    router = Keyword.get(opts, :router, RoutingRouter)
    queue = Keyword.get(opts, :queue)
    pipeline = Keyword.get(opts, :pipeline, JasminEx.MtSubmitPipeline)
    concat_reference = Keyword.get(opts, :concat_reference)
    dlr_store = Keyword.get(opts, :dlr_store)
    dlr_config = Keyword.get(opts, :dlr_config)
    idempotency = Keyword.get(opts, :idempotency)
    journal_store = Keyword.get(opts, :journal_store)
    submit_validity = Keyword.get(opts, :submit_validity, %{})

    Supervisor.init(
      [
        %{id: Metrics, start: {Metrics, :start_link, [[name: metrics]]}},
        {SingleFlight, name: single_flight},
        {Bandit,
         [
           plug:
             {Router,
              %{
                metrics: metrics,
                router: router,
                verified_credentials: VerifiedCredentials.new(single_flight: single_flight),
                queue: queue,
                pipeline: pipeline,
                concat_reference: concat_reference,
                concat_reference_ttl_ms: config.concat_reference_ttl_s * 1_000,
                concat: config.concat,
                max_segments: config.max_segments,
                dlr_store: dlr_store,
                dlr_config: dlr_config,
                idempotency: idempotency,
                idempotency_ttl_ms: config.idempotency_ttl_s * 1_000,
                journal_store: journal_store,
                submit_validity: submit_validity
              }},
           scheme: :http,
           port: config.port,
           ip: config.host
         ]}
      ],
      strategy: :rest_for_one
    )
  end

  defp name_opts(opts) do
    case Keyword.get(opts, :name) do
      nil -> []
      name -> [name: name]
    end
  end
end
