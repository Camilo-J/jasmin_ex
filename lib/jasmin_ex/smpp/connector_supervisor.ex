defmodule JasminEx.Smpp.ConnectorSupervisor do
  @moduledoc """
  Supervises isolated SMPP connector subtrees with a one-for-one strategy.

  Each connector owns its client's restart-intensity budget, so one connector
  exhausting its budget does not terminate sibling connectors or this
  supervisor.
  """

  use Supervisor

  alias JasminEx.Smpp.Client.Config
  alias JasminEx.Smpp.ConnectorSupervisor.Instance

  @invalid_connectors_message "invalid SMPP connector configuration: expected [], one non-empty keyword connector configuration, or a list of non-empty keyword connector configurations"

  @spec start_link(keyword() | [keyword()]) :: Supervisor.on_start()
  def start_link(connectors), do: Supervisor.start_link(__MODULE__, connectors)

  @impl true
  def init(connectors) do
    children =
      connectors
      |> normalize_connectors()
      |> Enum.map(fn opts ->
        %{
          id: {:smpp_connector, Config.new!(opts).connector_id},
          start: {Instance, :start_link, [opts]},
          restart: :transient,
          type: :supervisor,
          modules: [Instance]
        }
      end)

    Supervisor.init(children, strategy: :one_for_one)
  end

  defp normalize_connectors([]), do: []

  defp normalize_connectors(connectors) do
    cond do
      non_empty_keyword?(connectors) -> [connectors]
      connector_list?(connectors) -> connectors
      true -> raise ArgumentError, @invalid_connectors_message
    end
  end

  defp connector_list?([connector | connectors]),
    do: non_empty_keyword?(connector) and connector_list_tail?(connectors)

  defp connector_list?(_connectors), do: false

  defp connector_list_tail?([]), do: true

  defp connector_list_tail?([connector | connectors]),
    do: non_empty_keyword?(connector) and connector_list_tail?(connectors)

  defp connector_list_tail?(_connectors), do: false

  defp non_empty_keyword?([_head | _tail] = value), do: Keyword.keyword?(value)
  defp non_empty_keyword?(_value), do: false
end

defmodule JasminEx.Smpp.ConnectorSupervisor.LifecycleForwarder do
  @moduledoc """
  Passes the client's bind and bind-loss notices to every worker of a connector
  and replays the bound state to a worker that starts later. A restarted
  forwarder learns that state from the workers still running.
  """
  use GenServer

  alias JasminEx.Smpp.Client.Config

  def name(id), do: :"jasmin_ex.lifecycle_forwarder.#{id}"

  def worker_name(id, index \\ 1)
  def worker_name(id, 1), do: :"jasmin_ex.connector_worker.#{id}"

  def worker_name(id, index), do: :"jasmin_ex.connector_worker#{index}.#{id}"

  def start_link(id, owner),
    do: GenServer.start_link(__MODULE__, {id, owner}, name: name(id))

  def locate(id, _owner) do
    case Process.whereis(name(id)) do
      pid when is_pid(pid) -> {:ok, pid}
      nil -> {:error, :not_started}
    end
  end

  @impl true
  def init({id, owner}) do
    workers =
      for index <- 1..Config.max_submit_window(),
          pid = Process.whereis(worker_name(id, index)),
          into: %{},
          do: {pid, Process.monitor(pid)}

    {:ok, %{owner: Process.monitor(owner), workers: workers, bound: :unknown}}
  end

  @impl true
  def handle_info({:worker, worker}, state) do
    case state.bound do
      {:bound, notice} -> send(worker, notice)
      :unknown -> ask_bound(Map.delete(state.workers, worker))
      :lost -> :ok
    end

    workers = Map.put_new_lazy(state.workers, worker, fn -> Process.monitor(worker) end)
    {:noreply, %{state | workers: workers}}
  end

  def handle_info({:DOWN, ref, :process, _, _}, %{owner: ref} = state),
    do: {:stop, :normal, state}

  def handle_info({:DOWN, _, :process, pid, _}, state),
    do: {:noreply, %{state | workers: Map.delete(state.workers, pid)}}

  def handle_info({:bound_report, notice}, %{bound: :unknown} = state),
    do: {:noreply, forward(%{state | bound: {:bound, notice}}, notice)}

  def handle_info({:bound_report, _notice}, state), do: {:noreply, state}

  def handle_info({:smpp_bound, _, _} = notice, state),
    do: {:noreply, forward(%{state | bound: {:bound, notice}}, notice)}

  def handle_info(notice, state), do: {:noreply, forward(%{state | bound: :lost}, notice)}

  defp forward(state, notice) do
    Enum.each(Map.keys(state.workers), &send(&1, notice))
    state
  end

  defp ask_bound(workers),
    do: Enum.each(Map.keys(workers), &send(&1, {:report_bound, self()}))
end

defmodule JasminEx.Smpp.ConnectorSupervisor.WorkerPool do
  @moduledoc """
  The workers of one connector, one for each slot of its submit window.

  They have a supervisor of their own so that a crashing worker never spends the
  restart budget that protects the client. Its own limit is set high on purpose:
  reaching it would restart the pool at the connector's expense.
  """
  use Supervisor

  alias JasminEx.Messaging.RabbitMQ.ConnectorWorker
  alias JasminEx.Smpp.ConnectorSupervisor.Instance
  alias JasminEx.Smpp.ConnectorSupervisor.LifecycleForwarder

  def start_link(instance, connector_id, window, worker_opts),
    do: Supervisor.start_link(__MODULE__, {instance, connector_id, window, worker_opts})

  @impl true
  def init({instance, connector_id, window, worker_opts}) do
    children =
      for index <- 1..window do
        opts =
          Keyword.put(worker_opts, :name, LifecycleForwarder.worker_name(connector_id, index))

        %{
          id: {:connector_worker, index},
          start: {Instance, :start_worker, [opts, connector_id, instance]},
          restart: :transient,
          type: :worker,
          modules: [ConnectorWorker]
        }
      end

    Supervisor.init(children, strategy: :one_for_one, max_restarts: 10_000, max_seconds: 1)
  end
end

defmodule JasminEx.Smpp.ConnectorSupervisor.Instance do
  @moduledoc false

  use Supervisor

  alias JasminEx.Messaging.RabbitMQ.Config, as: MessagingConfig
  alias JasminEx.Messaging.RabbitMQ.Connection
  alias JasminEx.Messaging.RabbitMQ.ConnectorWorker
  alias JasminEx.Messaging.RabbitMQ.WorkQueue
  alias JasminEx.Messaging.SettlementJournal
  alias JasminEx.Smpp.Client
  alias JasminEx.Smpp.Client.Config
  alias JasminEx.Smpp.ConnectorSupervisor.LifecycleForwarder
  alias JasminEx.Smpp.ConnectorSupervisor.WorkerPool
  alias JasminEx.Smpp.SubmitLimiter
  alias JasminEx.StateStore.Config, as: StateStoreConfig
  alias JasminEx.StateStore.Redix, as: StateStoreRedix

  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts), do: Supervisor.start_link(__MODULE__, opts)

  def start_client(opts, id) do
    Client.start_link(Keyword.put(opts, :lifecycle_notify, LifecycleForwarder.name(id)))
  end

  def start_worker(opts, id, instance) do
    dependencies = [
      store: state_store(),
      submit: &submit(instance, &1),
      republish: &WorkQueue.republish/1
    ]

    case ConnectorWorker.start_link(Keyword.merge(opts, dependencies)) do
      {:ok, worker} = ok ->
        case LifecycleForwarder.locate(id, instance) do
          {:ok, forwarder} ->
            send(forwarder, {:worker, worker})
            ok

          {:error, reason} ->
            GenServer.stop(worker)
            {:error, reason}
        end

      {:error, _reason} = error ->
        error
    end
  end

  defp submit(instance, envelope) do
    case child(instance, :smpp_client) do
      client when is_pid(client) ->
        body = struct(JasminEx.Smpp.PDU.Body.SubmitSM, envelope.submit_sm)
        Client.send_submit_sm(client, body)

      _stopped ->
        {:error, :disconnected}
    end
  end

  @impl true
  def init(opts) do
    {messaging, client_opts} = Keyword.pop(opts, :messaging, messaging_config())

    Supervisor.init(
      forwarder_children(messaging, client_opts) ++
        [client_child(client_opts, messaging) | submit_children(messaging, client_opts)],
      strategy: :one_for_one,
      max_restarts: 3,
      max_seconds: 5
    )
  end

  defp forwarder_children(messaging, opts) when is_list(messaging) do
    if Keyword.get(messaging, :enabled, false) do
      [
        %{
          id: :lifecycle_forwarder,
          start: {LifecycleForwarder, :start_link, [Config.new!(opts).connector_id, self()]},
          restart: :permanent,
          type: :worker,
          modules: [LifecycleForwarder]
        }
      ]
    else
      []
    end
  end

  defp forwarder_children(_messaging, _opts), do: []

  defp client_child(opts, messaging) do
    start =
      if is_list(messaging) and Keyword.get(messaging, :enabled, false) do
        {__MODULE__, :start_client, [opts, Config.new!(opts).connector_id]}
      else
        {Client, :start_link, [opts]}
      end

    %{
      id: :smpp_client,
      start: start,
      restart: :transient,
      type: :worker,
      modules: [Client]
    }
  end

  defp submit_children(messaging, opts) when is_list(messaging) do
    if Keyword.get(messaging, :enabled, false) do
      config = Config.new!(opts)
      [limiter_child(config), pool_child(messaging, opts, config)]
    else
      []
    end
  end

  defp submit_children(_messaging, _opts), do: []

  defp limiter_child(%Config{} = config) do
    limiter_opts = [
      name: SubmitLimiter.name(config.connector_id),
      throughput: config.submit_throughput
    ]

    %{
      id: :submit_limiter,
      start: {SubmitLimiter, :start_link, [limiter_opts]},
      restart: :permanent,
      type: :worker,
      modules: [SubmitLimiter]
    }
  end

  defp pool_child(messaging, opts, %Config{} = client_config) do
    connector_id = client_config.connector_id

    worker_opts = [
      config: MessagingConfig.new!(messaging),
      connector_id: connector_id,
      connection_server: Connection,
      limiter: SubmitLimiter.name(connector_id),
      response_timeout_ms: client_config.response_timeout_ms,
      dlr_enabled: Keyword.get(opts, :dlr_enabled, Keyword.get(messaging, :dlr_enabled, false)),
      dlr_outcome_ttl_ms:
        SettlementJournal.outcome_retention_ms(Config.dlr_lifetime_s(client_config)),
      dlr_publisher:
        Keyword.get(
          opts,
          :dlr_known_publisher,
          Keyword.get(opts, :dlr_publisher, Keyword.get(messaging, :dlr_publisher))
        )
    ]

    %{
      id: :connector_workers,
      start:
        {WorkerPool, :start_link,
         [self(), connector_id, client_config.submit_window, worker_opts]},
      restart: :permanent,
      type: :supervisor,
      modules: [WorkerPool]
    }
  end

  defp messaging_config, do: Application.get_env(:jasmin_ex, :messaging, [])

  defp state_store do
    config = StateStoreConfig.new!(Application.get_env(:jasmin_ex, :state_store, []))
    {StateStoreRedix, StateStoreRedix.context(config)}
  end

  defp child(supervisor, id) do
    {^id, pid, _, _} = Enum.find(Supervisor.which_children(supervisor), &(elem(&1, 0) == id))
    pid
  end
end
