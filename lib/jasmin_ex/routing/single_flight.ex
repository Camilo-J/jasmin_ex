defmodule JasminEx.Routing.SingleFlight do
  @moduledoc """
  Runs a function once for all the callers that ask for the same key at the same
  time, and gives all of them its result.

  The first caller runs the function in its own process; this one only keeps who
  is waiting, so it never sees what the function works with. If the runner dies
  or raises, the next waiter runs it.

  Without a process, or if it goes down, each caller runs the function itself.
  """

  use GenServer

  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    GenServer.start_link(__MODULE__, :ok, if(name, do: [name: name], else: []))
  end

  @spec run(GenServer.server() | nil, term(), (-> result)) :: result when result: term()
  def run(nil, _key, fun), do: fun.()

  def run(server, key, fun) do
    case join(server, key) do
      :run -> lead(server, key, fun)
      {:result, result} -> result
      :unavailable -> fun.()
    end
  end

  defp join(server, key) do
    GenServer.call(server, {:join, key}, :infinity)
  catch
    :exit, _reason -> :unavailable
  end

  defp lead(server, key, fun) do
    result = fun.()
    GenServer.cast(server, {:finished, key, {:result, result}})
    result
  catch
    kind, reason ->
      GenServer.cast(server, {:failed, key})
      :erlang.raise(kind, reason, __STACKTRACE__)
  end

  @impl true
  def init(:ok), do: {:ok, %{}}

  @impl true
  def handle_call({:join, key}, {pid, _tag} = from, flights) do
    case flights do
      %{^key => flight} ->
        {:noreply, %{flights | key => %{flight | waiting: flight.waiting ++ [from]}}}

      _none ->
        {:reply, :run, Map.put(flights, key, flight(pid, []))}
    end
  end

  # A run that began before a restart reports to a process that does not know it.
  @impl true
  def handle_cast({:failed, key}, flights) when not is_map_key(flights, key),
    do: {:noreply, flights}

  def handle_cast({:finished, key, _answer}, flights) when not is_map_key(flights, key),
    do: {:noreply, flights}

  def handle_cast({:finished, key, answer}, flights) do
    {flight, flights} = Map.pop!(flights, key)
    Process.demonitor(flight.monitor, [:flush])
    Enum.each(flight.waiting, &GenServer.reply(&1, answer))
    {:noreply, flights}
  end

  def handle_cast({:failed, key}, flights) do
    Process.demonitor(flights[key].monitor, [:flush])
    {:noreply, hand_over(flights, key)}
  end

  @impl true
  def handle_info({:DOWN, monitor, :process, _pid, _reason}, flights) do
    case Enum.find(flights, fn {_key, flight} -> flight.monitor == monitor end) do
      {key, _flight} -> {:noreply, hand_over(flights, key)}
      nil -> {:noreply, flights}
    end
  end

  def handle_info(_message, flights), do: {:noreply, flights}

  defp hand_over(flights, key) do
    case flights[key].waiting do
      [] ->
        Map.delete(flights, key)

      [{pid, _tag} = next | waiting] ->
        GenServer.reply(next, :run)
        %{flights | key => flight(pid, waiting)}
    end
  end

  defp flight(pid, waiting), do: %{monitor: Process.monitor(pid), waiting: waiting}
end
