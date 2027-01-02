defmodule JasminEx.Smpp.SubmitLimiter do
  @moduledoc """
  Paces the submits of one connector. Its workers ask for a slot right before
  they create the journal record and send.

  With a `:throughput` (messages per second) slots are evenly spaced. Time spent
  idle is not saved up, so there is no burst afterwards. The limit applies to
  this process only: several gateways consuming one queue each apply their own.

  `throttled/1` pauses every caller, with or without a limit: for 1 second, then
  twice as long each time a throttling answer follows an earlier pause, up to 10
  seconds, and back to 1 second after 10 seconds without one. Answers that arrive
  during a pause belong to the same episode and do not extend it.

  A process that must keep handling messages uses `request/2` instead of
  `acquire/2`, reads the answer with `answer/2`, and calls `cancel/2` when it no
  longer needs the slot.

  Callers wait in arrival order. A caller that dies, or whose `:expires_in_ms`
  passes first, takes no slot.

  `:clock` (monotonic milliseconds) and `:schedule` replace the timer in tests.
  """

  use GenServer

  @initial_pause_ms 1_000
  @max_pause_ms 10_000
  @quiet_reset_ms 10_000
  @timer_slack_ms 5

  def name(connector_id), do: :"jasmin_ex.submit_limiter.#{connector_id}"

  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @doc "Blocks until the caller may send, or returns `:expired`."
  @spec acquire(GenServer.server(), keyword()) :: :ok | :expired
  def acquire(server, opts \\ []),
    do: GenServer.call(server, {:acquire, Keyword.get(opts, :expires_in_ms)}, :infinity)

  @doc "Asks for a slot without blocking. The answer arrives as a message."
  @spec request(GenServer.server(), keyword()) :: :gen_server.request_id()
  def request(server, opts \\ []),
    do: :gen_server.send_request(server, {:acquire, Keyword.get(opts, :expires_in_ms)})

  @doc "Reads a received message as the answer to a request."
  @spec answer(term(), :gen_server.request_id()) :: {:ok, :ok | :expired} | :error | :unrelated
  def answer(message, request) do
    case :gen_server.check_response(message, request) do
      {:reply, reply} -> {:ok, reply}
      {:error, _reason} -> :error
      :no_reply -> :unrelated
    end
  end

  @doc "Gives up a request and its place in line."
  @spec cancel(GenServer.server(), :gen_server.request_id()) :: :ok
  def cancel(server, request) do
    GenServer.cast(server, {:cancel, self()})
    _ = :gen_server.receive_response(request, 0)
    :ok
  end

  @spec throttled(GenServer.server()) :: :ok
  def throttled(server), do: GenServer.call(server, :throttled)

  @impl true
  def init(opts) do
    throughput = Keyword.get(opts, :throughput)

    {:ok,
     %{
       interval_ms: throughput && 1_000 / throughput,
       clock: Keyword.get(opts, :clock, fn -> System.monotonic_time(:millisecond) end),
       schedule: Keyword.get(opts, :schedule, &schedule/2),
       next_at: nil,
       paused_until: nil,
       pause_ms: nil,
       waiting: :queue.new(),
       timer: nil
     }}
  end

  @impl true
  def handle_call({:acquire, expires_in_ms}, {pid, _tag} = from, state) do
    deadline = expires_in_ms && state.clock.() + expires_in_ms
    waiter = {from, Process.monitor(pid), deadline}
    {:noreply, release(%{state | waiting: :queue.in(waiter, state.waiting)})}
  end

  def handle_call(:throttled, _from, state) do
    now = state.clock.()

    if paused?(state, now) do
      {:reply, :ok, state}
    else
      pause_ms = next_pause(state, now)
      state = %{state | pause_ms: pause_ms, paused_until: now + pause_ms}
      {:reply, :ok, release(cancel_timer(state))}
    end
  end

  @impl true
  def handle_cast({:cancel, pid}, state) do
    {gone, waiting} =
      Enum.split_with(:queue.to_list(state.waiting), &(elem(elem(&1, 0), 0) == pid))

    Enum.each(gone, fn {_from, monitor, _deadline} -> Process.demonitor(monitor, [:flush]) end)
    {:noreply, release(cancel_timer(%{state | waiting: :queue.from_list(waiting)}))}
  end

  @impl true
  def handle_info(:tick, state), do: {:noreply, release(cancel_timer(state))}

  def handle_info({:DOWN, ref, :process, _pid, _reason}, state) do
    waiting = :queue.filter(fn {_from, monitor, _deadline} -> monitor != ref end, state.waiting)
    {:noreply, release(cancel_timer(%{state | waiting: waiting}))}
  end

  defp paused?(%{paused_until: nil}, _now), do: false
  defp paused?(%{paused_until: until}, now), do: now < until

  defp next_pause(%{paused_until: until, pause_ms: pause_ms}, now)
       when is_integer(until) and now - until < @quiet_reset_ms,
       do: min(pause_ms * 2, @max_pause_ms)

  defp next_pause(_state, _now), do: @initial_pause_ms

  defp release(state) do
    case :queue.out(state.waiting) do
      {:empty, _} -> cancel_timer(state)
      {{:value, waiter}, rest} -> offer(state, waiter, rest, state.clock.())
    end
  end

  defp offer(state, {from, monitor, deadline}, rest, now) do
    due = due_at(state, now)

    cond do
      is_integer(deadline) and now >= deadline ->
        answer(from, monitor, :expired)
        release(%{state | waiting: rest})

      due <= now ->
        answer(from, monitor, :ok)
        release(%{state | waiting: rest, next_at: next_at(state, due, now)})

      true ->
        wake_at = if is_integer(deadline), do: min(due, deadline), else: due
        arm(state, ceil(wake_at - now))
    end
  end

  defp answer(from, monitor, reply) do
    Process.demonitor(monitor, [:flush])
    GenServer.reply(from, reply)
  end

  defp due_at(state, now) do
    [state.next_at, state.paused_until]
    |> Enum.reject(&is_nil/1)
    |> Enum.max(fn -> now end)
  end

  defp next_at(%{interval_ms: nil}, _due, _now), do: nil

  defp next_at(%{interval_ms: interval}, due, now) do
    anchor = if now - due <= @timer_slack_ms, do: due, else: now
    anchor + interval
  end

  defp arm(%{timer: nil} = state, delay_ms),
    do: %{state | timer: state.schedule.(self(), delay_ms)}

  defp arm(state, _delay_ms), do: state

  defp cancel_timer(%{timer: nil} = state), do: state

  defp cancel_timer(state) do
    _ = Process.cancel_timer(state.timer)
    %{state | timer: nil}
  end

  defp schedule(server, delay_ms), do: Process.send_after(server, :tick, delay_ms)
end
