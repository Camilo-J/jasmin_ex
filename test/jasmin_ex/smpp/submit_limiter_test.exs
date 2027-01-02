defmodule JasminEx.Smpp.SubmitLimiterTest do
  use ExUnit.Case, async: true

  alias JasminEx.Smpp.SubmitLimiter

  defp start_limiter(throughput) do
    {:ok, clock} = Agent.start_link(fn -> 100_000 end)
    test = self()

    {:ok, limiter} =
      SubmitLimiter.start_link(
        throughput: throughput,
        clock: fn -> Agent.get(clock, & &1) end,
        schedule: fn server, delay_ms ->
          send(test, {:scheduled, delay_ms})
          Process.send_after(server, :tick, :timer.hours(1))
        end
      )

    {limiter, clock}
  end

  defp advance(limiter, clock, ms) do
    Agent.update(clock, &(&1 + ms))
    send(limiter, :tick)
    _ = :sys.get_state(limiter)
  end

  defp waiter(limiter, tag, opts \\ []) do
    test = self()

    pid =
      spawn(fn ->
        send(test, {tag, SubmitLimiter.acquire(limiter, opts)})
      end)

    # The call is queued once the caller is blocked or has its answer.
    wait_until(fn ->
      case Process.info(pid, [:status, :current_function]) do
        nil -> true
        info -> info[:status] == :waiting
      end
    end)

    _ = :sys.get_state(limiter)
    pid
  end

  defp wait_until(fun), do: unless(fun.(), do: wait_until(fun))

  test "without a limit every caller is released at once" do
    {limiter, _clock} = start_limiter(nil)

    for _ <- 1..50, do: assert(SubmitLimiter.acquire(limiter) == :ok)
    refute_received {:scheduled, _}
  end

  test "spaces sends evenly across many waiters" do
    {limiter, clock} = start_limiter(10)
    assert SubmitLimiter.acquire(limiter) == :ok
    for tag <- [:a, :b, :c], do: waiter(limiter, tag)
    assert_received {:scheduled, 100}
    refute_received {_, :ok}

    for tag <- [:a, :b, :c] do
      advance(limiter, clock, 99)
      refute_received {^tag, :ok}
      advance(limiter, clock, 1)
      assert_receive {^tag, :ok}
      refute_received {_, :ok}
    end
  end

  test "idle time does not build up a burst" do
    {limiter, clock} = start_limiter(10)
    assert SubmitLimiter.acquire(limiter) == :ok
    advance(limiter, clock, 60_000)
    assert SubmitLimiter.acquire(limiter) == :ok
    waiter(limiter, :next)
    refute_received {:next, _}
    advance(limiter, clock, 100)
    assert_receive {:next, :ok}
  end

  test "throttling pauses everyone, doubles up to 10 s and resets after 10 s of quiet" do
    {limiter, clock} = start_limiter(nil)

    for pause <- [1_000, 2_000, 4_000, 8_000, 10_000, 10_000] do
      :ok = SubmitLimiter.throttled(limiter)
      waiter(limiter, :paused)
      advance(limiter, clock, pause - 1)
      refute_received {:paused, _}
      advance(limiter, clock, 1)
      assert_receive {:paused, :ok}
    end

    advance(limiter, clock, 10_000)
    :ok = SubmitLimiter.throttled(limiter)
    waiter(limiter, :reset)
    advance(limiter, clock, 1_000)
    assert_receive {:reset, :ok}
  end

  test "answers of one burst count as a single throttling episode" do
    {limiter, clock} = start_limiter(nil)
    for _ <- 1..5, do: :ok = SubmitLimiter.throttled(limiter)
    waiter(limiter, :after_burst)
    advance(limiter, clock, 1_000)
    assert_receive {:after_burst, :ok}
  end

  test "a caller whose deadline passes while waiting is turned away and uses no slot" do
    {limiter, clock} = start_limiter(10)
    assert SubmitLimiter.acquire(limiter) == :ok
    waiter(limiter, :late, expires_in_ms: 50)
    waiter(limiter, :fresh)
    advance(limiter, clock, 100)
    assert_receive {:late, :expired}
    assert_receive {:fresh, :ok}
  end

  test "a waiter that dies uses no slot" do
    {limiter, clock} = start_limiter(10)
    assert SubmitLimiter.acquire(limiter) == :ok
    dead = waiter(limiter, :dead)
    waiter(limiter, :alive)
    ref = Process.monitor(dead)
    Process.exit(dead, :kill)
    assert_receive {:DOWN, ^ref, _, _, _}
    _ = :sys.get_state(limiter)
    advance(limiter, clock, 100)
    assert_receive {:alive, :ok}
  end

  test "a request is answered by message and can be cancelled without using a slot" do
    limiter = start_supervised!({SubmitLimiter, throughput: 20})
    first = SubmitLimiter.request(limiter)
    assert_receive message
    assert SubmitLimiter.answer(message, first) == {:ok, :ok}
    assert SubmitLimiter.answer(:something_else, first) == :unrelated

    started = System.monotonic_time(:millisecond)
    assert :ok = SubmitLimiter.cancel(limiter, SubmitLimiter.request(limiter))
    assert SubmitLimiter.acquire(limiter) == :ok
    assert System.monotonic_time(:millisecond) - started < 90
    refute_received _late_answer
  end

  test "a request to a limiter that stops is reported as an error" do
    limiter = start_supervised!({SubmitLimiter, throughput: 0.01})
    assert :ok = SubmitLimiter.acquire(limiter)
    request = SubmitLimiter.request(limiter)
    stop_supervised!(SubmitLimiter)
    assert_receive message
    assert SubmitLimiter.answer(message, request) == :error
  end
end
