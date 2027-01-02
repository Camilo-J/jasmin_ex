defmodule JasminEx.Routing.SingleFlightTest do
  use ExUnit.Case, async: true

  alias JasminEx.Routing.SingleFlight

  setup do
    %{flight: start_supervised!({SingleFlight, name: nil})}
  end

  for result <- [true, false] do
    test "simultaneous calls share one run that returns #{result}", %{flight: flight} do
      callers = for _ <- 1..10, do: call(flight, :same)
      assert_receive {:running, leader}
      wait_for_waiters(flight, :same, 9)

      send(leader, {:finish, unquote(result)})

      assert Task.await_many(callers) == List.duplicate(unquote(result), 10)
      refute_received {:running, _pid}
    end
  end

  test "different keys do not wait for each other", %{flight: flight} do
    first = call(flight, :first)
    assert_receive {:running, first_leader}
    second = call(flight, :second)
    assert_receive {:running, second_leader}

    send(second_leader, {:finish, :two})
    assert Task.await(second) == :two
    send(first_leader, {:finish, :one})
    assert Task.await(first) == :one
  end

  test "a later call runs again", %{flight: flight} do
    for value <- [1, 2] do
      assert SingleFlight.run(flight, :key, fn -> value end) == value
    end
  end

  test "a waiter takes over when the process that was running dies", %{flight: flight} do
    run = runner()
    doomed = spawn(fn -> SingleFlight.run(flight, :key, run) end)
    assert_receive {:running, ^doomed}
    waiters = for _ <- 1..2, do: call(flight, :key)
    wait_for_waiters(flight, :key, 2)

    Process.exit(doomed, :kill)

    assert_receive {:running, leader}
    send(leader, {:finish, :ok})
    assert Task.await_many(waiters) == [:ok, :ok]
  end

  test "a waiter takes over when the run raises, and the error reaches its caller", ctx do
    test = self()

    failing =
      Task.async(fn ->
        assert_raise RuntimeError, "boom", fn ->
          SingleFlight.run(ctx.flight, :key, fn ->
            send(test, {:running, self()})
            receive do: (:raise -> raise("boom"))
          end)
        end

        receive do: (:stop -> :ok)
      end)

    assert_receive {:running, leader}
    waiter = call(ctx.flight, :key)
    wait_for_waiters(ctx.flight, :key, 1)

    send(leader, :raise)
    assert_receive {:running, next}
    send(next, {:finish, :ok})
    assert Task.await(waiter) == :ok
    send(failing.pid, :stop)
    Task.await(failing)
  end

  test "a waiter that died is skipped", %{flight: flight} do
    first = call(flight, :key)
    assert_receive {:running, leader}
    run = runner()
    gone = spawn(fn -> SingleFlight.run(flight, :key, run) end)
    wait_for_waiters(flight, :key, 1)
    last = call(flight, :key)
    wait_for_waiters(flight, :key, 2)

    Process.exit(gone, :kill)
    Process.unlink(first.pid)
    Process.exit(leader, :kill)

    assert_receive {:running, next}
    assert next == last.pid
    send(next, {:finish, :ok})
    assert Task.await(last) == :ok
  end

  test "keeps nothing once every call is answered", %{flight: flight} do
    assert SingleFlight.run(flight, :key, fn -> :ok end) == :ok
    assert :sys.get_state(flight) == %{}
  end

  test "ignores an unexpected message", %{flight: flight} do
    send(flight, :stray)
    assert :sys.get_state(flight) == %{}
  end

  test "runs directly without a process, or when it is down" do
    assert SingleFlight.run(nil, :key, fn -> :ok end) == :ok
    assert SingleFlight.run(:no_such_flight, :key, fn -> :ok end) == :ok
  end

  test "callers run on their own when the process dies while they wait", %{flight: flight} do
    first = call(flight, :key)
    assert_receive {:running, leader}
    second = call(flight, :key)
    wait_for_waiters(flight, :key, 1)

    Process.exit(flight, :kill)

    assert_receive {:running, other}
    for pid <- [leader, other], do: send(pid, {:finish, :ok})
    assert Task.await_many([first, second]) == [:ok, :ok]
  end

  test "a run that began before a restart does not disturb the new process" do
    flight = start_supervised!({SingleFlight, name: __MODULE__}, id: :restarted)
    finishing = call(__MODULE__, :finishing)
    assert_receive {:running, finisher}

    down = Process.monitor(flight)
    Process.exit(flight, :kill)
    assert_receive {:DOWN, ^down, :process, ^flight, _reason}
    restarted = wait_for_restart(flight)

    send(finisher, {:finish, :ok})
    assert Task.await(finishing) == :ok
    GenServer.cast(restarted, {:failed, :unknown})

    assert :sys.get_state(restarted) == %{}
    assert Process.whereis(__MODULE__) == restarted
  end

  defp wait_for_restart(old) do
    case Process.whereis(__MODULE__) do
      pid when is_pid(pid) and pid != old -> pid
      _down -> Process.sleep(1) && wait_for_restart(old)
    end
  end

  defp call(flight, key) do
    run = runner()
    Task.async(fn -> SingleFlight.run(flight, key, run) end)
  end

  defp runner do
    test = self()

    fn ->
      send(test, {:running, self()})
      receive do: ({:finish, result} -> result)
    end
  end

  defp wait_for_waiters(flight, key, count) do
    case :sys.get_state(flight) do
      %{^key => %{waiting: waiting}} when length(waiting) == count -> :ok
      _state -> Process.sleep(1) && wait_for_waiters(flight, key, count)
    end
  end
end
