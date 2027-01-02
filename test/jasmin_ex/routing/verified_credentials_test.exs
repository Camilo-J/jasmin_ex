defmodule JasminEx.Routing.VerifiedCredentialsTest do
  use ExUnit.Case, async: true

  alias JasminEx.Routing
  alias JasminEx.Routing.{Credential, Group, SingleFlight, State, User, VerifiedCredentials}

  @ttl_ms 1_000

  setup do
    test = self()
    {:ok, clock} = Agent.start_link(fn -> 0 end)

    cache =
      VerifiedCredentials.new(
        ttl_ms: @ttl_ms,
        single_flight: start_supervised!({SingleFlight, name: nil}),
        clock: fn -> Agent.get(clock, & &1) end,
        verify: fn credential, secret ->
          send(test, :full_verification)
          Credential.verify(credential, secret)
        end
      )

    %{cache: cache, clock: clock}
  end

  test "verifies a correct password in full only once", %{cache: cache} do
    credential = credential("s3cret")

    assert VerifiedCredentials.verify(cache, credential, "s3cret")
    assert_received :full_verification

    assert VerifiedCredentials.verify(cache, credential, "s3cret")
    refute_received :full_verification
  end

  for {secret, valid?} <- [{"s3cret", true}, {"wrong", false}] do
    test "simultaneous requests with the password #{secret} share one full check", ctx do
      credential = credential("s3cret")
      test = self()

      slow = %{
        ctx.cache
        | verify: fn credential, secret ->
            send(test, {:verifying, self()})
            receive do: (:go -> Credential.verify(credential, secret))
          end
      }

      requests =
        for _ <- 1..10 do
          Task.async(fn -> VerifiedCredentials.verify(slow, credential, unquote(secret)) end)
        end

      assert_receive {:verifying, leader}
      wait_for_requests(ctx.cache.single_flight, 9)
      send(leader, :go)

      assert Task.await_many(requests) == List.duplicate(unquote(valid?), 10)
      refute_received {:verifying, _pid}
    end
  end

  test "never remembers a wrong password", %{cache: cache} do
    credential = credential("s3cret")
    assert VerifiedCredentials.verify(cache, credential, "s3cret")
    assert_received :full_verification

    for _ <- 1..2 do
      refute VerifiedCredentials.verify(cache, credential, "wrong")
      assert_received :full_verification
    end
  end

  test "a remembered password is useless for another credential", %{cache: cache} do
    assert VerifiedCredentials.verify(cache, credential("s3cret"), "s3cret")
    refute VerifiedCredentials.verify(cache, credential("changed"), "s3cret")
  end

  test "verifies in full again after the time limit and drops expired entries", ctx do
    first = credential("first")
    assert VerifiedCredentials.verify(ctx.cache, first, "first")
    Agent.update(ctx.clock, fn _ -> @ttl_ms end)
    assert_received :full_verification

    assert VerifiedCredentials.verify(ctx.cache, credential("second"), "second")
    assert_received :full_verification
    assert :ets.info(ctx.cache.table, :size) == 1

    assert VerifiedCredentials.verify(ctx.cache, first, "first")
    assert_received :full_verification
  end

  test "keeps neither the password nor a visible key", %{cache: cache} do
    assert VerifiedCredentials.verify(cache, credential("s3cret"), "s3cret")

    refute inspect(:ets.tab2list(cache.table), limit: :infinity) =~ "s3cret"
    refute inspect(cache) =~ "key:"
  end

  test "rejects a password that is not text", %{cache: cache} do
    refute VerifiedCredentials.verify(cache, credential("s3cret"), nil)
  end

  test "a remembered password does not skip the user and group checks", %{cache: cache} do
    {:ok, group} = Group.new(gid: "ops")
    {:ok, user} = User.new(uid: "u1", username: "alice", secret: "s3cret", group: group)
    {:ok, state} = State.put_group(State.new(), group)
    {:ok, state} = State.put_user(state, user)

    assert {:ok, ^user} = Routing.authenticate_snapshot(state, "alice", "s3cret", cache)
    assert_received :full_verification

    disabled = put_in(state.users["u1"], %{user | enabled: false})

    assert {:error, :user_disabled} =
             Routing.authenticate_snapshot(disabled, "alice", "s3cret", cache)

    closed = put_in(state.groups["ops"], %{group | enabled: false})

    assert {:error, :group_disabled} =
             Routing.authenticate_snapshot(closed, "alice", "s3cret", cache)

    removed = %{state | users: %{}}

    assert {:error, :invalid_credentials} =
             Routing.authenticate_snapshot(removed, "alice", "s3cret", cache)

    refute_received :full_verification
  end

  test "a password change takes effect on the next request", %{cache: cache} do
    {:ok, user} = User.new(uid: "u1", username: "alice", secret: "old")
    {:ok, state} = State.put_user(State.new(), user)
    assert {:ok, ^user} = Routing.authenticate_snapshot(state, "alice", "old", cache)

    {:ok, changed} = User.new(uid: "u1", username: "alice", secret: "new")
    {:ok, state} = State.put_user(state, changed)

    assert {:error, :invalid_credentials} =
             Routing.authenticate_snapshot(state, "alice", "old", cache)

    assert {:ok, ^changed} = Routing.authenticate_snapshot(state, "alice", "new", cache)
  end

  defp wait_for_requests(flight, count) do
    case Map.values(:sys.get_state(flight)) do
      [%{waiting: waiting}] when length(waiting) == count -> :ok
      _state -> Process.sleep(1) && wait_for_requests(flight, count)
    end
  end

  defp credential(secret) do
    {:ok, credential} = Credential.hash(secret)
    credential
  end
end
