defmodule JasminEx.Routing.UserTest do
  use ExUnit.Case, async: true

  alias JasminEx.Routing
  alias JasminEx.Routing.Credential
  alias JasminEx.Routing.Filter
  alias JasminEx.Routing.Group
  alias JasminEx.Routing.Routable
  alias JasminEx.Routing.State
  alias JasminEx.Routing.User

  test "hashes the secret and binds an existing group gid" do
    assert {:ok, group} = Group.new(gid: "ops")

    assert {:ok, %User{} = user} =
             User.new(uid: "u1", username: "alice", secret: "s3cret", group: group)

    assert user.uid == "u1"
    assert user.gid == "ops"
    assert user.username == "alice"
    assert user.enabled == true
    assert %Credential{algorithm: "pbkdf2-hmac-sha256-v1", iterations: 600_000} = user.credential
    assert Credential.verify(user.credential, "s3cret")
    refute inspect(user) =~ "s3cret"
    refute inspect(user) =~ inspect(user.credential.digest)
  end

  test "rejects users with an invalid group or invalid identity fields" do
    assert {:ok, group} = Group.new(gid: "ops")

    assert {:error, :unknown_group} =
             User.new(uid: "u1", username: "alice", secret: "s3cret", group: nil)

    assert {:error, :invalid_uid} =
             User.new(
               uid: "this-uid-is-too-long",
               username: "alice",
               secret: "s3cret",
               group: group
             )

    assert {:error, :invalid_username} =
             User.new(uid: "u1", username: "alice-is-too-long", secret: "s3cret", group: group)

    assert {:error, :invalid_secret} =
             User.new(uid: "u1", username: "alice", secret: "", group: group)

    assert {:error, :invalid_enabled} =
             User.new(
               uid: "u1",
               username: "alice",
               secret: "s3cret",
               group: group,
               enabled: :no
             )
  end

  test "accepts a user into state only when the group exists and the username is unique" do
    assert {:ok, group} = Group.new(gid: "ops")
    assert {:ok, state} = State.put_group(State.new(), group)

    assert {:ok, alice} =
             User.new(uid: "u1", username: "alice", secret: "s3cret", group: group)

    assert {:ok, %State{} = state} = State.put_user(state, alice)
    assert %User{uid: "u1", username: "alice"} = state.users["u1"]

    assert {:ok, duplicate} =
             User.new(uid: "u2", username: "alice", secret: "other", group: group)

    assert {:error, :duplicate_username} = State.put_user(state, duplicate)
    assert {:error, :unknown_group} = State.put_user(State.new(), alice)
  end

  test "a user without a group authenticates, routes by user, and never matches a group filter" do
    assert {:ok, %User{gid: nil} = user} =
             User.new(uid: "u1", username: "alice", secret: "s3cret")

    assert {:ok, state} = State.put_user(State.new(), user)
    assert {:ok, %User{uid: "u1"}} = Routing.authenticate_snapshot(state, "alice", "s3cret")

    assert {:error, :invalid_credentials} =
             Routing.authenticate_snapshot(state, "alice", "wrong")

    attrs = [user: user, source: "1616", destination: "21200000", content: "hi"]
    assert {:ok, routable} = Routable.new([group: nil] ++ attrs)
    {:ok, by_user} = Filter.User.new(uid: "u1")
    {:ok, by_group} = Filter.Group.new(gid: "ops")
    assert Filter.match?([by_user], routable)
    refute Filter.match?([by_group], routable)

    {:ok, group} = Group.new(gid: "ops")
    assert {:error, :invalid_group} = Routable.new([group: group] ++ attrs)
  end

  test "a gid passed instead of a group is rejected, not ignored" do
    assert {:error, :unknown_group} =
             User.new(uid: "u1", username: "alice", secret: "s3cret", gid: "ops")
  end

  test "a grouped user still fails closed without its group" do
    assert {:ok, group} = Group.new(gid: "ops")
    assert {:ok, user} = User.new(uid: "u1", username: "alice", secret: "s3cret", group: group)

    assert {:error, :invalid_group} =
             Routable.new(
               user: user,
               group: nil,
               source: "1616",
               destination: "21200000",
               content: "hi"
             )

    orphaned = %State{users: %{"u1" => user}}

    assert {:error, :group_disabled} =
             Routing.authenticate_snapshot(orphaned, "alice", "s3cret")
  end

  test "new and existing users default DLR permissions to true" do
    assert {:ok, group} = Group.new(gid: "ops")

    assert {:ok, %User{} = user} =
             User.new(uid: "u1", username: "alice", secret: "s3cret", group: group)

    assert user.set_dlr_level == true
    assert user.http_set_dlr_method == true
  end

  test "explicit false DLR permissions survive User construction" do
    assert {:ok, group} = Group.new(gid: "ops")

    assert {:ok, %User{} = user} =
             User.new(
               uid: "u1",
               username: "alice",
               secret: "s3cret",
               group: group,
               set_dlr_level: false,
               http_set_dlr_method: false
             )

    assert user.set_dlr_level == false
    assert user.http_set_dlr_method == false
  end

  test "invalid non-boolean DLR permissions are rejected" do
    assert {:ok, group} = Group.new(gid: "ops")

    assert {:error, :invalid_dlr_permission} =
             User.new(
               uid: "u1",
               username: "alice",
               secret: "s3cret",
               group: group,
               set_dlr_level: :no
             )

    assert {:error, :invalid_dlr_permission} =
             User.new(
               uid: "u1",
               username: "alice",
               secret: "s3cret",
               group: group,
               http_set_dlr_method: "false"
             )

    assert {:ok, user} = User.new(uid: "u1", username: "alice", secret: "s3cret", group: group)
    assert {:error, :invalid_dlr_permission} = User.set_dlr_level(user, :no)
    assert {:error, :invalid_dlr_permission} = User.set_http_set_dlr_method(user, 0)
    assert user.set_dlr_level == true
    assert user.http_set_dlr_method == true
    assert {:ok, %User{set_dlr_level: false}} = User.set_dlr_level(user, false)
    assert {:ok, %User{http_set_dlr_method: false}} = User.set_http_set_dlr_method(user, false)
  end
end
