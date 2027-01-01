defmodule JasminEx.Routing.SnapshotTest.InjectedOps do
  @moduledoc false
  alias JasminEx.Routing.FileOps
  def mkdir_p(path), do: FileOps.mkdir_p(path)
  def write(path, data), do: maybe(:write, path, fn -> FileOps.write(path, data) end)
  def fsync(path), do: maybe(:fsync, path, fn -> FileOps.fsync(path) end)
  def rename(from, to), do: maybe(:rename, to, fn -> FileOps.rename(from, to) end)
  def chmod(path, mode), do: FileOps.chmod(path, mode)
  def read(path), do: FileOps.read(path)

  defp maybe(op, path, fun),
    do: if(String.contains?(path, "fail-#{op}"), do: {:error, :eio}, else: fun.())
end

defmodule JasminEx.Routing.SnapshotTest do
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  alias JasminEx.Routing

  alias JasminEx.Routing.{
    Config,
    ConnectorRef,
    Credential,
    Filter,
    Group,
    Route,
    Snapshot,
    State,
    User
  }

  test "restart restores equivalent state and corrupt restore fails closed", %{tmp_dir: tmp_dir} do
    config = tmp_config(tmp_dir, "restart")
    state = persisted_state()
    assert :ok = Snapshot.write(state, config)
    assert {:ok, restored} = Snapshot.restore(config)
    assert restored == state
    assert Credential.verify(restored.users["u1"].credential, "s3cret")
    assert {:ok, %File.Stat{mode: dir_mode}} = File.stat(Path.dirname(config.snapshot_path))
    assert {:ok, %File.Stat{mode: file_mode}} = File.stat(config.snapshot_path)
    assert Bitwise.band(dir_mode, 0o777) == 0o700
    assert Bitwise.band(file_mode, 0o777) == 0o600

    File.write!(config.snapshot_path, "not-json")
    assert {:error, {:restore_failed, :invalid_json}} = Snapshot.restore(config)
    File.write!(config.snapshot_path, <<128, 4, 95, 0>>)
    assert {:error, {:restore_failed, :invalid_json}} = Snapshot.restore(config)

    File.write!(
      config.snapshot_path,
      ~s({"version":7,"revision":0,"groups":[],"users":[]})
    )

    assert {:error, {:restore_failed, :invalid_state}} = Snapshot.restore(config)

    File.write!(
      config.snapshot_path,
      ~s({"version":1,"revision":0,"groups":[],"users":[{"uid":"u1","gid":"missing","username":"a","enabled":true,"credential":{}}],"routes":[]})
    )

    assert {:error, {:restore_failed, :invalid_state}} = Snapshot.restore(config)
  end

  test "router writes before publish, injected I/O fails closed, missing file is empty", %{
    tmp_dir: tmp_dir
  } do
    Enum.each([:write, :fsync, :rename], fn op ->
      config = tmp_config(tmp_dir, "fail-#{op}", __MODULE__.InjectedOps)
      router = start_supervised!({Routing.Router, [config: config]}, id: {:fail, op})
      before = Routing.snapshot(router)
      assert {:error, :snapshot_failed} = Routing.put_group(router, gid: "ops")
      assert Routing.snapshot(router) == before
      refute File.exists?(config.snapshot_path)
    end)

    router =
      start_supervised!({Routing.Router, [config: tmp_config(tmp_dir, "invalid")]}, id: :invalid)

    before = Routing.snapshot(router)
    assert {:error, :invalid_gid} = Routing.put_group(router, gid: "bad!")
    assert Routing.snapshot(router) == before

    missing = tmp_config(tmp_dir, "missing")
    assert {:ok, %State{groups: %{}} = empty} = Snapshot.restore(missing)
    assert empty == State.new()
    router = start_supervised!({Routing.Router, [config: missing]}, id: :missing)
    assert Routing.snapshot(router) == State.new()
    assert {:ok, group} = Routing.put_group(router, gid: "ops")
    assert Routing.snapshot(router).groups["ops"] == group
    assert Routing.snapshot(router).revision == 1
    assert File.exists?(missing.snapshot_path)
    restarted = start_supervised!({Routing.Router, [config: missing]}, id: :restarted)
    assert Routing.snapshot(restarted).groups["ops"] == group
    corrupt = tmp_config(tmp_dir, "startup-corrupt")
    File.mkdir_p!(Path.dirname(corrupt.snapshot_path))
    File.write!(corrupt.snapshot_path, "not-json")

    assert {:error, {{:restore_failed, :invalid_json}, _}} =
             start_supervised({Routing.Router, [config: corrupt]}, id: :corrupt)
  end

  test "v7 drops northbound SMPP fields; older snapshots that carry them still restore", %{
    tmp_dir: tmp_dir
  } do
    config = tmp_config(tmp_dir, "v7")
    assert :ok = Snapshot.write(persisted_state(), config)

    assert %{"version" => 7, "users" => [encoded]} =
             config.snapshot_path |> File.read!() |> :json.decode()

    refute Map.has_key?(encoded, "smpp_credential")
    refute Map.has_key?(encoded, "max_bindings")
    assert {:ok, restored} = Snapshot.restore(config)
    assert Credential.verify(restored.users["u1"].credential, "s3cret")

    populated_smpp_user =
      Map.merge(hd(legacy(3)["users"]), %{
        "smpp_credential" => %{
          "algorithm" => "pbkdf2-hmac-sha256-v1",
          "iterations" => 600_000,
          "salt" => "BBBBBBBBBBBBBBBBBBBBBB==",
          "digest" => "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB="
        },
        "max_bindings" => 2
      })

    v3_with_smpp = Map.put(legacy(3), "users", [populated_smpp_user])
    assert {:ok, v3} = Snapshot.restore(write_json(tmp_dir, "v3", v3_with_smpp))
    assert %User{uid: "u1", username: "alice"} = user = v3.users["u1"]
    refute Map.has_key?(user, :smpp_credential)
    refute Map.has_key?(user, :max_bindings)

    v6_with_smpp =
      Map.merge(legacy(3), %{
        "version" => 6,
        "users" => [
          Map.merge(populated_smpp_user, %{
            "set_dlr_level" => false,
            "http_set_dlr_method" => true
          })
        ],
        "segment_dispatches" => []
      })

    v6_config = write_json(tmp_dir, "v6-smpp", v6_with_smpp)
    assert {:ok, v6} = Snapshot.restore(v6_config)

    assert %User{
             uid: "u1",
             username: "alice",
             set_dlr_level: false,
             http_set_dlr_method: true
           } = v6_user = v6.users["u1"]

    refute Map.has_key?(v6_user, :smpp_credential)
    refute Map.has_key?(v6_user, :max_bindings)

    assert :ok = Snapshot.write(v6, v6_config)
    rewritten = File.read!(v6_config.snapshot_path)
    refute rewritten =~ "smpp_credential"
    refute rewritten =~ "max_bindings"
    refute rewritten =~ "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB="

    assert {:error, {:restore_failed, :invalid_state}} =
             Snapshot.restore(write_json(tmp_dir, "v6-legacy", Map.put(legacy(2), "version", 6)))
  end

  test "v6 snapshots with billing data restore identities and routes without it", %{
    tmp_dir: tmp_dir
  } do
    user =
      Map.merge(hd(legacy(3)["users"]), %{
        "balance_minor" => 500,
        "submit_quota" => 3,
        "set_dlr_level" => false,
        "http_set_dlr_method" => true
      })

    route = %{
      "kind" => "static",
      "order" => 10,
      "connector" => %{"type" => "smpp_client", "id" => "smpp-t"},
      "filters" => [],
      "rate_minor" => 100,
      "precharge_percent" => 10
    }

    v6 =
      Map.merge(legacy(3), %{
        "version" => 6,
        "users" => [user],
        "routes" => [route],
        "reservations" => [%{"bill_id" => "bill-1"}],
        "tombstones" => [%{"bill_id" => "bill-2"}],
        "segment_dispatches" => []
      })

    config = write_json(tmp_dir, "v6-billing", v6)
    assert {:ok, state} = Snapshot.restore(config)
    assert %User{uid: "u1", set_dlr_level: false} = state.users["u1"]
    assert %Route{order: 10} = state.routes.routes[10]

    assert :ok = Snapshot.write(state, config)
    written = config.snapshot_path |> File.read!() |> :json.decode()

    assert Enum.sort(Map.keys(written)) == ["groups", "revision", "routes", "users", "version"]
    refute File.read!(config.snapshot_path) =~ ~r/balance|quota|rate|precharge|bill/
    assert Snapshot.restore(config) == {:ok, state}
  end

  test "only version 7 accepts a user without a group", %{tmp_dir: tmp_dir} do
    flags = %{"gid" => :null, "set_dlr_level" => true, "http_set_dlr_method" => true}
    ungrouped = Map.put(legacy(3), "users", [Map.merge(hd(legacy(3)["users"]), flags)])

    for version <- 1..6 do
      config = write_json(tmp_dir, "null-gid-v#{version}", %{ungrouped | "version" => version})
      assert {:error, {:restore_failed, :invalid_state}} = Snapshot.restore(config)
    end

    config = write_json(tmp_dir, "null-gid-v7", %{ungrouped | "version" => 7})
    assert {:ok, %State{users: %{"u1" => %User{gid: nil}}}} = Snapshot.restore(config)
  end

  test "users without a group round-trip and survive group deletion", %{tmp_dir: tmp_dir} do
    config = tmp_config(tmp_dir, "ungrouped")
    router = start_supervised!({Routing.Router, [config: config]}, id: :ungrouped)
    {:ok, group} = Routing.put_group(router, gid: "ops")
    {:ok, _} = Routing.put_user(router, uid: "u1", username: "alice", secret: "a", group: group)
    {:ok, _} = Routing.put_user(router, uid: "u2", username: "bob", secret: "b")

    assert {:ok, restored} = Snapshot.restore(config)
    assert restored == Routing.snapshot(router)
    assert restored.users["u2"].gid == nil

    assert {:ok, "ops"} = Routing.delete_group(router, "ops")
    assert Map.keys(Routing.snapshot(router).users) == ["u2"]
    assert {:ok, %User{uid: "u2"}} = Routing.authenticate(router, "bob", "b")
  end

  test "v4 writes DLR permission flags; v1-v3 default true; false round-trips", %{
    tmp_dir: tmp_dir
  } do
    assert {:ok, v1} = Snapshot.restore(write_json(tmp_dir, "v1-dlr", legacy(1)))
    assert v1.users["u1"].set_dlr_level == true
    assert v1.users["u1"].http_set_dlr_method == true
    assert {:ok, v2} = Snapshot.restore(write_json(tmp_dir, "v2-dlr", legacy(2)))
    assert v2.users["u1"].set_dlr_level == true
    assert v2.users["u1"].http_set_dlr_method == true
    assert {:ok, v3} = Snapshot.restore(write_json(tmp_dir, "v3-dlr", legacy(3)))
    assert v3.users["u1"].set_dlr_level == true
    assert v3.users["u1"].http_set_dlr_method == true

    {:ok, user} = User.set_dlr_level(persisted_state().users["u1"], false)
    {:ok, user} = User.set_http_set_dlr_method(user, false)
    {:ok, state} = State.put_user(%{persisted_state() | users: %{}}, user)
    config = tmp_config(tmp_dir, "v4-dlr")
    assert :ok = Snapshot.write(state, config)

    assert %{"version" => 7, "users" => [encoded]} =
             config.snapshot_path |> File.read!() |> :json.decode()

    assert encoded["set_dlr_level"] == false
    assert encoded["http_set_dlr_method"] == false
    assert {:ok, restored} = Snapshot.restore(config)
    assert restored.users["u1"].set_dlr_level == false
    assert restored.users["u1"].http_set_dlr_method == false

    assert {:error, {:restore_failed, :invalid_state}} =
             Snapshot.restore(write_json(tmp_dir, "v6", Map.put(legacy(2), "version", 6)))

    assert {:error, {:restore_failed, :unsupported_version}} =
             Snapshot.restore(write_json(tmp_dir, "v8", Map.put(legacy(2), "version", 8)))
  end

  test "missing restore stays empty when leftover /tmp/jr-missing snapshot exists", %{
    tmp_dir: tmp_dir
  } do
    leftover_path = plant_leftover_snapshot("jr-missing-1")
    config = tmp_config(tmp_dir, "missing")
    refute config.snapshot_path == leftover_path
    assert isolated_snapshot_path?(config.snapshot_path, tmp_dir)
    assert {:ok, empty} = Snapshot.restore(config)
    assert empty == State.new()
  end

  test "router start on isolated missing path ignores leftover /tmp/jr snapshot", %{
    tmp_dir: tmp_dir
  } do
    leftover_path = plant_leftover_snapshot("jr-router-missing-leftover")
    config = tmp_config(tmp_dir, "router-missing")
    refute config.snapshot_path == leftover_path
    assert isolated_snapshot_path?(config.snapshot_path, tmp_dir)
    router = start_supervised!({Routing.Router, [config: config]})
    assert Routing.snapshot(router) == State.new()
  end

  defp persisted_state do
    {:ok, group} = Group.new(gid: "ops")
    {:ok, user} = User.new(uid: "u1", username: "alice", secret: "s3cret", group: group)
    {:ok, connector} = ConnectorRef.new("smpp-t")
    {:ok, dest} = Filter.Destination.new(address: "21200000")
    {:ok, route} = Route.new(kind: :static, order: 10, connector: connector, filters: [dest])
    {:ok, state} = State.put_group(State.new(), group)
    {:ok, state} = State.put_user(state, user)
    {:ok, state} = State.put_route(state, route)
    %{state | revision: 3}
  end

  defp plant_leftover_snapshot(name) do
    leftover_dir = Path.join(System.tmp_dir!(), name)
    leftover_path = Path.join(leftover_dir, "routing-v1.json")
    created_leftover_dir? = not File.dir?(leftover_dir)
    File.mkdir_p!(leftover_dir)
    on_exit(fn -> cleanup_leftover(leftover_dir, leftover_path, created_leftover_dir?) end)
    assert :ok = Snapshot.write(persisted_state(), Config.new(snapshot_path: leftover_path))
    leftover_path
  end

  defp cleanup_leftover(dir, path, created_dir?) do
    if created_dir?, do: File.rm_rf(dir), else: File.rm(path)
  end

  defp tmp_config(tmp_dir, label, file_ops \\ nil) do
    Config.new(
      snapshot_path: Path.join([tmp_dir, label, "routing-v1.json"]),
      file_ops: file_ops
    )
  end

  defp write_json(tmp_dir, label, map) do
    config = tmp_config(tmp_dir, label)
    File.mkdir_p!(Path.dirname(config.snapshot_path))
    File.write!(config.snapshot_path, map |> :json.encode() |> IO.iodata_to_binary())
    config
  end

  @v1_json ~s({"version":1,"revision":1,"groups":[{"gid":"ops","enabled":true}],"users":[{"uid":"u1","gid":"ops","username":"alice","enabled":true,"credential":{"algorithm":"pbkdf2-hmac-sha256-v1","iterations":600000,"salt":"AAAAAAAAAAAAAAAAAAAAAA==","digest":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}],"routes":[]})

  defp legacy(1), do: :json.decode(@v1_json)

  defp legacy(2) do
    v1 = legacy(1)
    user = Map.merge(hd(v1["users"]), %{"balance_minor" => :null, "submit_quota" => :null})
    Map.merge(v1, %{"version" => 2, "users" => [user], "reservations" => [], "tombstones" => []})
  end

  defp legacy(3) do
    user =
      Map.merge(hd(legacy(2)["users"]), %{
        "smpp_credential" => :null,
        "max_bindings" => 0
      })

    Map.merge(legacy(2), %{"version" => 3, "users" => [user]})
  end

  defp isolated_snapshot_path?(path, tmp_dir) do
    expanded = Path.expand(path)
    base = Path.expand(tmp_dir)
    String.starts_with?(expanded, base <> "/") or Path.dirname(expanded) == base
  end
end
