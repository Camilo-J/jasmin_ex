defmodule JasminEx.Routing.State do
  @moduledoc false

  alias JasminEx.Routing.Group
  alias JasminEx.Routing.Route
  alias JasminEx.Routing.RouteTable
  alias JasminEx.Routing.User

  defstruct groups: %{},
            users: %{},
            routes: %RouteTable{},
            revision: 0

  @type t :: %__MODULE__{
          groups: %{optional(String.t()) => Group.t()},
          users: %{optional(String.t()) => User.t()},
          routes: RouteTable.t(),
          revision: non_neg_integer()
        }

  @spec new() :: t()
  def new, do: %__MODULE__{}

  @spec put_group(t(), Group.t()) :: {:ok, t()}
  def put_group(%__MODULE__{} = state, %Group{gid: gid} = group) do
    {:ok, %{state | groups: Map.put(state.groups, gid, group)}}
  end

  @spec put_user(t(), User.t()) :: {:ok, t()} | {:error, :unknown_group | :duplicate_username}
  def put_user(%__MODULE__{} = state, %User{uid: uid, gid: gid, username: username} = user) do
    cond do
      not is_nil(gid) and not Map.has_key?(state.groups, gid) ->
        {:error, :unknown_group}

      username_taken?(state.users, uid, username) ->
        {:error, :duplicate_username}

      true ->
        {:ok, %{state | users: Map.put(state.users, uid, user)}}
    end
  end

  @spec put_route(t(), Route.t()) :: {:ok, t()} | {:error, :invalid_order}
  def put_route(%__MODULE__{} = state, %Route{} = route) do
    with {:ok, table} <- RouteTable.put(state.routes, route) do
      {:ok, %{state | routes: table}}
    end
  end

  @spec delete_group(t(), term()) :: {:ok, t()} | {:error, :unknown_group}
  def delete_group(%__MODULE__{} = state, gid) when is_binary(gid) do
    drop_group(state, Map.pop(state.groups, gid))
  end

  def delete_group(%__MODULE__{}, _gid), do: {:error, :unknown_group}

  @spec set_dlr_level(t(), term(), term()) ::
          {:ok, t(), User.t()} | {:unchanged, User.t()} | {:error, atom()}
  def set_dlr_level(%__MODULE__{} = state, uid, value) when is_binary(uid) do
    put_user_dlr_permission(state, uid, value, :set_dlr_level)
  end

  def set_dlr_level(%__MODULE__{}, _uid, _value), do: {:error, :unknown_user}

  @spec set_http_set_dlr_method(t(), term(), term()) ::
          {:ok, t(), User.t()} | {:unchanged, User.t()} | {:error, atom()}
  def set_http_set_dlr_method(%__MODULE__{} = state, uid, value) when is_binary(uid) do
    put_user_dlr_permission(state, uid, value, :http_set_dlr_method)
  end

  def set_http_set_dlr_method(%__MODULE__{}, _uid, _value), do: {:error, :unknown_user}

  defp drop_group(_state, {nil, _groups}), do: {:error, :unknown_group}

  defp drop_group(state, {%Group{gid: gid}, groups}) do
    users = Map.reject(state.users, fn {_uid, user} -> user.gid == gid end)
    {:ok, %{state | groups: groups, users: users}}
  end

  defp username_taken?(users, uid, username) do
    Enum.any?(users, fn {existing_uid, user} ->
      existing_uid != uid and user.username == username
    end)
  end

  defp put_user_dlr_permission(state, uid, value, field) do
    with {:ok, user} <- fetch_user(state, uid),
         {:ok, user} <- apply_dlr_permission(user, field, value) do
      if Map.fetch!(state.users[uid], field) == Map.fetch!(user, field) do
        {:unchanged, user}
      else
        {:ok, %{state | users: Map.put(state.users, uid, user)}, user}
      end
    end
  end

  defp apply_dlr_permission(user, :set_dlr_level, value), do: User.set_dlr_level(user, value)

  defp apply_dlr_permission(user, :http_set_dlr_method, value),
    do: User.set_http_set_dlr_method(user, value)

  defp fetch_user(state, uid) do
    case Map.fetch(state.users, uid) do
      {:ok, user} -> {:ok, user}
      :error -> {:error, :unknown_user}
    end
  end
end
