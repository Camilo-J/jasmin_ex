defmodule JasminEx.Routing do
  @moduledoc """
  Public context for MT routing identity, eligibility, and resolution.
  """

  alias JasminEx.Routing.ConnectorRef
  alias JasminEx.Routing.Group
  alias JasminEx.Routing.Routable
  alias JasminEx.Routing.Route
  alias JasminEx.Routing.Router
  alias JasminEx.Routing.RouteTable
  alias JasminEx.Routing.State
  alias JasminEx.Routing.Telemetry
  alias JasminEx.Routing.User
  alias JasminEx.Routing.VerifiedCredentials

  defdelegate snapshot(server), to: Router
  defdelegate put_group(server, attrs), to: Router
  defdelegate put_user(server, attrs), to: Router
  defdelegate put_route(server, attrs), to: Router
  defdelegate delete_group(server, gid), to: Router

  defdelegate set_dlr_level(server, uid, value), to: Router
  defdelegate set_http_set_dlr_method(server, uid, value), to: Router

  @doc "Checks a password and that its user may send. Without a cache, every call runs the slow hash."
  @spec authenticate(GenServer.server(), String.t(), term(), VerifiedCredentials.t() | nil) ::
          {:ok, User.t()} | {:error, :invalid_credentials | :user_disabled | :group_disabled}
  def authenticate(server, username, secret, cache \\ nil) do
    authenticate_snapshot(Router.snapshot(server), username, secret, cache)
  end

  @spec authenticate_snapshot(State.t(), String.t(), term(), VerifiedCredentials.t() | nil) ::
          {:ok, User.t()} | {:error, :invalid_credentials | :user_disabled | :group_disabled}
  def authenticate_snapshot(%State{} = state, username, secret, cache \\ nil) do
    result =
      case find_user(state.users, username) do
        nil -> {:error, :invalid_credentials}
        user -> eligibility(state, user, secret, cache)
      end

    Telemetry.emit([:auth], %{}, %{result: class(result)})
    result
  end

  defp eligibility(state, user, secret, cache) do
    cond do
      not VerifiedCredentials.verify(cache, user.credential, secret) ->
        {:error, :invalid_credentials}

      not user.enabled ->
        {:error, :user_disabled}

      not group_enabled?(state, user.gid) ->
        {:error, :group_disabled}

      true ->
        {:ok, user}
    end
  end

  @spec resolve(GenServer.server(), Routable.t()) :: {:ok, ConnectorRef.t()} | {:error, :no_route}
  def resolve(server, %Routable{} = routable) do
    resolve_snapshot(Router.snapshot(server), routable)
  end

  @spec resolve_snapshot(State.t(), Routable.t()) :: {:ok, ConnectorRef.t()} | {:error, :no_route}
  def resolve_snapshot(%State{routes: table}, %Routable{} = routable) do
    started = System.monotonic_time()

    {result, order} =
      case RouteTable.winning_route(table, routable) do
        %Route{connector: connector, order: order} -> {{:ok, connector}, order}
        nil -> {{:error, :no_route}, nil}
      end

    Telemetry.emit([:resolve], %{duration: System.monotonic_time() - started}, %{
      result: class(result),
      order: order
    })

    result
  end

  defp class({:ok, _value}), do: :ok
  defp class({:error, reason}), do: reason

  defp group_enabled?(_state, nil), do: true
  defp group_enabled?(%{groups: groups}, gid), do: match?(%Group{enabled: true}, groups[gid])

  defp find_user(users, username) do
    Enum.find_value(users, fn {_uid, user} -> user.username == username && user end)
  end
end
