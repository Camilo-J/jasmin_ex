defmodule JasminEx.MtSubmitPipeline.ConcatReference.Memory do
  @moduledoc """
  In-memory test adapter implementing the same per-destination lease, rotating
  cursor, expiry, exhaustion, and owner-checked release semantics as the Valkey
  allocator. Intended for unit tests only; not durable across restarts.
  """

  use GenServer

  @behaviour JasminEx.MtSubmitPipeline.ConcatReference

  alias JasminEx.MtSubmitPipeline.ConcatReference.Lease

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    case Keyword.get(opts, :name) do
      nil -> GenServer.start_link(__MODULE__, :ok)
      name -> GenServer.start_link(__MODULE__, :ok, name: name)
    end
  end

  @spec store(GenServer.server()) :: {__MODULE__, GenServer.server()}
  def store(server), do: {__MODULE__, server}

  @impl JasminEx.MtSubmitPipeline.ConcatReference
  def allocate(server, domain, owner_id, ttl_ms, now_ms) do
    GenServer.call(server, {:allocate, domain, owner_id, ttl_ms, now_ms})
  catch
    :exit, _reason -> {:error, :unavailable}
  end

  @impl JasminEx.MtSubmitPipeline.ConcatReference
  def release(server, %Lease{} = lease) do
    GenServer.call(server, {:release, lease})
  catch
    :exit, _reason -> {:error, :unavailable}
  end

  @impl GenServer
  def init(:ok), do: {:ok, %{domains: %{}}}

  @impl GenServer
  def handle_call({:allocate, domain, owner_id, ttl_ms, now_ms}, _from, state) do
    bucket = Map.get(state.domains, domain, %{cursor: 0, leases: %{}})

    case find_available_reference(bucket, now_ms) do
      {:ok, ref} ->
        expires_at_ms = now_ms + ttl_ms

        updated_bucket = %{
          cursor: ref,
          leases: Map.put(bucket.leases, ref, {expires_at_ms, owner_id})
        }

        lease = %Lease{
          domain: domain,
          reference: ref,
          owner_id: owner_id,
          expires_at_ms: expires_at_ms
        }

        {:reply, {:ok, lease}, put_in(state, [:domains, domain], updated_bucket)}

      :exhausted ->
        {:reply, {:error, :exhausted}, state}
    end
  end

  @impl GenServer
  def handle_call(
        {:release, %Lease{domain: domain, reference: ref, owner_id: owner_id}},
        _from,
        state
      ) do
    case get_in(state, [:domains, domain, :leases, ref]) do
      {_expires_at_ms, ^owner_id} ->
        updated_state =
          update_in(state, [:domains, domain, :leases], &Map.delete(&1, ref))

        {:reply, :released, updated_state}

      _other ->
        {:reply, :not_owned, state}
    end
  end

  defp find_available_reference(%{cursor: cursor, leases: leases}, now_ms) do
    Enum.find_value(1..255, :exhausted, fn offset ->
      candidate = rem(cursor + offset - 1, 255) + 1

      case Map.get(leases, candidate) do
        nil -> {:ok, candidate}
        {expires_at_ms, _owner} when expires_at_ms <= now_ms -> {:ok, candidate}
        _active -> nil
      end
    end)
  end
end
