defmodule JasminEx.MtSubmitPipeline.ConcatReference do
  @moduledoc """
  Public boundary for durable, collision-aware multipart reference allocation.

  Each destination (`to`) owns an independent `1..255` reference space backed by
  a `{module, context}` store adapter. Callers receive a `Lease` with explicit
  ownership and expiration metadata and must fail closed on `:exhausted` or
  `:unavailable` rather than reusing references silently.
  """

  alias JasminEx.MtSubmitPipeline.ConcatReference.Lease

  @default_ttl_ms 3_600_000

  @type concat_reference :: 1..255
  @type store :: {module(), term()}
  @type clock :: (-> integer()) | {module(), term()}
  @type allocate_error :: :exhausted | :unavailable | {:invalid_argument, atom()}
  @type release_result ::
          :released | :not_owned | {:error, :unavailable | {:invalid_argument, atom()}}

  @callback allocate(term(), String.t(), String.t(), pos_integer(), integer()) ::
              {:ok, Lease.t()} | {:error, :exhausted | :unavailable}

  @callback release(term(), Lease.t()) ::
              :released | :not_owned | {:error, :unavailable}

  @spec default_ttl_ms() :: pos_integer()
  def default_ttl_ms, do: @default_ttl_ms

  @doc false
  def child_spec(opts) do
    %{
      id: Keyword.get(opts, :name, __MODULE__),
      start: {__MODULE__, :start_link, [opts]}
    }
  end

  @doc false
  def start_link(opts), do: JasminEx.MtSubmitPipeline.ConcatReference.Memory.start_link(opts)

  @doc false
  def next(server) do
    case allocate({JasminEx.MtSubmitPipeline.ConcatReference.Memory, server}, "__legacy__") do
      {:ok, %Lease{reference: reference}} -> {:ok, reference}
      {:error, _reason} -> {:error, :unavailable}
    end
  end

  @spec allocate(store() | term(), String.t(), keyword()) ::
          {:ok, Lease.t()} | {:error, allocate_error()}
  def allocate(store, domain, opts \\ [])

  def allocate(_store, domain, _opts) when not is_binary(domain) or byte_size(domain) == 0,
    do: {:error, {:invalid_argument, :domain}}

  def allocate(_store, _domain, opts) when not is_list(opts),
    do: {:error, {:invalid_argument, :opts}}

  def allocate({module, context}, domain, opts) when is_atom(module) and not is_nil(module) do
    with {:ok, ttl_ms} <- validate_ttl(Keyword.get(opts, :ttl_ms, @default_ttl_ms)),
         {:ok, owner_id} <- validate_owner_id(Keyword.get(opts, :owner_id)),
         {:ok, now_ms} <- resolve_now_ms(Keyword.get(opts, :clock)) do
      dispatch_allocate(module, context, domain, owner_id, ttl_ms, now_ms)
    end
  end

  def allocate(_store, _domain, _opts), do: {:error, :unavailable}

  @spec release(store() | term(), Lease.t()) :: release_result()
  def release(
        {module, context},
        %Lease{domain: domain, reference: ref, owner_id: owner_id} = lease
      )
      when is_atom(module) and not is_nil(module) and is_binary(domain) and byte_size(domain) > 0 and
             ref in 1..255 and is_binary(owner_id) and byte_size(owner_id) > 0 do
    case module.release(context, lease) do
      :released -> :released
      :not_owned -> :not_owned
      _other -> {:error, :unavailable}
    end
  rescue
    _error -> {:error, :unavailable}
  catch
    :exit, _reason -> {:error, :unavailable}
    :throw, _value -> {:error, :unavailable}
  end

  def release({module, _context}, _lease) when is_atom(module) and not is_nil(module),
    do: {:error, {:invalid_argument, :lease}}

  def release(_store, _lease), do: {:error, :unavailable}

  defp dispatch_allocate(module, context, domain, owner_id, ttl_ms, now_ms) do
    case module.allocate(context, domain, owner_id, ttl_ms, now_ms) do
      {:ok,
       %Lease{
         domain: ^domain,
         reference: ref,
         owner_id: ^owner_id,
         expires_at_ms: expires_at_ms
       } = lease}
      when ref in 1..255 and is_integer(expires_at_ms) ->
        {:ok, lease}

      {:error, :exhausted} ->
        {:error, :exhausted}

      _other ->
        {:error, :unavailable}
    end
  rescue
    _error -> {:error, :unavailable}
  catch
    :exit, _reason -> {:error, :unavailable}
    :throw, _value -> {:error, :unavailable}
  end

  defp validate_ttl(ttl_ms) when is_integer(ttl_ms) and ttl_ms > 0, do: {:ok, ttl_ms}
  defp validate_ttl(_ttl_ms), do: {:error, {:invalid_argument, :ttl_ms}}

  defp validate_owner_id(nil),
    do: {:ok, Base.url_encode64(:crypto.strong_rand_bytes(12), padding: false)}

  defp validate_owner_id(owner_id) when is_binary(owner_id) and byte_size(owner_id) > 0,
    do: {:ok, owner_id}

  defp validate_owner_id(_owner_id), do: {:error, {:invalid_argument, :owner_id}}

  defp resolve_now_ms(nil), do: {:ok, System.system_time(:millisecond)}

  defp resolve_now_ms(clock) when is_function(clock, 0) do
    case clock.() do
      now_ms when is_integer(now_ms) -> {:ok, now_ms}
      _other -> {:error, {:invalid_argument, :clock}}
    end
  end

  defp resolve_now_ms({module, context}) when is_atom(module) and not is_nil(module) do
    case module.now_ms(context) do
      now_ms when is_integer(now_ms) -> {:ok, now_ms}
      _other -> {:error, {:invalid_argument, :clock}}
    end
  end

  defp resolve_now_ms(_clock), do: {:error, {:invalid_argument, :clock}}
end
