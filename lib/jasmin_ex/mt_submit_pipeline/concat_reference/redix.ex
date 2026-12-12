defmodule JasminEx.MtSubmitPipeline.ConcatReference.Redix do
  @moduledoc """
  Valkey/Redis-backed durable multipart reference allocator.

  Stores each destination's `1..255` lease table and rotating cursor inside a
  single namespaced hash key and executes allocation and owner-checked release
  via atomic single-key Lua scripts.
  """

  @behaviour JasminEx.MtSubmitPipeline.ConcatReference

  alias JasminEx.MtSubmitPipeline.ConcatReference.Lease
  alias JasminEx.StateStore.{Config, Key}

  @key_prefix "concat_ref:v1:"

  @allocate_lua """
  local key = KEYS[1]
  local now_ms = tonumber(ARGV[1])
  local ttl_ms = tonumber(ARGV[2])
  local expires_at_str = ARGV[3]
  local owner_id = ARGV[4]

  local cursor = tonumber(redis.call('HGET', key, 'cursor'))
  if not cursor or not (cursor >= 0 and cursor <= 255) or math.floor(cursor) ~= cursor then
    cursor = 0
  end

  local chosen = nil
  for offset = 1, 255 do
    local candidate = ((cursor + offset - 1) % 255) + 1
    local entry = redis.call('HGET', key, tostring(candidate))
    if not entry then
      chosen = candidate
      break
    end

    local sep = string.find(entry, ':', 1, true)
    local exp_str = sep and string.sub(entry, 1, sep - 1) or nil
    local entry_exp = exp_str and string.match(exp_str, '^%-?%d+$') and tonumber(exp_str) or nil
    if entry_exp and entry_exp <= now_ms then
      chosen = candidate
      break
    end
  end

  if not chosen then
    return 0
  end

  redis.call('HSET', key, tostring(chosen), expires_at_str .. ':' .. owner_id, 'cursor', tostring(chosen))
  local current_pttl = redis.call('PTTL', key)
  if current_pttl < ttl_ms then
    redis.call('PEXPIRE', key, ttl_ms)
  end

  return chosen
  """

  @release_lua """
  local key = KEYS[1]
  local field = ARGV[1]
  local owner_id = ARGV[2]

  local entry = redis.call('HGET', key, field)
  if not entry then
    return 0
  end

  local sep = string.find(entry, ':', 1, true)
  if not sep then
    return 0
  end

  local stored_owner = string.sub(entry, sep + 1)
  if stored_owner ~= owner_id then
    return 0
  end

  redis.call('HDEL', key, field)
  return 1
  """

  @spec context(struct()) :: map()
  def context(%Config{} = config) do
    %{
      connection: JasminEx.StateStore.Connection,
      command_timeout_ms: config.command_timeout_ms,
      key_namespace: config.key_namespace
    }
  end

  @spec store(struct()) :: {__MODULE__, map()}
  def store(%Config{} = config), do: {__MODULE__, context(config)}

  @impl true
  def allocate(context, domain, owner_id, ttl_ms, now_ms) do
    expires_at_ms = now_ms + ttl_ms

    case physical_key(context, domain) do
      physical_key when is_binary(physical_key) ->
        eval_allocate(context, physical_key, domain, owner_id, ttl_ms, now_ms, expires_at_ms)

      _other ->
        {:error, :unavailable}
    end
  catch
    :exit, _reason -> {:error, :unavailable}
  end

  @impl true
  def release(context, %Lease{domain: domain, reference: ref, owner_id: owner_id}) do
    case physical_key(context, domain) do
      physical_key when is_binary(physical_key) ->
        eval_release(context, physical_key, ref, owner_id)

      _other ->
        {:error, :unavailable}
    end
  catch
    :exit, _reason -> {:error, :unavailable}
  end

  defp eval_allocate(context, physical_key, domain, owner_id, ttl_ms, now_ms, expires_at_ms) do
    cmd = [
      "EVAL",
      @allocate_lua,
      "1",
      physical_key,
      Integer.to_string(now_ms),
      Integer.to_string(ttl_ms),
      Integer.to_string(expires_at_ms),
      owner_id
    ]

    case command(context, cmd) do
      {:ok, ref} when is_integer(ref) and ref in 1..255 ->
        {:ok,
         %Lease{
           domain: domain,
           reference: ref,
           owner_id: owner_id,
           expires_at_ms: expires_at_ms
         }}

      {:ok, 0} ->
        {:error, :exhausted}

      _other ->
        {:error, :unavailable}
    end
  end

  defp eval_release(context, physical_key, ref, owner_id) do
    cmd = ["EVAL", @release_lua, "1", physical_key, Integer.to_string(ref), owner_id]

    case command(context, cmd) do
      {:ok, 1} -> :released
      {:ok, 0} -> :not_owned
      _other -> {:error, :unavailable}
    end
  end

  defp physical_key(%{key_namespace: namespace}, domain),
    do: Key.encode(namespace, @key_prefix <> domain)

  defp physical_key(_context, _domain), do: {:error, {:invalid_argument, :key_namespace}}

  defp command(
         %{command: command, connection: connection, command_timeout_ms: timeout},
         redis_command
       ),
       do: command.(connection, redis_command, timeout)

  defp command(%{connection: connection, command_timeout_ms: timeout}, redis_command),
    do: Redix.command(connection, redis_command, timeout: timeout)
end
