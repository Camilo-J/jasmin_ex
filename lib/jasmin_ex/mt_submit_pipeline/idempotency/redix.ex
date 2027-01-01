defmodule JasminEx.MtSubmitPipeline.Idempotency.Redix do
  @moduledoc """
  Valkey/Redis-backed idempotency records.

  Each record is one namespaced hash, and every operation is one single-key Lua
  script. The key expiry is set once, when the record is created.
  """

  @behaviour JasminEx.MtSubmitPipeline.Idempotency

  alias JasminEx.StateStore.{Config, Key}

  @key_prefix "idem:v1:"

  @claim_lua """
  local key = KEYS[1]
  local now = tonumber(ARGV[1])

  local function create()
    redis.call('DEL', key)
    redis.call('HSET', key, 'v', '1', 'fp', ARGV[2], 'mid', ARGV[3], 'state', 'pending',
      'owner', ARGV[4], 'lease', now + tonumber(ARGV[5]), 'created', now,
      'expires', now + tonumber(ARGV[6]))
    redis.call('PEXPIRE', key, ARGV[6])
    return {'new'}
  end

  local expires = redis.call('HGET', key, 'expires')
  if not expires or now >= tonumber(expires) then return create() end

  local r = redis.call('HMGET', key, 'v', 'fp', 'mid', 'state', 'lease', 'created',
    'connector', 'concat', 'reference')
  if r[1] ~= '1' then return {'unsupported'} end
  if r[2] ~= ARGV[2] then return {'reused'} end
  if r[4] == 'accepted' then return {'replay', r[3]} end
  if tonumber(r[5]) > now then return {'in_progress'} end
  if now - tonumber(r[6]) >= tonumber(ARGV[7]) then
    if r[7] then return {'unresolved'} end
    return create()
  end

  redis.call('HSET', key, 'owner', ARGV[4], 'lease', now + tonumber(ARGV[5]))
  return {'resume', r[3], r[7] or '', r[8] or '', r[9] or ''}
  """

  @checkpoint_lua """
  local key = KEYS[1]
  local r = redis.call('HMGET', key, 'state', 'owner')
  if r[1] ~= 'pending' or r[2] ~= ARGV[1] then return 0 end
  redis.call('HSET', key, 'lease', tonumber(ARGV[2]) + tonumber(ARGV[3]),
    'connector', ARGV[4], 'concat', ARGV[5], 'reference', ARGV[6])
  return 1
  """

  @accept_lua """
  local key = KEYS[1]
  if redis.call('HGET', key, 'mid') ~= ARGV[1] then return 0 end
  redis.call('HSET', key, 'state', 'accepted')
  redis.call('HDEL', key, 'owner', 'lease', 'connector', 'concat', 'reference')
  return 1
  """

  @interrupt_lua """
  local key = KEYS[1]
  local r = redis.call('HMGET', key, 'state', 'owner')
  if r[1] ~= 'pending' or r[2] ~= ARGV[1] then return 0 end
  redis.call('HSET', key, 'lease', 0)
  return 1
  """

  @release_lua """
  local key = KEYS[1]
  local r = redis.call('HMGET', key, 'state', 'owner')
  if r[1] ~= 'pending' or r[2] ~= ARGV[1] then return 0 end
  redis.call('DEL', key)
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
  def claim(context, id, attrs) do
    args = [
      attrs.now_ms,
      Base.encode16(attrs.fingerprint),
      attrs.message_id,
      attrs.owner,
      attrs.lease_ms,
      attrs.retention_ms,
      attrs.window_ms
    ]

    context |> eval(@claim_lua, id, args) |> decode_claim_reply()
  end

  defp decode_claim_reply({:ok, ["new"]}), do: {:ok, :new}

  defp decode_claim_reply({:ok, ["replay", message_id]})
       when is_binary(message_id) and message_id != "",
       do: {:ok, :replay, message_id}

  defp decode_claim_reply({:ok, ["resume", message_id, connector_id, concat, reference]})
       when is_binary(message_id) and message_id != "",
       do: {:ok, :resume, message_id, decode_checkpoint(connector_id, concat, reference)}

  defp decode_claim_reply({:ok, ["reused"]}), do: {:error, :reused}
  defp decode_claim_reply({:ok, ["in_progress"]}), do: {:error, :in_progress}
  defp decode_claim_reply({:ok, ["unresolved"]}), do: {:error, :unresolved}
  defp decode_claim_reply(_other), do: {:error, :unavailable}

  @impl true
  def checkpoint(context, id, owner, checkpoint, now_ms, lease_ms) do
    args = [
      owner,
      now_ms,
      lease_ms,
      checkpoint.connector_id,
      to_string(checkpoint.concat),
      to_string(checkpoint.reference)
    ]

    context |> eval(@checkpoint_lua, id, args) |> transition()
  end

  @impl true
  def accept(context, id, message_id),
    do: context |> eval(@accept_lua, id, [message_id]) |> transition()

  @impl true
  def interrupt(context, id, owner),
    do: context |> eval(@interrupt_lua, id, [owner]) |> transition()

  @impl true
  def release(context, id, owner),
    do: context |> eval(@release_lua, id, [owner]) |> transition()

  defp transition({:ok, 1}), do: :ok
  defp transition({:ok, 0}), do: {:error, :not_owned}
  defp transition(_other), do: {:error, :unavailable}

  defp decode_checkpoint("", _concat, _reference), do: nil

  defp decode_checkpoint(connector_id, concat, reference) do
    %{
      connector_id: connector_id,
      concat: decode_concat(concat),
      reference: decode_reference(reference)
    }
  end

  defp decode_concat(""), do: nil
  defp decode_concat("udh"), do: :udh
  defp decode_concat("sar"), do: :sar

  defp decode_reference(""), do: nil
  defp decode_reference(reference), do: String.to_integer(reference)

  defp eval(context, script, {uid, digest}, args) do
    logical_key = @key_prefix <> <<byte_size(uid)::32, uid::binary, digest::binary>>

    case Key.encode(context.key_namespace, logical_key) do
      key when is_binary(key) ->
        command(context, ["EVAL", script, "1", key | Enum.map(args, &to_string/1)])

      error ->
        error
    end
  end

  defp command(
         %{command: command, connection: connection, command_timeout_ms: timeout},
         redis_command
       ),
       do: command.(connection, redis_command, timeout)

  defp command(%{connection: connection, command_timeout_ms: timeout}, redis_command),
    do: Redix.command(connection, redis_command, timeout: timeout)
end
