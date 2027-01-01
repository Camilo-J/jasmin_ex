defmodule JasminEx.MtSubmitPipeline.Idempotency.Memory do
  @moduledoc """
  In-memory test adapter with the same classification, lease, expiry and
  owner-check semantics as the Valkey store. Intended for tests only; not
  durable across restarts.
  """

  use Agent

  @behaviour JasminEx.MtSubmitPipeline.Idempotency

  @spec start_link(keyword()) :: Agent.on_start()
  def start_link(opts \\ []), do: Agent.start_link(fn -> %{} end, Keyword.take(opts, [:name]))

  @spec store(Agent.agent()) :: {__MODULE__, Agent.agent()}
  def store(server), do: {__MODULE__, server}

  @impl true
  def claim(server, id, attrs) do
    Agent.get_and_update(server, fn records ->
      case Map.get(records, id) do
        %{expires_at_ms: expires} = record when expires > attrs.now_ms ->
          classify(records, id, record, attrs)

        _missing ->
          {{:ok, :new}, Map.put(records, id, new_record(attrs))}
      end
    end)
  end

  @impl true
  def checkpoint(server, id, owner, checkpoint, now_ms, lease_ms) do
    owned(server, id, owner, fn records, record ->
      updated = %{record | checkpoint: checkpoint, lease_expires_at_ms: now_ms + lease_ms}
      Map.put(records, id, updated)
    end)
  end

  @impl true
  def accept(server, id, message_id) do
    Agent.get_and_update(server, fn records ->
      case Map.get(records, id) do
        %{message_id: ^message_id} = record ->
          {:ok, Map.put(records, id, %{record | state: :accepted, owner: nil, checkpoint: nil})}

        _other ->
          {{:error, :not_owned}, records}
      end
    end)
  end

  @impl true
  def interrupt(server, id, owner) do
    owned(server, id, owner, fn records, record ->
      Map.put(records, id, %{record | lease_expires_at_ms: 0})
    end)
  end

  @impl true
  def release(server, id, owner) do
    owned(server, id, owner, fn records, _record -> Map.delete(records, id) end)
  end

  defp owned(server, id, owner, update) do
    Agent.get_and_update(server, fn records ->
      case Map.get(records, id) do
        %{state: :pending, owner: ^owner} = record -> {:ok, update.(records, record)}
        _other -> {{:error, :not_owned}, records}
      end
    end)
  end

  defp new_record(attrs) do
    %{
      fingerprint: attrs.fingerprint,
      message_id: attrs.message_id,
      state: :pending,
      owner: attrs.owner,
      lease_expires_at_ms: attrs.now_ms + attrs.lease_ms,
      created_at_ms: attrs.now_ms,
      expires_at_ms: attrs.now_ms + attrs.retention_ms,
      checkpoint: nil
    }
  end

  defp classify(records, id, record, attrs) do
    cond do
      record.fingerprint != attrs.fingerprint ->
        {{:error, :reused}, records}

      record.state == :accepted ->
        {{:ok, :replay, record.message_id}, records}

      record.lease_expires_at_ms > attrs.now_ms ->
        {{:error, :in_progress}, records}

      attrs.now_ms - record.created_at_ms < attrs.window_ms ->
        taken = %{record | owner: attrs.owner, lease_expires_at_ms: attrs.now_ms + attrs.lease_ms}
        {{:ok, :resume, record.message_id, record.checkpoint}, Map.put(records, id, taken)}

      record.checkpoint ->
        {{:error, :unresolved}, records}

      true ->
        {{:ok, :new}, Map.put(records, id, new_record(attrs))}
    end
  end
end
