defmodule JasminEx.Dlr.ClosedRecord do
  @moduledoc """
  Closed-state record for a single logical DLR event `(gateway_id, level)`.

  Written with `pending_publish: true` and the frozen callback `job` before
  publishing to `dlr_thrower.http`. After broker confirm, shrunk to a compact
  marker (`status`, `reason`, `closed_at_ms`, `expires_at_ms`,
  `pending_publish: false`) without the frozen payload.
  """

  alias JasminEx.StateStore

  @version 1
  @statuses ~w(ACCEPTED DELIVERED FAILED UNRESOLVED)

  @enforce_keys [:gateway_id, :level, :status, :closed_at_ms, :expires_at_ms]
  defstruct version: @version,
            gateway_id: nil,
            level: nil,
            status: nil,
            reason: nil,
            closed_at_ms: nil,
            expires_at_ms: nil,
            pending_publish: true,
            job: nil

  @type t :: %__MODULE__{
          version: pos_integer(),
          gateway_id: binary(),
          level: 1 | 2,
          status: String.t(),
          reason: String.t() | nil,
          closed_at_ms: integer(),
          expires_at_ms: integer(),
          pending_publish: boolean(),
          job: map() | nil
        }

  @spec key(binary(), 1 | 2) :: binary()
  def key(gateway_id, level) when is_binary(gateway_id) and level in [1, 2] do
    <<"DLR", @version, "cls", level::8, byte_size(gateway_id)::32, gateway_id::binary>>
  end

  @spec new_pending(map(), integer(), pos_integer()) :: t()
  def new_pending(
        %{gateway_id: gateway_id, level: level, payload: payload} = job,
        closed_at_ms,
        retention_s
      )
      when is_binary(gateway_id) and level in [1, 2] and is_map(payload) and
             is_integer(closed_at_ms) and is_integer(retention_s) and retention_s > 0 do
    %__MODULE__{
      version: @version,
      gateway_id: gateway_id,
      level: level,
      status: Map.fetch!(payload, "status"),
      reason: Map.get(payload, "reason"),
      closed_at_ms: closed_at_ms,
      expires_at_ms: closed_at_ms + retention_s * 1_000,
      pending_publish: true,
      job: job
    }
  end

  @spec shrink(t()) :: t()
  def shrink(%__MODULE__{} = record) do
    %{record | pending_publish: false, job: nil}
  end

  @spec persist(StateStore.store(), t(), {module(), term()}) ::
          :ok | {:error | :ambiguous, term()}
  def persist(store, %__MODULE__{} = record, clock) do
    with {:ok, payload} <- encode(record) do
      StateStore.put(
        store,
        key(record.gateway_id, record.level),
        payload,
        ttl_ms(record, now_ms(clock))
      )
    end
  end

  @spec fetch(StateStore.store(), binary(), 1 | 2, {module(), term()}) ::
          {:ok, t()} | :missing | {:error, term()}
  def fetch(store, gateway_id, level, clock) when is_binary(gateway_id) and level in [1, 2] do
    case StateStore.fetch(store, key(gateway_id, level)) do
      :missing -> :missing
      {:error, _reason} = error -> error
      {:ok, payload} -> decode_fresh(payload, now_ms(clock))
    end
  end

  @spec encode(t()) :: {:ok, binary()} | {:error, {:malformed_closed_record, atom()}}
  def encode(%__MODULE__{version: @version} = record) do
    with :ok <- validate(record) do
      map =
        %{
          "version" => @version,
          "gateway_id" => record.gateway_id,
          "level" => record.level,
          "status" => record.status,
          "closed_at_ms" => record.closed_at_ms,
          "expires_at_ms" => record.expires_at_ms,
          "pending_publish" => record.pending_publish
        }
        |> maybe_put("reason", record.reason)
        |> maybe_put_job(record.pending_publish, record.job)

      {:ok, map |> :json.encode() |> IO.iodata_to_binary()}
    end
  rescue
    _error -> {:error, {:malformed_closed_record, :invalid_state}}
  end

  def encode(_record), do: {:error, {:malformed_closed_record, :invalid_state}}

  @spec decode(binary()) :: {:ok, t()} | {:error, {:malformed_closed_record, atom()}}
  def decode(payload) when is_binary(payload) do
    case :json.decode(payload) do
      %{"version" => @version} = map -> decode_v1(map)
      %{"version" => _other} -> {:error, {:malformed_closed_record, :unsupported_version}}
      _other -> {:error, {:malformed_closed_record, :invalid_state}}
    end
  rescue
    _error -> {:error, {:malformed_closed_record, :invalid_state}}
  end

  def decode(_payload), do: {:error, {:malformed_closed_record, :invalid_state}}

  defp decode_fresh(payload, now_ms) do
    case decode(payload) do
      {:ok, %__MODULE__{expires_at_ms: expires}} when expires <= now_ms -> :missing
      {:ok, record} -> {:ok, record}
      {:error, _reason} = error -> error
    end
  end

  defp decode_v1(map) do
    with gateway_id when is_binary(gateway_id) and gateway_id != "" <- map["gateway_id"],
         level when level in [1, 2] <- map["level"],
         status when status in @statuses <- map["status"],
         {:ok, reason} <- decode_optional_binary(map["reason"]),
         closed_at_ms when is_integer(closed_at_ms) <- map["closed_at_ms"],
         expires_at_ms when is_integer(expires_at_ms) <- map["expires_at_ms"],
         pending when is_boolean(pending) <- map["pending_publish"],
         {:ok, job} <- decode_job(pending, map["job"]) do
      record = %__MODULE__{
        version: @version,
        gateway_id: gateway_id,
        level: level,
        status: status,
        reason: reason,
        closed_at_ms: closed_at_ms,
        expires_at_ms: expires_at_ms,
        pending_publish: pending,
        job: job
      }

      with :ok <- validate(record), do: {:ok, record}
    else
      _invalid -> {:error, {:malformed_closed_record, :invalid_state}}
    end
  end

  defp validate(%__MODULE__{
         gateway_id: id,
         level: level,
         status: status,
         closed_at_ms: closed_at,
         expires_at_ms: expires_at,
         pending_publish: pending,
         job: job
       })
       when is_binary(id) and id != "" and level in [1, 2] and status in @statuses and
              is_integer(closed_at) and is_integer(expires_at) do
    validate_pending_job(pending, job)
  end

  defp validate(_record), do: {:error, {:malformed_closed_record, :invalid_state}}

  defp validate_pending_job(false, nil), do: :ok
  defp validate_pending_job(true, job) when is_map(job), do: validate_job(job)

  defp validate_pending_job(_pending, _job),
    do: {:error, {:malformed_closed_record, :invalid_state}}

  defp validate_job(job) do
    required = [
      :job_id,
      :event_id,
      :gateway_id,
      :url,
      :level,
      :created_at_ms,
      :deadline_ms,
      :payload
    ]

    if Enum.all?(required, &Map.has_key?(job, &1)) and job.level in [1, 2] and
         is_map(job.payload),
       do: :ok,
       else: {:error, {:malformed_closed_record, :invalid_state}}
  end

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)

  defp maybe_put_job(map, false, _job), do: map

  defp maybe_put_job(map, true, job) when is_map(job) do
    Map.put(map, "job", %{
      "job_id" => job.job_id,
      "event_id" => job.event_id,
      "gateway_id" => job.gateway_id,
      "url" => job.url,
      "level" => job.level,
      "created_at_ms" => job.created_at_ms,
      "deadline_ms" => job.deadline_ms,
      "payload" => job.payload
    })
  end

  defp decode_job(false, nil), do: {:ok, nil}
  defp decode_job(false, :null), do: {:ok, nil}

  defp decode_job(true, map) when is_map(map) do
    job = %{
      job_id: map["job_id"],
      event_id: map["event_id"],
      gateway_id: map["gateway_id"],
      url: map["url"],
      level: map["level"],
      created_at_ms: map["created_at_ms"],
      deadline_ms: map["deadline_ms"],
      payload: map["payload"]
    }

    case validate_job(job) do
      :ok -> {:ok, job}
      _error -> :error
    end
  end

  defp decode_job(_pending, _other), do: :error

  defp decode_optional_binary(nil), do: {:ok, nil}
  defp decode_optional_binary(:null), do: {:ok, nil}
  defp decode_optional_binary(value) when is_binary(value) and value != "", do: {:ok, value}
  defp decode_optional_binary(_other), do: :error

  defp ttl_ms(record, now_ms), do: max(record.expires_at_ms - now_ms, 1)
  defp now_ms({module, context}), do: module.now_ms(context)
end
