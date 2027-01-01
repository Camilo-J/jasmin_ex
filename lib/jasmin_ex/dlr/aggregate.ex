defmodule JasminEx.Dlr.Aggregate do
  @moduledoc """
  Open aggregation record for unified single- and multipart DLR tracking.

  Keyed by gateway message id (`DLR\\x01agg...`) and mutated exclusively inside
  the serialized lookup worker behind a gateway-id boundary.
  """

  alias JasminEx.Dlr.Payload
  alias JasminEx.StateStore

  @version 1
  @default_window_s 3_600
  @safety_margin_s 3_600

  @stage_statuses [:open, :closed, :not_requested]
  @submit_outcomes [:accepted, :failed, :unresolved]
  @delivery_classifications [:delivered, :failed, :intermediate]

  @type stage_status :: :open | :closed | :not_requested
  @type submit_outcome :: :accepted | :failed | :unresolved
  @type delivery_classification :: :delivered | :failed | :intermediate

  @type stage_state :: %{
          status: stage_status(),
          outcome: String.t() | nil,
          reason: String.t() | nil,
          closed_at_ms: integer() | nil
        }

  @enforce_keys [
    :gateway_id,
    :connector_id,
    :total_segments,
    :level,
    :deadline_s,
    :closed_retention_s,
    :created_at_ms,
    :expires_at_ms,
    :acceptance,
    :delivery
  ]
  defstruct version: @version,
            gateway_id: nil,
            connector_id: nil,
            correlation_group: nil,
            total_segments: 1,
            level: 1,
            deadline_s: @default_window_s,
            closed_retention_s: @default_window_s,
            created_at_ms: 0,
            first_dispatched_at_ms: nil,
            deadline_at_ms: nil,
            expires_at_ms: 0,
            submit_proven: false,
            wakeup_scheduled: false,
            acceptance: nil,
            delivery: nil,
            segments: %{}

  @type t :: %__MODULE__{
          version: pos_integer(),
          gateway_id: binary(),
          connector_id: binary(),
          correlation_group: binary() | nil,
          total_segments: pos_integer(),
          level: 1 | 2 | 3,
          deadline_s: pos_integer(),
          closed_retention_s: pos_integer(),
          created_at_ms: integer(),
          first_dispatched_at_ms: integer() | nil,
          deadline_at_ms: integer() | nil,
          expires_at_ms: integer(),
          submit_proven: boolean(),
          wakeup_scheduled: boolean(),
          acceptance: stage_state(),
          delivery: stage_state(),
          segments: %{optional(pos_integer()) => map()}
        }

  @spec key(binary()) :: binary()
  def key(gateway_id) when is_binary(gateway_id) do
    <<"DLR", @version, "agg", byte_size(gateway_id)::32, gateway_id::binary>>
  end

  @spec safety_ttl_s(pos_integer(), pos_integer()) :: pos_integer()
  def safety_ttl_s(deadline_s, closed_retention_s)
      when is_integer(deadline_s) and deadline_s > 0 and
             is_integer(closed_retention_s) and closed_retention_s > 0 do
    deadline_s + closed_retention_s + @safety_margin_s
  end

  @spec new(map(), integer()) :: t()
  def new(request, now_ms) when is_map(request) and is_integer(now_ms) do
    total_segments = Map.get(request, :total_segments, 1)
    deadline_s = Map.get(request, :deadline_s, @default_window_s)
    closed_retention_s = Map.get(request, :closed_retention_s, @default_window_s)

    %__MODULE__{
      version: @version,
      gateway_id: request.gateway_id,
      connector_id: request.connector_id,
      correlation_group: Map.get(request, :correlation_group, request.connector_id),
      total_segments: total_segments,
      level: request.level,
      deadline_s: deadline_s,
      closed_retention_s: closed_retention_s,
      created_at_ms: now_ms,
      first_dispatched_at_ms: nil,
      deadline_at_ms: nil,
      expires_at_ms: now_ms + safety_ttl_s(deadline_s, closed_retention_s) * 1_000,
      submit_proven: false,
      acceptance: initial_stage(request.level in [1, 3]),
      delivery: initial_stage(request.level in [2, 3]),
      segments: %{}
    }
  end

  @doc "Returns the distinct non-empty raw SMSC ids correlated to this aggregate."
  @spec reverse_smsc_ids(t()) :: [binary()]
  def reverse_smsc_ids(%__MODULE__{segments: segments}) do
    segments
    |> Map.values()
    |> Enum.flat_map(&segment_smsc_ids/1)
    |> Enum.uniq()
  end

  defp segment_smsc_ids(segment) do
    submit_id =
      case Map.get(segment, :submit) do
        %{raw_smsc_id: id, uncorrelatable: false} when is_binary(id) and id != "" -> [id]
        _other -> []
      end

    delivery_id =
      case Map.get(segment, :delivery) do
        %{raw_smsc_id: id} when is_binary(id) and id != "" -> [id]
        _other -> []
      end

    submit_id ++ delivery_id
  end

  @spec acceptance_open?(t()) :: boolean()
  def acceptance_open?(%{acceptance: %{status: :open}}), do: true
  def acceptance_open?(_aggregate), do: false

  @spec delivery_open?(t()) :: boolean()
  def delivery_open?(%{delivery: %{status: :open}}), do: true
  def delivery_open?(_aggregate), do: false

  @spec all_closed?(t()) :: boolean()
  def all_closed?(aggregate),
    do: not acceptance_open?(aggregate) and not delivery_open?(aggregate)

  @doc """
  Records a segment's terminal submission outcome and evaluates level-1
  acceptance closure.
  """
  @spec record_submit(t(), map(), integer()) ::
          {t(), :open | :not_requested | :already_closed | {:closed, 1, map()}}
  def record_submit(aggregate, input, now_ms)
      when is_map(aggregate) and is_map(input) and is_integer(now_ms) do
    index = Map.get(input, :segment_index, 1)

    cond do
      index not in 1..aggregate.total_segments ->
        {aggregate, :open}

      already_recorded_and_closed?(aggregate, index) ->
        {aggregate, :already_closed}

      true ->
        updated =
          aggregate
          |> anchor_dispatch(Map.get(input, :dispatched_at_ms))
          |> mark_submit_proven(Map.get(input, :submit_proven, false))
          |> put_segment_submit(index, input)

        evaluate_acceptance(updated, now_ms)
    end
  end

  @doc """
  Records a segment's delivery receipt and evaluates level-2 delivery closure.
  """
  @spec record_receipt(t(), map(), integer()) ::
          {t(), :open | :not_requested | :already_closed | {:closed, 2, map()}}
  def record_receipt(aggregate, input, now_ms)
      when is_map(aggregate) and is_map(input) and is_integer(now_ms) do
    index = Map.get(input, :segment_index, 1)

    cond do
      aggregate.delivery.status == :not_requested ->
        {aggregate, :not_requested}

      aggregate.delivery.status == :closed ->
        {aggregate, :already_closed}

      index not in 1..aggregate.total_segments ->
        {aggregate, :open}

      true ->
        aggregate
        |> mark_submit_proven(true)
        |> put_segment_delivery(index, input)
        |> evaluate_delivery(now_ms)
    end
  end

  @doc """
  Evaluates level-2 delivery closure from the aggregate's current segment
  evidence (definitive failure, all delivered, or early `SUBMIT_UNCONFIRMED`).
  """
  @spec evaluate_delivery(t(), integer()) ::
          {t(), :open | :not_requested | :already_closed | {:closed, 2, map()}}
  def evaluate_delivery(%{delivery: %{status: :not_requested}} = aggregate, _now_ms),
    do: {aggregate, :not_requested}

  def evaluate_delivery(%{delivery: %{status: :closed}} = aggregate, _now_ms),
    do: {aggregate, :already_closed}

  def evaluate_delivery(aggregate, now_ms) when is_integer(now_ms) do
    segments =
      for index <- 1..aggregate.total_segments do
        Map.get(aggregate.segments, index, %{submit: nil, delivery: nil})
      end

    cond do
      Enum.any?(segments, &segment_failed?/1) ->
        close_delivery(aggregate, "FAILED", failure_reason(segments), now_ms)

      Enum.all?(segments, &segment_delivered?/1) ->
        close_delivery(aggregate, "DELIVERED", nil, now_ms)

      Enum.any?(segments, &segment_uncorrelatable?/1) and
          Enum.all?(segments, &segment_decided_or_uncorrelatable?/1) ->
        close_delivery(aggregate, "UNRESOLVED", "SUBMIT_UNCONFIRMED", now_ms)

      true ->
        {aggregate, :open}
    end
  end

  @spec mark_wakeup_scheduled(t()) :: t()
  def mark_wakeup_scheduled(%__MODULE__{} = aggregate),
    do: %{aggregate | wakeup_scheduled: true}

  @doc """
  Closes an open delivery stage as `UNRESOLVED` with reason `DLR_TIMEOUT` when
  the delivery decision deadline has passed.
  """
  @spec expire_delivery(t(), integer()) ::
          {t(), :not_requested | :already_closed | {:closed, 2, map()}}
  def expire_delivery(%__MODULE__{delivery: %{status: :not_requested}} = aggregate, _now_ms),
    do: {aggregate, :not_requested}

  def expire_delivery(%__MODULE__{delivery: %{status: :closed}} = aggregate, _now_ms),
    do: {aggregate, :already_closed}

  def expire_delivery(%__MODULE__{} = aggregate, now_ms) when is_integer(now_ms) do
    close_delivery(aggregate, "UNRESOLVED", "DLR_TIMEOUT", now_ms)
  end

  @spec persist(StateStore.store(), t(), {module(), term()}) ::
          :ok | {:error | :ambiguous, term()}
  def persist(store, aggregate, clock) when is_map(aggregate) do
    with {:ok, payload} <- encode(aggregate) do
      StateStore.put(store, key(aggregate.gateway_id), payload, ttl_ms(aggregate, now_ms(clock)))
    end
  end

  @spec fetch(StateStore.store(), binary(), {module(), term()}) ::
          {:ok, t()} | :missing | {:error, term()}
  def fetch(store, gateway_id, clock) when is_binary(gateway_id) do
    case StateStore.fetch(store, key(gateway_id)) do
      :missing -> :missing
      {:error, _reason} = error -> error
      {:ok, payload} -> decode_fresh(payload, now_ms(clock))
    end
  end

  @spec delete(StateStore.store(), binary()) ::
          :deleted | :missing | {:error | :ambiguous, term()}
  def delete(store, gateway_id) when is_binary(gateway_id) do
    StateStore.delete(store, key(gateway_id))
  end

  @spec encode(t()) :: {:ok, binary()} | {:error, {:malformed_aggregate, atom()}}
  def encode(%__MODULE__{version: @version} = aggregate) do
    payload = %{
      "version" => @version,
      "gateway_id" => aggregate.gateway_id,
      "connector_id" => aggregate.connector_id,
      "correlation_group" => aggregate.correlation_group || aggregate.connector_id,
      "total_segments" => aggregate.total_segments,
      "level" => aggregate.level,
      "deadline_s" => aggregate.deadline_s,
      "closed_retention_s" => aggregate.closed_retention_s,
      "created_at_ms" => aggregate.created_at_ms,
      "first_dispatched_at_ms" => encode_nullable(aggregate.first_dispatched_at_ms),
      "deadline_at_ms" => encode_nullable(aggregate.deadline_at_ms),
      "expires_at_ms" => aggregate.expires_at_ms,
      "submit_proven" => aggregate.submit_proven,
      "wakeup_scheduled" => aggregate.wakeup_scheduled,
      "acceptance" => encode_stage(aggregate.acceptance),
      "delivery" => encode_stage(aggregate.delivery),
      "segments" => encode_segments(aggregate.segments)
    }

    {:ok, payload |> :json.encode() |> IO.iodata_to_binary()}
  rescue
    _error -> {:error, {:malformed_aggregate, :invalid_state}}
  end

  def encode(_aggregate), do: {:error, {:malformed_aggregate, :invalid_state}}

  @spec decode(binary()) :: {:ok, t()} | {:error, {:malformed_aggregate, atom()}}
  def decode(payload) when is_binary(payload) do
    case :json.decode(payload) do
      %{"version" => @version} = map -> decode_v1(map)
      %{"version" => _version} -> {:error, {:malformed_aggregate, :unsupported_version}}
      _other -> {:error, {:malformed_aggregate, :invalid_state}}
    end
  rescue
    _error -> {:error, {:malformed_aggregate, :invalid_state}}
  end

  def decode(_payload), do: {:error, {:malformed_aggregate, :invalid_state}}

  defp initial_stage(true), do: %{status: :open, outcome: nil, reason: nil, closed_at_ms: nil}

  defp initial_stage(false),
    do: %{status: :not_requested, outcome: nil, reason: nil, closed_at_ms: nil}

  defp already_recorded_and_closed?(aggregate, index) do
    aggregate.acceptance.status == :closed and
      not delivery_open?(aggregate) and
      get_in(aggregate.segments, [index, :submit]) != nil
  end

  defp anchor_dispatch(aggregate, dispatched_at_ms)
       when is_integer(dispatched_at_ms) and dispatched_at_ms >= 0 do
    case aggregate.first_dispatched_at_ms do
      nil ->
        set_dispatch_anchor(aggregate, dispatched_at_ms)

      existing when dispatched_at_ms < existing ->
        set_dispatch_anchor(aggregate, dispatched_at_ms)

      _later ->
        aggregate
    end
  end

  defp anchor_dispatch(aggregate, _dispatched_at_ms), do: aggregate

  defp set_dispatch_anchor(aggregate, dispatched_at_ms) do
    ttl_s = safety_ttl_s(aggregate.deadline_s, aggregate.closed_retention_s)

    %{
      aggregate
      | first_dispatched_at_ms: dispatched_at_ms,
        deadline_at_ms: dispatched_at_ms + aggregate.deadline_s * 1_000,
        expires_at_ms: dispatched_at_ms + ttl_s * 1_000
    }
  end

  defp mark_submit_proven(aggregate, true), do: %{aggregate | submit_proven: true}
  defp mark_submit_proven(aggregate, _proven), do: aggregate

  defp put_segment_submit(aggregate, index, input) do
    segment = Map.get(aggregate.segments, index, %{submit: nil, delivery: nil})

    submit =
      case segment.submit do
        nil -> build_submit_evidence(input)
        existing -> merge_uncorrelatable(existing, input)
      end

    %{aggregate | segments: Map.put(aggregate.segments, index, %{segment | submit: submit})}
  end

  defp build_submit_evidence(input) do
    %{
      outcome: Map.fetch!(input, :outcome),
      status: Map.get(input, :status),
      raw_smsc_id: Map.get(input, :raw_smsc_id),
      uncorrelatable: Map.get(input, :uncorrelatable, false),
      reason: Map.get(input, :reason)
    }
  end

  defp merge_uncorrelatable(existing, %{uncorrelatable: true}),
    do: %{existing | uncorrelatable: true}

  defp merge_uncorrelatable(existing, _input), do: existing

  defp put_segment_delivery(aggregate, index, input) do
    segment = Map.get(aggregate.segments, index, %{submit: nil, delivery: nil})
    status = Map.fetch!(input, :status)

    delivery = %{
      classification: Payload.classify(status),
      status: status,
      raw_smsc_id: Map.get(input, :raw_smsc_id),
      err: Map.get(input, :err),
      sub: Map.get(input, :sub),
      dlvrd: Map.get(input, :dlvrd),
      subdate: Map.get(input, :subdate),
      donedate: Map.get(input, :donedate),
      text: Map.get(input, :text),
      received_at_ms: Map.fetch!(input, :received_at_ms)
    }

    %{aggregate | segments: Map.put(aggregate.segments, index, %{segment | delivery: delivery})}
  end

  defp close_delivery(aggregate, status, reason, now_ms) do
    closed = %{
      aggregate
      | delivery: %{status: :closed, outcome: status, reason: reason, closed_at_ms: now_ms}
    }

    {closed, {:closed, 2, Payload.delivery_from_aggregate(closed, status, reason)}}
  end

  defp failure_reason(segments) do
    Enum.find_value(segments, fn
      %{submit: %{reason: reason}} -> reason
      _segment -> nil
    end)
  end

  defp segment_failed?(%{delivery: %{classification: :failed}}), do: true
  defp segment_failed?(%{submit: %{outcome: :failed}}), do: true
  defp segment_failed?(_segment), do: false

  defp segment_delivered?(%{delivery: %{classification: :delivered}}), do: true
  defp segment_delivered?(_segment), do: false

  defp segment_uncorrelatable?(%{submit: %{uncorrelatable: true}}), do: true
  defp segment_uncorrelatable?(_segment), do: false

  defp segment_decided_or_uncorrelatable?(segment),
    do: segment_delivered?(segment) or segment_uncorrelatable?(segment)

  defp evaluate_acceptance(%{acceptance: %{status: :not_requested}} = aggregate, _now_ms),
    do: {aggregate, :not_requested}

  defp evaluate_acceptance(%{acceptance: %{status: :closed}} = aggregate, _now_ms),
    do: {aggregate, :already_closed}

  defp evaluate_acceptance(aggregate, now_ms) do
    submits =
      for index <- 1..aggregate.total_segments do
        get_in(aggregate.segments, [index, :submit])
      end

    if Enum.any?(submits, &is_nil/1) do
      {aggregate, :open}
    else
      status = acceptance_status(submits)
      reason = failure_reason(Enum.map(submits, &%{submit: &1}))

      closed = %{
        aggregate
        | acceptance: %{status: :closed, outcome: status, reason: reason, closed_at_ms: now_ms}
      }

      {closed, {:closed, 1, Payload.acceptance_from_aggregate(closed, status)}}
    end
  end

  defp acceptance_status(submits) do
    cond do
      Enum.any?(submits, &(&1.outcome == :failed)) -> "FAILED"
      Enum.all?(submits, &(&1.outcome == :accepted)) -> "ACCEPTED"
      true -> "UNRESOLVED"
    end
  end

  defp decode_fresh(payload, now_ms) do
    case decode(payload) do
      {:ok, %{expires_at_ms: expires_at_ms}} when expires_at_ms <= now_ms -> :missing
      {:ok, aggregate} -> {:ok, aggregate}
      {:error, _reason} = error -> error
    end
  end

  defp decode_v1(map) do
    with gateway_id when is_binary(gateway_id) and gateway_id != "" <- map["gateway_id"],
         connector_id when is_binary(connector_id) and connector_id != "" <- map["connector_id"],
         total when is_integer(total) and total > 0 <- map["total_segments"],
         level when level in [1, 2, 3] <- map["level"],
         deadline_s when is_integer(deadline_s) and deadline_s > 0 <- map["deadline_s"],
         retention_s when is_integer(retention_s) and retention_s > 0 <- map["closed_retention_s"],
         created_at_ms when is_integer(created_at_ms) <- map["created_at_ms"],
         {:ok, first_dispatched} <- decode_optional_int(map["first_dispatched_at_ms"]),
         {:ok, deadline_at_ms} <- decode_optional_int(map["deadline_at_ms"]),
         expires_at_ms when is_integer(expires_at_ms) <- map["expires_at_ms"],
         submit_proven when is_boolean(submit_proven) <- map["submit_proven"],
         {:ok, acceptance} <- decode_stage(map["acceptance"]),
         {:ok, delivery} <- decode_stage(map["delivery"]),
         {:ok, segments} <- decode_segments(map["segments"], total) do
      {:ok,
       %__MODULE__{
         version: @version,
         gateway_id: gateway_id,
         connector_id: connector_id,
         correlation_group: Map.get(map, "correlation_group") || connector_id,
         total_segments: total,
         level: level,
         deadline_s: deadline_s,
         closed_retention_s: retention_s,
         created_at_ms: created_at_ms,
         first_dispatched_at_ms: first_dispatched,
         deadline_at_ms: deadline_at_ms,
         expires_at_ms: expires_at_ms,
         submit_proven: submit_proven,
         wakeup_scheduled: Map.get(map, "wakeup_scheduled", false) == true,
         acceptance: acceptance,
         delivery: delivery,
         segments: segments
       }}
    else
      _invalid -> {:error, {:malformed_aggregate, :invalid_state}}
    end
  end

  defp encode_stage(stage) do
    %{
      "status" => Atom.to_string(stage.status),
      "outcome" => encode_nullable(stage.outcome),
      "reason" => encode_nullable(stage.reason),
      "closed_at_ms" => encode_nullable(stage.closed_at_ms)
    }
  end

  defp decode_stage(%{
         "status" => status_str,
         "outcome" => outcome,
         "reason" => reason,
         "closed_at_ms" => closed_at_ms
       }) do
    with {:ok, status} <- decode_stage_status(status_str),
         {:ok, decoded_outcome} <- decode_optional_binary(outcome),
         {:ok, decoded_reason} <- decode_optional_binary(reason),
         {:ok, decoded_closed} <- decode_optional_int(closed_at_ms) do
      {:ok,
       %{
         status: status,
         outcome: decoded_outcome,
         reason: decoded_reason,
         closed_at_ms: decoded_closed
       }}
    end
  end

  defp decode_stage(_other), do: :error

  defp decode_stage_status(str) when is_binary(str) do
    case Enum.find(@stage_statuses, &(Atom.to_string(&1) == str)) do
      nil -> :error
      status -> {:ok, status}
    end
  end

  defp decode_stage_status(_other), do: :error

  defp encode_segments(segments) do
    Map.new(segments, fn {index, segment} ->
      {Integer.to_string(index),
       %{
         "submit" => encode_submit(segment.submit),
         "delivery" => encode_delivery(segment.delivery)
       }}
    end)
  end

  defp encode_submit(nil), do: :null

  defp encode_submit(submit) do
    %{
      "outcome" => Atom.to_string(submit.outcome),
      "status" => encode_nullable(submit.status),
      "raw_smsc_id" => encode_nullable(submit.raw_smsc_id),
      "uncorrelatable" => submit.uncorrelatable,
      "reason" => encode_nullable(submit.reason)
    }
  end

  defp encode_delivery(nil), do: :null

  defp encode_delivery(delivery) do
    %{
      "classification" => Atom.to_string(delivery.classification),
      "status" => delivery.status,
      "raw_smsc_id" => encode_nullable(delivery.raw_smsc_id),
      "err" => encode_nullable(delivery.err),
      "sub" => encode_nullable(delivery.sub),
      "dlvrd" => encode_nullable(delivery.dlvrd),
      "subdate" => encode_nullable(delivery.subdate),
      "donedate" => encode_nullable(delivery.donedate),
      "text" => encode_nullable(delivery.text),
      "received_at_ms" => delivery.received_at_ms
    }
  end

  defp decode_segments(map, total) when is_map(map) do
    Enum.reduce_while(map, {:ok, %{}}, fn {key, value}, {:ok, acc} ->
      with {index, ""} <- Integer.parse(key),
           true <- index in 1..total,
           {:ok, segment} <- decode_segment(value) do
        {:cont, {:ok, Map.put(acc, index, segment)}}
      else
        _invalid -> {:halt, :error}
      end
    end)
  end

  defp decode_segments(_other, _total), do: :error

  defp decode_segment(%{"submit" => submit, "delivery" => delivery}) do
    with {:ok, decoded_submit} <- decode_submit(submit),
         {:ok, decoded_delivery} <- decode_delivery(delivery) do
      {:ok, %{submit: decoded_submit, delivery: decoded_delivery}}
    end
  end

  defp decode_segment(_other), do: :error

  defp decode_submit(nil), do: {:ok, nil}
  defp decode_submit(:null), do: {:ok, nil}

  defp decode_submit(
         %{
           "outcome" => outcome_str,
           "status" => status,
           "raw_smsc_id" => raw_smsc_id,
           "uncorrelatable" => uncorrelatable
         } = map
       )
       when is_boolean(uncorrelatable) do
    with {:ok, outcome} <- decode_atom(outcome_str, @submit_outcomes),
         {:ok, decoded_status} <- decode_optional_binary(status),
         {:ok, decoded_smsc_id} <- decode_optional_binary(raw_smsc_id),
         {:ok, reason} <- decode_optional_binary(map["reason"]) do
      {:ok,
       %{
         outcome: outcome,
         status: decoded_status,
         raw_smsc_id: decoded_smsc_id,
         uncorrelatable: uncorrelatable,
         reason: reason
       }}
    end
  end

  defp decode_submit(_other), do: :error

  defp decode_delivery(nil), do: {:ok, nil}
  defp decode_delivery(:null), do: {:ok, nil}

  defp decode_delivery(
         %{
           "classification" => class_str,
           "status" => status,
           "received_at_ms" => received_at_ms
         } = map
       )
       when is_binary(status) and is_integer(received_at_ms) do
    with {:ok, classification} <- decode_atom(class_str, @delivery_classifications),
         {:ok, raw_smsc_id} <- decode_optional_binary(map["raw_smsc_id"]),
         {:ok, err} <- decode_optional_binary(map["err"]),
         {:ok, sub} <- decode_optional_binary(map["sub"]),
         {:ok, dlvrd} <- decode_optional_binary(map["dlvrd"]),
         {:ok, subdate} <- decode_optional_binary(map["subdate"]),
         {:ok, donedate} <- decode_optional_binary(map["donedate"]),
         {:ok, text} <- decode_optional_binary(map["text"]) do
      {:ok,
       %{
         classification: classification,
         status: status,
         raw_smsc_id: raw_smsc_id,
         err: err,
         sub: sub,
         dlvrd: dlvrd,
         subdate: subdate,
         donedate: donedate,
         text: text,
         received_at_ms: received_at_ms
       }}
    end
  end

  defp decode_delivery(_other), do: :error

  defp decode_atom(str, allowed) when is_binary(str) do
    case Enum.find(allowed, &(Atom.to_string(&1) == str)) do
      nil -> :error
      atom -> {:ok, atom}
    end
  end

  defp decode_atom(_other, _allowed), do: :error

  defp encode_nullable(nil), do: :null
  defp encode_nullable(value), do: value

  defp decode_optional_int(nil), do: {:ok, nil}
  defp decode_optional_int(:null), do: {:ok, nil}
  defp decode_optional_int(value) when is_integer(value), do: {:ok, value}
  defp decode_optional_int(_other), do: :error

  defp decode_optional_binary(nil), do: {:ok, nil}
  defp decode_optional_binary(:null), do: {:ok, nil}
  defp decode_optional_binary(value) when is_binary(value), do: {:ok, value}
  defp decode_optional_binary(_other), do: :error

  defp ttl_ms(aggregate, now_ms), do: max(aggregate.expires_at_ms - now_ms, 1)
  defp now_ms({module, context}), do: module.now_ms(context)
end
