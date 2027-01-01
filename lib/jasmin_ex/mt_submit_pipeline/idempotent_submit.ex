defmodule JasminEx.MtSubmitPipeline.IdempotentSubmit do
  @moduledoc """
  The submit flow for a request that carries an idempotency key:
  validate, claim, route, prepare, checkpoint, register DLR, publish, accept.

  A request whose record already has a checkpoint may have published before, so
  it repeats the stored message and never releases the record.
  """

  alias JasminEx.Dlr.ClosedRecord
  alias JasminEx.Dlr.Map, as: DlrMap
  alias JasminEx.Dlr.Request, as: DlrRequest
  alias JasminEx.Messaging.StateStoreJournal
  alias JasminEx.Messaging.WorkQueue
  alias JasminEx.MtSubmitPipeline
  alias JasminEx.MtSubmitPipeline.Idempotency
  alias JasminEx.MtSubmitPipeline.Production
  alias JasminEx.MtSubmitPipeline.SegmentDispatch

  @fingerprint_version "idem-fp:v1"

  def submit(input, opts) do
    case Production.validate(input) do
      {:ok, message} -> claim(input, message, opts)
      {:error, reason} -> {:error, {:validate, reason}}
    end
  end

  defp claim(input, message, opts) do
    claim_opts =
      [message_id: Production.message_id(opts), clock: Map.get(opts, :idempotency_clock)] ++
        retention(opts)

    case Idempotency.claim(
           Map.get(opts, :idempotency),
           message.uid,
           opts.idempotency_key_digest,
           fingerprint(message, opts),
           claim_opts
         ) do
      {:ok, claim} -> run(input, message, claim, opts)
      {:replay, message_id} -> {:ok, message_id}
      {:error, :reused} -> {:error, :idempotency_key_reused}
      {:error, :in_progress} -> {:error, :idempotency_in_progress}
      {:error, :unresolved} -> {:error, :idempotency_unresolved}
      {:error, :unavailable} -> {:error, :idempotency_unavailable}
    end
  end

  defp retention(%{idempotency_ttl_ms: ttl_ms}), do: [retention_ms: ttl_ms]
  defp retention(_opts), do: []

  defp run(input, message, claim, opts) do
    opts = Map.put(opts, :id_fun, fn -> claim.message_id end)

    case MtSubmitPipeline.run(input, stages(message, claim, opts)) do
      {:error, {:dispatch, reason}}
      when reason in [:idempotency_unavailable, :idempotency_in_progress] ->
        {:error, reason}

      {:error, {:dispatch, _reason}} = error ->
        error

      {:error, _before_dispatch} = error ->
        abandon(claim, opts)
        error

      ok ->
        ok
    end
  end

  defp stages(message, %{checkpoint: nil} = claim, opts) do
    %{Production.stages(opts) | validate: fn _input -> {:ok, message} end}
    |> Map.put(:dispatch, &dispatch(&1, claim, opts))
  end

  defp stages(message, %{checkpoint: checkpoint} = claim, opts) do
    %{
      validate: fn _input -> {:ok, message} end,
      route: &{:ok, Map.put(&1, :connector_id, checkpoint.connector_id)},
      prepare: &Production.resume_prepare(&1, claim.message_id, checkpoint),
      dispatch: &dispatch(&1, claim, opts)
    }
  end

  defp dispatch(message, claim, opts) do
    with {:ok, envelopes} <- Production.envelopes(message, opts),
         {:ok, sent} <- already_sent(envelopes, claim, opts),
         :ok <- checkpoint(message, claim, opts),
         :ok <- register(message, claim, sent, opts) do
      publish(message, envelopes, sent, claim, opts)
    else
      {:error, :idempotency_in_progress} = lost ->
        _ = Production.release_reference(message, opts)
        lost

      error ->
        discard(message, claim, opts)
        dispatch_error(error)
    end
  end

  defp dispatch_error({:ambiguous, reason}), do: {:error, {:ambiguous, reason}}
  defp dispatch_error(error), do: error

  # A segment with a journal record has reached a connector worker.
  defp already_sent(_envelopes, %{checkpoint: nil}, _opts), do: {:ok, MapSet.new()}

  defp already_sent(envelopes, _claim, opts) do
    store = Map.get(opts, :journal_store)

    Enum.reduce_while(envelopes, {:ok, MapSet.new()}, fn %{gateway_id: id}, {:ok, sent} ->
      case journaled(store, id) do
        :missing -> {:cont, {:ok, sent}}
        {:ok, _record} -> {:cont, {:ok, MapSet.put(sent, id)}}
        _error -> {:halt, {:error, :idempotency_unavailable}}
      end
    end)
  end

  defp journaled(nil, _gateway_id), do: {:error, :unavailable}
  defp journaled(store, gateway_id), do: StateStoreJournal.read(store, gateway_id, 1)

  defp checkpoint(message, claim, opts) do
    multipart = Map.get(message, :multipart)

    checkpoint = %{
      connector_id: message.connector_id,
      concat: multipart && concat(claim, opts),
      reference: multipart && multipart.reference
    }

    case Idempotency.checkpoint(opts.idempotency, claim, checkpoint,
           clock: Map.get(opts, :idempotency_clock)
         ) do
      :ok -> :ok
      {:error, :not_owned} -> {:error, :idempotency_in_progress}
      {:error, :unavailable} -> {:error, :idempotency_unavailable}
    end
  end

  defp concat(%{checkpoint: nil}, opts), do: Map.get(opts, :concat, :udh)
  defp concat(%{checkpoint: checkpoint}, _opts), do: checkpoint.concat

  defp register(message, %{checkpoint: nil}, _sent, opts),
    do: Production.register_dlr(message, opts)

  # Registration precedes publishing, so anything already sent was registered.
  # Writing it again would reset open state or reopen a closed message.
  defp register(message, _claim, sent, opts) do
    case {Map.get(opts, :dlr_request), MapSet.size(sent)} do
      {%DlrRequest{register_callback: true}, 0} -> register_if_unknown(message, opts)
      _not_needed -> :ok
    end
  end

  defp register_if_unknown(message, opts) do
    case dlr_state(message.message_id, opts) do
      :missing -> Production.register_dlr(message, opts)
      :found -> :ok
      :error -> {:error, :idempotency_unavailable}
    end
  end

  defp dlr_state(message_id, opts) do
    store = Map.get(opts, :dlr_store)
    clock = Map.get(opts, :dlr_clock, {Production, :system})

    lookups = [
      fn -> DlrMap.fetch_request(store, message_id, clock) end,
      fn -> ClosedRecord.fetch(store, message_id, 1, clock) end,
      fn -> ClosedRecord.fetch(store, message_id, 2, clock) end
    ]

    Enum.reduce_while(lookups, :missing, fn lookup, :missing ->
      case lookup.() do
        :missing -> {:cont, :missing}
        {:ok, _record} -> {:halt, :found}
        _error -> {:halt, :error}
      end
    end)
  end

  defp publish(%{multipart: _} = message, envelopes, sent, claim, opts) do
    case SegmentDispatch.run(opts.queue, message.message_id, envelopes, sent) do
      {:ok, message_id} ->
        accept(message_id, claim, opts)

      {:error, :pre_publish, reason} ->
        withdraw(message, claim, opts)
        {:error, reason}

      {:error, :post_publish, reason} ->
        _ = Idempotency.interrupt(opts.idempotency, claim)
        {:error, reason}
    end
  end

  defp publish(message, [envelope], sent, claim, opts) do
    if MapSet.member?(sent, envelope.gateway_id),
      do: accept(message.message_id, claim, opts),
      else: enqueue(message, envelope, claim, opts)
  end

  defp enqueue(message, envelope, claim, opts) do
    case WorkQueue.enqueue(opts.queue, envelope) do
      :ok ->
        accept(message.message_id, claim, opts)

      {:ambiguous, _reason} = result ->
        _ = Idempotency.interrupt(opts.idempotency, claim)
        {:error, result}

      {:error, _reason} ->
        withdraw(message, claim, opts)
        {:error, :non_ok}
    end
  end

  # The message is queued, so the request succeeded even if this write fails.
  defp accept(message_id, claim, opts) do
    _ = Idempotency.accept(opts.idempotency, claim)
    {:ok, message_id}
  end

  # For a failure that queued nothing in this request. Once the lease is lost,
  # the reference and the DLR registration belong to the request that took over.
  defp discard(message, claim, opts) do
    result = abandon(claim, opts)
    if result == :released, do: Production.release_reference(message, opts)
    result
  end

  defp withdraw(message, claim, opts) do
    if discard(message, claim, opts) == :released, do: Production.delete_dlr(message, opts)
  end

  defp abandon(%{checkpoint: nil} = claim, opts) do
    if Idempotency.release(opts.idempotency, claim) == :ok, do: :released, else: :kept
  end

  defp abandon(claim, opts) do
    _ = Idempotency.interrupt(opts.idempotency, claim)
    :kept
  end

  defp fingerprint(message, opts) do
    dlr = Map.get(opts, :dlr_request) || %DlrRequest{}

    fields = [
      message.to,
      message.from,
      message.encoded_short_message,
      message.coding,
      dlr.enabled,
      dlr.level,
      dlr.method,
      dlr.url,
      dlr.request_receipt,
      dlr.register_callback
    ]

    :crypto.hash(:sha256, [@fingerprint_version | Enum.map(fields, &length_prefixed/1)])
  end

  defp length_prefixed(value) do
    bytes = to_string(value)
    [<<byte_size(bytes)::32>>, bytes]
  end
end
