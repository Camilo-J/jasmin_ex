defmodule JasminEx.MtSubmitPipeline.Idempotency do
  @moduledoc """
  Public boundary for the durable record behind an `Idempotency-Key`.

  A record is scoped by user and key digest and backed by a `{module, context}`
  store adapter, and every operation is one atomic step on that record. A record
  is `pending` while one request owns it through a lease, and `accepted` once the
  message was queued. An owner stores a checkpoint (connector, concatenation
  mode and reference) before it publishes, so that a later request can repeat
  the same message instead of creating another one. A record without a
  checkpoint published nothing, so after the resume window it starts over.

  Every failure of the store is reported as `:unavailable`.
  """

  alias JasminEx.MtSubmitPipeline.Idempotency.Claim

  @lease_ms 30_000
  @resume_window_ms 3_600_000
  @default_retention_ms 86_400_000

  @type store :: {module(), term()}
  @type key_id :: {String.t(), binary()}
  @type checkpoint :: %{
          connector_id: String.t(),
          concat: :udh | :sar | nil,
          reference: 1..255 | nil
        }
  @type transition :: :ok | {:error, :not_owned | :unavailable}
  @type claim_attrs :: %{
          fingerprint: binary(),
          message_id: String.t(),
          owner: String.t(),
          now_ms: integer(),
          lease_ms: pos_integer(),
          retention_ms: pos_integer(),
          window_ms: pos_integer()
        }

  @callback claim(term(), key_id(), claim_attrs()) ::
              {:ok, :new}
              | {:ok, :resume, String.t(), checkpoint() | nil}
              | {:ok, :replay, String.t()}
              | {:error, :reused | :in_progress | :unresolved | :unavailable}
  @callback checkpoint(term(), key_id(), String.t(), checkpoint(), integer(), pos_integer()) ::
              transition()
  @callback accept(term(), key_id(), String.t()) :: transition()
  @callback interrupt(term(), key_id(), String.t()) :: transition()
  @callback release(term(), key_id(), String.t()) :: transition()

  @doc """
  Claims the key, or classifies the request against the existing record.

  Options: `:message_id` (required), `:retention_ms` (counted from the first
  claim) and `:clock` (a zero-arity function returning milliseconds).
  """
  @spec claim(store() | term(), String.t(), binary(), binary(), keyword()) ::
          {:ok, Claim.t()}
          | {:replay, String.t()}
          | {:error, :reused | :in_progress | :unresolved | :unavailable}
  def claim(store, uid, key_digest, fingerprint, opts) do
    message_id = Keyword.fetch!(opts, :message_id)
    owner = Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)
    claim = %Claim{key_id: {uid, key_digest}, owner: owner, message_id: message_id}

    attrs = %{
      fingerprint: fingerprint,
      message_id: message_id,
      owner: owner,
      now_ms: now_ms(opts),
      lease_ms: @lease_ms,
      retention_ms: Keyword.get(opts, :retention_ms, @default_retention_ms),
      window_ms: @resume_window_ms
    }

    case call(store, :claim, [claim.key_id, attrs]) do
      {:ok, :new} ->
        {:ok, claim}

      {:ok, :resume, stored_id, checkpoint} ->
        {:ok, %{claim | message_id: stored_id, checkpoint: checkpoint}}

      {:ok, :replay, stored_id} ->
        {:replay, stored_id}

      {:error, reason} when reason in [:reused, :in_progress, :unresolved] ->
        {:error, reason}

      _unavailable ->
        # The claim may have been written. Expiring it is safe whether or not it
        # holds a checkpoint, and lets a retry take over at once.
        _ = interrupt(store, claim)
        {:error, :unavailable}
    end
  end

  @doc "Stores what is about to be published and renews the lease. Owner-checked."
  @spec checkpoint(store(), Claim.t(), checkpoint(), keyword()) :: transition()
  def checkpoint(store, %Claim{} = claim, checkpoint, opts \\ []) do
    transition(store, :checkpoint, [
      claim.key_id,
      claim.owner,
      checkpoint,
      now_ms(opts),
      @lease_ms
    ])
  end

  @doc "Marks the message as queued. Not owner-checked: a successful enqueue stays true."
  @spec accept(store(), Claim.t()) :: transition()
  def accept(store, %Claim{} = claim),
    do: transition(store, :accept, [claim.key_id, claim.message_id])

  @doc "Expires the lease now, keeping the record. Owner-checked."
  @spec interrupt(store(), Claim.t()) :: transition()
  def interrupt(store, %Claim{} = claim),
    do: transition(store, :interrupt, [claim.key_id, claim.owner])

  @doc "Deletes the record. Owner-checked."
  @spec release(store(), Claim.t()) :: transition()
  def release(store, %Claim{} = claim),
    do: transition(store, :release, [claim.key_id, claim.owner])

  defp transition(store, operation, args) do
    case call(store, operation, args) do
      :ok -> :ok
      {:error, :not_owned} -> {:error, :not_owned}
      _other -> {:error, :unavailable}
    end
  end

  defp call({module, context}, operation, args) when is_atom(module) and not is_nil(module) do
    apply(module, operation, [context | args])
  rescue
    _error -> {:error, :unavailable}
  catch
    :exit, _reason -> {:error, :unavailable}
    :throw, _value -> {:error, :unavailable}
  end

  defp call(_store, _operation, _args), do: {:error, :unavailable}

  defp now_ms(opts) do
    case Keyword.get(opts, :clock) do
      nil -> System.system_time(:millisecond)
      clock -> clock.()
    end
  end
end
