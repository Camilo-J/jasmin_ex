defmodule JasminEx.Messaging.RabbitMQ.ConnectorWorker.SubmitJournal do
  @moduledoc """
  Reads and writes the settlement record of one envelope and attempt. Every write
  keeps the record at least `SettlementJournal.min_retention_ms/0`.
  """

  alias JasminEx.Messaging.{SettlementJournal, StateStoreJournal}

  def read(store, envelope),
    do: StateStoreJournal.read(store, envelope.gateway_id, envelope.attempt)

  def dispatching(envelope, dispatched_at_ms) do
    SettlementJournal.dispatching(
      envelope.gateway_id,
      envelope.attempt,
      dispatched_at_ms,
      envelope.enqueued_at
    )
  end

  @doc "Creates the record only if it does not exist yet."
  def create({module, _} = store, record, ttl_ms) when is_atom(module),
    do: StateStoreJournal.create(store, record, retention_ms(ttl_ms))

  def create(_store, _record, _ttl_ms), do: {:error, :unavailable}

  @doc "Stores an SMSC answer that the DLR pipeline also needs."
  def record_response(store, envelope, attrs, ttl_ms),
    do: attach(store, envelope, attrs, ttl_ms, &SettlementJournal.record_known_response/2)

  @doc "Stores an SMSC answer only to settle a later redelivery."
  def remember_response(store, envelope, attrs, ttl_ms),
    do: attach(store, envelope, attrs, ttl_ms, &SettlementJournal.remember_response/2)

  @doc "Stores an outcome, or keeps the one already recorded. Returns the dispatch time."
  def record_outcome(store, envelope, outcome, ttl_ms) do
    with {:ok, record} <- read(store, envelope),
         {:ok, recorded} <- keep_or_record(record, outcome),
         :ok <- StateStoreJournal.write(store, recorded, retention_ms(ttl_ms)) do
      {:ok, record.dispatched_at_ms}
    end
  end

  defp attach(store, envelope, attrs, ttl_ms, attach) do
    with {:ok, record} <- read(store, envelope),
         {:ok, recorded} <-
           attach.(record, known_attrs(envelope, attrs, record.dispatched_at_ms)),
         :ok <- StateStoreJournal.write(store, recorded, retention_ms(ttl_ms)) do
      {:ok, recorded.known_response}
    end
  end

  defp known_attrs(envelope, attrs, dispatched_at_ms) do
    base = %{
      gateway_id: envelope.gateway_id,
      connector_id: envelope.connector_id,
      attempt: envelope.attempt,
      smsc_id: Map.get(attrs, :smsc_id),
      status: Map.fetch!(attrs, :status),
      observed_at_ms: Map.fetch!(attrs, :observed_at_ms),
      dispatched_at_ms: dispatched_at_ms
    }

    case envelope.segment do
      %{message_id: message_id, index: index, count: count} ->
        Map.merge(base, %{message_id: message_id, segment_index: index, total_segments: count})

      _single ->
        base
    end
  end

  defp keep_or_record(record, outcome) do
    case SettlementJournal.record_outcome(record, outcome) do
      {:ok, recorded} -> {:ok, recorded}
      {:error, :outcome_already_recorded} -> {:ok, record}
      other -> other
    end
  end

  defp retention_ms(ttl_ms), do: max(ttl_ms, SettlementJournal.min_retention_ms())
end
