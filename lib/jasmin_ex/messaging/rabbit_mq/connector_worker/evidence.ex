defmodule JasminEx.Messaging.RabbitMQ.ConnectorWorker.Evidence do
  @moduledoc """
  Why a submit did not end in a known SMSC response, and whether it may have been
  written. `:pre_write` means it was certainly not sent.
  """

  @reasons %{
    "bind_lost" => :bind_lost,
    "disconnected" => :disconnected,
    "outcome_already_recorded" => :outcome_already_recorded,
    "queue_full" => :queue_full,
    "response_timeout" => :response_timeout,
    "system_error" => :system_error,
    "throttled" => :throttled,
    "unbinding" => :unbinding,
    "uncertain" => :uncertain,
    "unresolved_dispatch" => :unresolved_dispatch,
    "validity_expired" => :validity_expired
  }

  def new(envelope, stage, reason), do: restore(%{stage: stage, reason: reason}, envelope)

  @doc "Rebuilds evidence read from the journal, where keys and values may be strings."
  def restore(evidence, envelope) when is_map(evidence) do
    %{
      stage: normalize_stage(evidence[:stage] || evidence["stage"]),
      reason: normalize_reason(evidence[:reason] || evidence["reason"]),
      gateway_id: envelope.gateway_id,
      connector_id: envelope.connector_id,
      source_addr: envelope.submit_sm.source_addr,
      destination_addr: envelope.submit_sm.destination_addr
    }
  end

  defp normalize_stage(stage) when stage in [:pre_write, "pre_write"], do: :pre_write
  defp normalize_stage(_stage), do: :post_write

  defp normalize_reason(reason) when is_atom(reason), do: reason
  defp normalize_reason(reason) when is_binary(reason), do: Map.get(@reasons, reason, :uncertain)
  defp normalize_reason(_reason), do: :uncertain
end
