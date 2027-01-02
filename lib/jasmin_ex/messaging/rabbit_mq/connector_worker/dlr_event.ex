defmodule JasminEx.Messaging.RabbitMQ.ConnectorWorker.DlrEvent do
  @moduledoc """
  Builds the events a worker publishes for the DLR pipeline, as
  `{routing_key, payload}`.
  """

  @doc "The SMSC answered the submit."
  def response(known), do: {"dlr.submit_sm_resp", encode(known)}

  @doc "The submit ended without an SMSC answer."
  def outcome(envelope, evidence, observed_at_ms, dispatched_at_ms) do
    {outcome, reason} = describe(evidence)
    {gateway_id, segment_index, total_segments} = segment_identity(envelope)

    payload =
      %{
        "gateway_id" => gateway_id,
        "connector_id" => envelope.connector_id,
        "attempt" => envelope.attempt,
        "segment_index" => segment_index,
        "total_segments" => total_segments,
        "outcome" => outcome,
        "reason" => reason,
        "observed_at_ms" => observed_at_ms
      }
      |> maybe_put("dispatched_at_ms", dispatched_at_ms)
      |> encode()

    {"dlr.submit_outcome", payload}
  end

  defp describe(%{stage: :pre_write, reason: :validity_expired}),
    do: {"failed", "VALIDITY_EXPIRED"}

  defp describe(%{reason: reason}), do: {"unresolved", Atom.to_string(reason)}

  defp segment_identity(%{segment: %{message_id: message_id, index: index, count: count}}),
    do: {message_id, index, count}

  defp segment_identity(%{gateway_id: gateway_id}), do: {gateway_id, 1, 1}

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)

  defp encode(map), do: map |> :json.encode() |> IO.iodata_to_binary()
end
