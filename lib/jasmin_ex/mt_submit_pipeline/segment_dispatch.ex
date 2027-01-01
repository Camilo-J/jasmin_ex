defmodule JasminEx.MtSubmitPipeline.SegmentDispatch do
  @moduledoc """
  Publishes the envelopes of one multipart message in order.

  Every envelope is validated before the first publish, so a `:pre_publish`
  error means nothing reached the queue. Publishing stops at the first failure;
  from then on earlier segments may already be queued (`:post_publish`).
  A resumed message passes the gateway ids already sent: they are validated with
  the rest but not published again.
  """

  alias JasminEx.Messaging.Envelope
  alias JasminEx.Messaging.WorkQueue

  @spec run(term(), String.t(), term(), MapSet.t(String.t())) ::
          {:ok, String.t()} | {:error, :pre_publish | :post_publish, atom()}
  def run(queue, message_id, envelopes, sent \\ MapSet.new()) do
    case validate_envelopes(message_id, envelopes) do
      :ok -> publish_all(queue, message_id, Enum.reject(envelopes, &(&1.gateway_id in sent)))
      {:error, reason} -> {:error, :pre_publish, reason}
    end
  end

  defp validate_envelopes(message_id, [_first | _rest] = envelopes) do
    count = length(envelopes)

    envelopes
    |> Enum.with_index(1)
    |> Enum.reduce_while(:ok, fn {envelope, index}, :ok ->
      halt_invalid(validate_envelope(message_id, envelope, index, count))
    end)
    |> unique_gateway_ids(envelopes)
  end

  defp validate_envelopes(_message_id, _envelopes), do: {:error, :invalid_dispatch}

  defp halt_invalid(:ok), do: {:cont, :ok}
  defp halt_invalid(error), do: {:halt, error}

  defp validate_envelope(message_id, %Envelope{segment: segment} = envelope, index, count)
       when is_map(segment) do
    cond do
      segment.message_id != message_id -> {:error, :invalid_dispatch}
      segment.count != count -> {:error, :invalid_count}
      segment.index != index -> {:error, :invalid_dispatch}
      true -> encodable(envelope)
    end
  end

  defp validate_envelope(_message_id, _envelope, _index, _count), do: {:error, :invalid_envelope}

  defp encodable(envelope) do
    with {:ok, _bytes} <- Envelope.encode(envelope), do: :ok
  end

  defp unique_gateway_ids(:ok, envelopes) do
    ids = Enum.map(envelopes, & &1.gateway_id)
    if Enum.uniq(ids) == ids, do: :ok, else: {:error, :duplicate_gateway_id}
  end

  defp unique_gateway_ids(error, _envelopes), do: error

  defp publish_all(queue, message_id, envelopes) do
    Enum.reduce_while(envelopes, {:ok, message_id}, fn envelope, ok ->
      case enqueue(queue, envelope) do
        :ok -> {:cont, ok}
        {:error, :non_ok} -> {:halt, {:error, :post_publish, :non_ok}}
        _uncertain -> {:halt, {:error, :post_publish, :uncertain}}
      end
    end)
  end

  defp enqueue(queue, envelope) do
    WorkQueue.enqueue(queue, envelope)
  rescue
    error -> {:error, {:exception, error}}
  catch
    :exit, reason -> {:error, {:exit, reason}}
  end
end
