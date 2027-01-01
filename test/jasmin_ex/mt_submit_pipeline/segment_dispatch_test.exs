defmodule JasminEx.MtSubmitPipeline.SegmentDispatchTest do
  use ExUnit.Case, async: true

  alias JasminEx.Messaging.Envelope
  alias JasminEx.MtSubmitPipeline.SegmentDispatch

  defmodule ScriptedQueue do
    @moduledoc false

    def start(scripts) do
      {:ok, pid} = Agent.start_link(fn -> %{scripts: scripts, published: []} end)
      pid
    end

    def enqueue(agent, envelope) do
      agent
      |> Agent.get_and_update(fn state ->
        case state.scripts do
          [next | rest] ->
            {next, %{state | scripts: rest, published: state.published ++ [envelope]}}

          [] ->
            {:ok, %{state | published: state.published ++ [envelope]}}
        end
      end)
      |> unwrap()
    end

    def published(agent), do: Agent.get(agent, & &1.published)

    defp unwrap(fun) when is_function(fun, 0), do: fun.()
    defp unwrap({:raise, message}), do: raise(message)
    defp unwrap({:exit, reason}), do: exit(reason)
    defp unwrap(result), do: result
  end

  test "publishes every segment in order" do
    queue = start_queue([:ok, :ok])

    assert {:ok, "message-1"} = SegmentDispatch.run(queue, "message-1", envelopes(2))
    assert published_ids(queue) == ["message-1:1", "message-1:2"]
  end

  test "definitive rejection stops and does not publish the suffix" do
    queue = start_queue([:ok, {:error, :non_ok}, :ok])

    assert {:error, :post_publish, :non_ok} =
             SegmentDispatch.run(queue, "message-1", envelopes(3))

    assert published_ids(queue) == ["message-1:1", "message-1:2"]
  end

  test "generic, malformed, raise, and exit outcomes are uncertain and stop" do
    for script <- [
          {:error, :channel_closed},
          {:ambiguous, :channel_closed},
          :malformed,
          {:raise, "enqueue boom"},
          {:exit, :boom}
        ] do
      queue = start_queue([script, :ok])

      assert {:error, :post_publish, :uncertain} =
               SegmentDispatch.run(queue, "message-1", envelopes(2))

      assert published_ids(queue) == ["message-1:1"]
    end
  end

  test "invalid envelopes are rejected before anything is published" do
    [first, second] = envelopes(2)
    other_parent = put_in(second.segment.message_id, "message-2")
    wrong_count = put_in(second.segment.count, 3)
    duplicate_id = %{second | gateway_id: first.gateway_id}

    for {invalid, reason} <- [
          {[first, first], :invalid_dispatch},
          {[second, first], :invalid_dispatch},
          {[first, other_parent], :invalid_dispatch},
          {[first, wrong_count], :invalid_count},
          {[first, duplicate_id], :duplicate_gateway_id},
          {[first, %{second | segment: nil}], :invalid_envelope},
          {[], :invalid_dispatch}
        ] do
      queue = start_queue([])
      assert {:error, :pre_publish, ^reason} = SegmentDispatch.run(queue, "message-1", invalid)
      assert published_ids(queue) == []
    end
  end

  defp start_queue(scripts), do: {ScriptedQueue, ScriptedQueue.start(scripts)}

  defp published_ids({ScriptedQueue, agent}),
    do: Enum.map(ScriptedQueue.published(agent), & &1.gateway_id)

  defp envelopes(count), do: Enum.map(1..count, &envelope!(&1, count))

  defp envelope!(index, count) do
    {:ok, envelope} =
      Envelope.new(%{
        gateway_id: "message-1:#{index}",
        connector_id: "smpp-t",
        attempt: 1,
        max_attempts: 3,
        enqueued_at: "2026-08-01T15:00:00Z",
        expires_at: "2026-08-02T15:00:00Z",
        submit_sm: %{
          source_addr: "+12025550100",
          destination_addr: "+12025550101",
          short_message: "seg-#{index}"
        },
        segment: %{message_id: "message-1", index: index, count: count}
      })

    envelope
  end
end
