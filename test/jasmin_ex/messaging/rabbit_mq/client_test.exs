defmodule JasminEx.Messaging.RabbitMQ.ClientTest do
  use ExUnit.Case, async: true

  alias JasminEx.Messaging.RabbitMQ.Client

  test "consumer operations on a dead channel return an error instead of exiting" do
    {pid, ref} = spawn_monitor(fn -> :ok end)
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}
    channel = %{pid: pid, channel: %AMQP.Channel{pid: pid}}

    for operation <- [
          &Client.qos(&1, prefetch_count: 1),
          &Client.consume(&1, "queue", self(), no_ack: false),
          &Client.cancel(&1, "tag"),
          &Client.ack(&1, 1),
          &Client.reject(&1, 1, requeue: false),
          &Client.close_channel/1
        ] do
      assert {:error, :channel_closed} = operation.(channel)
    end
  end

  test "opening a channel on a dead connection returns an error" do
    {pid, ref} = spawn_monitor(fn -> :ok end)
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}

    assert {:error, _reason} =
             Client.open_channel(%{pid: pid, conn: %AMQP.Connection{pid: pid}})
  end
end
