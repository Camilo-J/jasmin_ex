defmodule JasminEx.Messaging.RabbitMQ.Client do
  @moduledoc false

  def open_connection(opts) when is_list(opts) do
    case AMQP.Connection.open(opts) do
      {:ok, conn} -> {:ok, %{pid: conn.pid, conn: conn}}
      error -> error
    end
  end

  def close_connection(%{conn: conn}), do: AMQP.Connection.close(conn)
  def connection_pid(%{pid: pid}), do: pid

  def open_channel(%{conn: conn}) do
    case while_open(fn -> AMQP.Channel.open(conn) end) do
      {:ok, ch} -> {:ok, %{pid: ch.pid, channel: ch}}
      error -> error
    end
  end

  def close_channel(%{channel: ch}), do: while_open(fn -> AMQP.Channel.close(ch) end)
  def select_confirms(%{channel: ch}), do: AMQP.Confirm.select(ch)

  @classic_queue_arguments [{"x-queue-type", :longstr, "classic"}]
  @wait_queue_ttl_ms 5_000

  def queue_declare_opts, do: [durable: true, arguments: @classic_queue_arguments]

  def wait_queue_ttl_ms, do: @wait_queue_ttl_ms

  def work_queue_name(prefix, connector_id)
      when is_binary(prefix) and is_binary(connector_id) and prefix != "" and connector_id != "" do
    prefix <> "." <> connector_id
  end

  def retry_wait_queue_name(prefix, connector_id)
      when is_binary(prefix) and is_binary(connector_id) and prefix != "" and
             connector_id != "" do
    prefix <> "-retry." <> connector_id <> ".wait"
  end

  def wait_queue_declare_opts(routing_key, opts \\ [])
      when is_binary(routing_key) and routing_key != "" and is_list(opts) do
    exchange = Keyword.get(opts, :exchange, "")
    ttl_ms = Keyword.get(opts, :ttl_ms, @wait_queue_ttl_ms)

    [
      durable: true,
      arguments: [
        {"x-queue-type", :longstr, "quorum"},
        {"x-overflow", :longstr, "reject-publish"},
        {"x-dead-letter-exchange", :longstr, exchange},
        {"x-dead-letter-routing-key", :longstr, routing_key},
        {"x-dead-letter-strategy", :longstr, "at-least-once"},
        {"x-message-ttl", :long, ttl_ms}
      ]
    ]
  end

  def declare_queue(%{channel: ch}, name, opts),
    do: AMQP.Queue.declare(ch, name, opts)

  def declare_exchange(%{channel: ch}, name, type, opts),
    do: AMQP.Exchange.declare(ch, name, type, opts)

  def bind_queue(%{channel: ch}, queue, exchange, opts),
    do: AMQP.Queue.bind(ch, queue, exchange, opts)

  def return(%{channel: ch}, handler), do: AMQP.Basic.return(ch, handler)

  def headers(%{headers: headers}) when is_list(headers), do: headers
  def headers(_meta), do: []

  def header(meta, name) when is_binary(name) do
    case List.keyfind(headers(meta), name, 0) do
      {^name, _type, value} -> {:ok, value}
      _ -> :error
    end
  end

  def publish(%{channel: ch}, exchange, key, payload, opts),
    do: AMQP.Basic.publish(ch, exchange, key, payload, opts)

  def wait_for_confirms(%{channel: ch}, ms) when is_integer(ms) and ms > 0,
    do: AMQP.Confirm.wait_for_confirms(ch, {ms, :millisecond})

  def qos(%{channel: ch}, opts), do: while_open(fn -> AMQP.Basic.qos(ch, opts) end)

  def consume(%{channel: ch}, queue, consumer, opts),
    do: while_open(fn -> AMQP.Basic.consume(ch, queue, consumer, opts) end)

  def cancel(%{channel: ch}, consumer_tag),
    do: while_open(fn -> AMQP.Basic.cancel(ch, consumer_tag) end)

  def ack(%{channel: ch}, delivery_tag),
    do: while_open(fn -> AMQP.Basic.ack(ch, delivery_tag) end)

  def reject(%{channel: ch}, delivery_tag, opts) when is_list(opts),
    do: while_open(fn -> AMQP.Basic.reject(ch, delivery_tag, opts) end)

  defp while_open(operation) do
    operation.()
  catch
    :exit, _reason -> {:error, :channel_closed}
  end
end
