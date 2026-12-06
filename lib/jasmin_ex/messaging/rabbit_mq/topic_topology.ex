defmodule JasminEx.Messaging.RabbitMQ.TopicTopology do
  @moduledoc false

  alias JasminEx.Dlr.{Config, Deadline}
  alias JasminEx.Messaging.RabbitMQ.Client

  @exchange "messaging"

  def names(prefix) when is_binary(prefix) do
    deadline_wait =
      Map.new(Deadline.tiers(), fn {tier, _ttl_ms} ->
        {tier, Deadline.queue_name(prefix, tier)}
      end)

    %{
      exchange: @exchange,
      dlx: prefix <> ".dlx",
      lookup: prefix <> ".lookup.v1",
      http: prefix <> ".http.v1",
      dead: prefix <> ".dead.v1",
      deadline_wait: deadline_wait
    }
  end

  def lookup_arguments(dlx), do: retry_arguments(dlx, 10_000, 3)
  def http_arguments(dlx), do: retry_arguments(dlx, 30_000, 4)

  def dead_arguments do
    [
      {"x-queue-type", :longstr, "quorum"},
      {"x-overflow", :longstr, "reject-publish"}
    ]
  end

  def declare(channel, opts) when is_list(opts) do
    client = Keyword.get(opts, :client, Client)
    names = names(Keyword.fetch!(opts, :prefix))
    config = Keyword.get(opts, :config, %Config{})

    with :ok <- client.declare_exchange(channel, names.exchange, :topic, durable: true),
         :ok <- client.declare_exchange(channel, names.dlx, :fanout, durable: true),
         {:ok, _} <-
           retry_queue(
             client,
             channel,
             names.lookup,
             retry_arguments(
               names.dlx,
               config.lookup_delay_ms,
               config.lookup_additional_attempts + 1
             )
           ),
         {:ok, _} <-
           retry_queue(
             client,
             channel,
             names.http,
             retry_arguments(names.dlx, config.http_delay_ms, config.http_additional_attempts + 1)
           ),
         {:ok, _} <- client.declare_queue(channel, names.dead, queue_opts(dead_arguments())),
         :ok <- client.bind_queue(channel, names.lookup, names.exchange, routing_key: "dlr.*"),
         :ok <-
           client.bind_queue(channel, names.http, names.exchange, routing_key: "dlr_thrower.http"),
         :ok <- client.bind_queue(channel, names.dead, names.dlx, routing_key: "") do
      declare_deadline_wait_queues(client, channel, names)
    end
  end

  defp declare_deadline_wait_queues(client, channel, names) do
    Enum.reduce_while(Deadline.tiers(), :ok, fn {tier, ttl_ms}, :ok ->
      queue = Map.fetch!(names.deadline_wait, tier)

      opts =
        Client.wait_queue_declare_opts("dlr.deadline",
          exchange: names.exchange,
          ttl_ms: ttl_ms
        )

      with {:ok, _} <- retry_queue(client, channel, queue, opts[:arguments]),
           :ok <-
             client.bind_queue(channel, queue, names.exchange,
               routing_key: Deadline.routing_key(tier)
             ) do
        {:cont, :ok}
      else
        error -> {:halt, error}
      end
    end)
  end

  defp retry_arguments(dlx, delay_ms, delivery_limit) do
    [
      {"x-queue-type", :longstr, "quorum"},
      {"x-single-active-consumer", :bool, true},
      {"x-delayed-retry-type", :longstr, "all"},
      {"x-delayed-retry-min", :long, delay_ms},
      {"x-delayed-retry-max", :long, delay_ms},
      {"x-overflow", :longstr, "reject-publish"},
      {"x-dead-letter-exchange", :longstr, dlx},
      {"x-dead-letter-strategy", :longstr, "at-least-once"},
      {"x-delivery-limit", :long, delivery_limit}
    ]
  end

  defp retry_queue(client, channel, name, args) do
    case client.declare_queue(channel, name, queue_opts(args)) do
      {:ok, _} = ok -> ok
      {:error, {:inequivalent_arguments, _detail}} -> {:error, :incompatible_queue_arguments}
      {:error, reason} -> {:error, classify_declaration_failure(reason)}
    end
  end

  def classify_declaration_failure(reason) do
    case reason do
      {{:shutdown, {:server_initiated_close, 406, _detail}} = close, {:gen_server, :call, _args}} ->
        case classify_declaration_failure(close) do
          {:broker, _} -> {:broker, reason}
          classification -> classification
        end

      {:shutdown, {:server_initiated_close, 406, detail}} when is_binary(detail) ->
        cond do
          String.contains?(detail, "inequivalent arg") -> :incompatible_queue_arguments
          String.contains?(detail, "x-delayed-retry") -> :delayed_retry_unsupported
          true -> {:broker, reason}
        end

      _ ->
        {:broker, reason}
    end
  end

  defp queue_opts(args), do: [durable: true, arguments: args]
end
