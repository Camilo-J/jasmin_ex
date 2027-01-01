defmodule JasminEx.Smpp.Client.Config do
  @moduledoc """
  Validated connector options.

  Three of them control submission from the connector's work queue:

    * `:submit_window` - messages that may await their SMSC response at once,
      1 to 100, default 10.
    * `:submit_throughput` - messages per second, a positive number. The default
      `nil` sets no limit.
    * `:submit_validity` - seconds after acceptance during which a message may
      still be sent, default 86400. The value is written into the message when it
      is accepted, so a change affects messages accepted afterwards.
  """

  alias JasminEx.Smpp.Client.ReconnectPolicy

  @default_heartbeat_ms 30_000
  @default_response_timeout_ms 5_000
  @default_dlr_window_s 3_600
  @default_submit_window 10
  @max_submit_window 100
  @default_submit_validity_s 86_400

  @enforce_keys [
    :connector_id,
    :host,
    :port,
    :system_id,
    :password,
    :system_type,
    :bind_as,
    :heartbeat_ms,
    :response_timeout_ms,
    :unbind_drain_timeout_ms,
    :reconnect,
    :deliver_handler,
    :lifecycle_notify,
    :dlr_deadline,
    :dlr_closed_retention,
    :dlr_correlation_group
  ]
  defstruct @enforce_keys ++
              [
                dlr_publisher: nil,
                submit_window: @default_submit_window,
                submit_throughput: nil,
                submit_validity: @default_submit_validity_s
              ]

  @type t :: %__MODULE__{
          connector_id: String.t(),
          host: term(),
          port: term(),
          system_id: term(),
          password: term(),
          system_type: term(),
          bind_as: term(),
          heartbeat_ms: term(),
          response_timeout_ms: term(),
          unbind_drain_timeout_ms: non_neg_integer(),
          reconnect: ReconnectPolicy.t(),
          deliver_handler: {module() | nil, term()},
          lifecycle_notify: pid() | atom() | nil,
          dlr_deadline: pos_integer(),
          dlr_closed_retention: pos_integer(),
          dlr_correlation_group: String.t(),
          dlr_publisher: {module(), term()} | nil,
          submit_window: pos_integer(),
          submit_throughput: number() | nil,
          submit_validity: pos_integer()
        }

  @spec new!(keyword()) :: t()
  def new!(opts) do
    response_timeout_ms = Keyword.get(opts, :response_timeout_ms, @default_response_timeout_ms)

    unbind_drain_timeout_ms =
      opts
      |> Keyword.get(:unbind_drain_timeout_ms, response_timeout_ms)
      |> validate_unbind_drain_timeout!()

    connector_id = connector_id!(opts)

    %__MODULE__{
      connector_id: connector_id,
      host: Keyword.fetch!(opts, :host),
      port: Keyword.fetch!(opts, :port),
      system_id: Keyword.fetch!(opts, :system_id),
      password: Keyword.fetch!(opts, :password),
      system_type: Keyword.fetch!(opts, :system_type),
      bind_as: Keyword.fetch!(opts, :bind_as),
      heartbeat_ms: Keyword.get(opts, :heartbeat_ms, @default_heartbeat_ms),
      response_timeout_ms: response_timeout_ms,
      unbind_drain_timeout_ms: unbind_drain_timeout_ms,
      reconnect: ReconnectPolicy.new(opts),
      deliver_handler: normalize_deliver_handler(Keyword.get(opts, :deliver_handler)),
      lifecycle_notify: lifecycle_notify!(Keyword.get(opts, :lifecycle_notify)),
      dlr_deadline: dlr_window!(opts, :dlr_deadline),
      dlr_closed_retention: dlr_window!(opts, :dlr_closed_retention),
      dlr_correlation_group:
        correlation_group!(Keyword.get(opts, :dlr_correlation_group, connector_id)),
      dlr_publisher: dlr_publisher!(Keyword.get(opts, :dlr_publisher)),
      submit_window: submit_window!(opts),
      submit_throughput: submit_throughput!(Keyword.get(opts, :submit_throughput)),
      submit_validity: submit_validity!(opts)
    }
  end

  def max_submit_window, do: @max_submit_window

  def default_submit_validity_s, do: @default_submit_validity_s

  @spec submit_validity!(keyword()) :: pos_integer()
  def submit_validity!(opts) do
    case Keyword.get(opts, :submit_validity, @default_submit_validity_s) do
      value when is_integer(value) and value > 0 ->
        value

      value ->
        raise ArgumentError, ":submit_validity must be a positive integer, got: #{inspect(value)}"
    end
  end

  defp submit_window!(opts) do
    case Keyword.get(opts, :submit_window, @default_submit_window) do
      value when is_integer(value) and value in 1..@max_submit_window ->
        value

      value ->
        raise ArgumentError,
              ":submit_window must be an integer from 1 to #{@max_submit_window}, got: #{inspect(value)}"
    end
  end

  defp submit_throughput!(nil), do: nil
  defp submit_throughput!(value) when is_number(value) and value > 0, do: value

  defp submit_throughput!(value) do
    raise ArgumentError,
          ":submit_throughput must be a positive number or nil, got: #{inspect(value)}"
  end

  @doc """
  Correlation lifetime of messages submitted by this connector: the delivery
  decision deadline plus the post-closure retention window, in seconds.
  """
  @spec dlr_lifetime_s(t()) :: pos_integer()
  def dlr_lifetime_s(%__MODULE__{dlr_deadline: deadline, dlr_closed_retention: retention}),
    do: deadline + retention

  defp lifecycle_notify!(notify) when is_pid(notify) or is_atom(notify), do: notify

  defp lifecycle_notify!(notify) do
    raise ArgumentError, ":lifecycle_notify must be a pid, atom, or nil, got: #{inspect(notify)}"
  end

  defp connector_id!(opts) do
    case Keyword.fetch!(opts, :connector_id) do
      connector_id when is_binary(connector_id) and connector_id != "" ->
        connector_id

      connector_id ->
        raise ArgumentError,
              ":connector_id must be a non-empty binary, got: #{inspect(connector_id)}"
    end
  end

  defp validate_unbind_drain_timeout!(timeout) when is_integer(timeout) and timeout >= 0,
    do: timeout

  defp validate_unbind_drain_timeout!(timeout) do
    raise ArgumentError,
          ":unbind_drain_timeout_ms must be a non-negative integer, got: #{inspect(timeout)}"
  end

  defp normalize_deliver_handler({handler, context}) when is_atom(handler), do: {handler, context}
  defp normalize_deliver_handler(nil), do: {nil, nil}

  defp dlr_window!(opts, key) do
    case Keyword.get(opts, key, @default_dlr_window_s) do
      value when is_integer(value) and value > 0 ->
        value

      value ->
        raise ArgumentError, "#{inspect(key)} must be a positive integer, got: #{inspect(value)}"
    end
  end

  defp correlation_group!(group) when is_binary(group) and group != "", do: group

  defp correlation_group!(group) do
    raise ArgumentError,
          ":dlr_correlation_group must be a non-empty binary, got: #{inspect(group)}"
  end

  defp dlr_publisher!(nil), do: nil
  defp dlr_publisher!({module, context}) when is_atom(module), do: {module, context}

  defp dlr_publisher!(value) do
    raise ArgumentError,
          ":dlr_publisher must be nil or {module, context}, got: #{inspect(value)}"
  end
end
