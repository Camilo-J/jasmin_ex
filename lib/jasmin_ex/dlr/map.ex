defmodule JasminEx.Dlr.Map do
  @moduledoc false

  alias JasminEx.Dlr.ClosedRecord
  alias JasminEx.StateStore

  @request_kind "request"
  @reverse_kind "reverse"
  @source "httpapi"
  @default_expiry_s 86_400
  @default_window_s 3_600

  @spec request_key(binary()) :: binary()
  def request_key(gateway_id) when is_binary(gateway_id) do
    <<"DLR", 1, "req", byte_size(gateway_id)::32, gateway_id::binary>>
  end

  @doc """
  Reverse key of a correlation group and normalized SMSC id. A connector
  without a declared group is its own group, so its key is unchanged.
  """
  @spec reverse_key(binary(), binary()) :: binary()
  def reverse_key(correlation_group, normalized)
      when is_binary(correlation_group) and is_binary(normalized) do
    <<"DLR", 1, "rev", byte_size(correlation_group)::32, correlation_group::binary,
      byte_size(normalized)::32, normalized::binary>>
  end

  @spec normalize_smsc_id(binary()) :: {:ok, binary()} | {:error, :invalid_smsc_id}
  def normalize_smsc_id(raw) when is_binary(raw) and raw != "" do
    {:ok, raw |> ascii_upcase() |> strip_leading_zeros()}
  end

  def normalize_smsc_id(_raw), do: {:error, :invalid_smsc_id}

  @spec register(StateStore.store(), map(), {module(), term()}) ::
          :ok | {:error | :ambiguous, term()}
  def register(store, attrs, clock) when is_map(attrs) do
    with {:ok, record} <- build_request(attrs, now_ms(clock)),
         {:ok, payload} <- encode(record) do
      StateStore.put(
        store,
        request_key(record.gateway_id),
        payload,
        ttl_ms(record, now_ms(clock))
      )
    end
  end

  @spec fetch_request(StateStore.store(), binary(), {module(), term()}) ::
          {:ok, map()} | :missing | {:error, term()}
  def fetch_request(store, gateway_id, clock) when is_binary(gateway_id) do
    fetch_typed(store, request_key(gateway_id), @request_kind, clock)
  end

  @spec delete_request(StateStore.store(), binary()) ::
          :deleted | :missing | {:error | :ambiguous, term()}
  def delete_request(store, gateway_id) when is_binary(gateway_id) do
    StateStore.delete(store, request_key(gateway_id))
  end

  @spec put_reverse(StateStore.store(), map(), {module(), term()}) ::
          :ok | {:error | :ambiguous, term()}
  def put_reverse(store, attrs, clock) when is_map(attrs) do
    with {:ok, record} <- build_reverse(attrs, now_ms(clock)) do
      write_reverse(store, record, clock)
    end
  end

  @doc """
  Read-only check for whether writing `attrs` as a reverse mapping would
  collide with a different open message or segment.
  """
  @spec check_reverse_collision(StateStore.store(), map(), {module(), term()}) ::
          :ok | {:error, term()}
  def check_reverse_collision(store, attrs, clock) when is_map(attrs) do
    with {:ok, record} <- build_reverse(attrs, now_ms(clock)) do
      key = reverse_key(record.correlation_group, record.normalized_smsc_id)

      case fetch_typed(store, key, @reverse_kind, clock) do
        :missing -> :ok
        {:ok, existing} -> check_existing_reverse(store, existing, record, clock)
        {:error, _reason} = error -> error
      end
    end
  end

  @doc """
  Bounds an existing reverse key's expiry to `expires_at_ms` when it still
  belongs to `gateway_id`, without modifying another message's mapping.
  """
  @spec expire_reverse(
          StateStore.store(),
          binary(),
          binary(),
          binary(),
          integer(),
          {module(), term()}
        ) :: :ok | {:error | :ambiguous, term()}
  def expire_reverse(store, correlation_group, raw_smsc_id, gateway_id, expires_at_ms, clock)
      when is_binary(correlation_group) and is_binary(raw_smsc_id) and is_binary(gateway_id) and
             is_integer(expires_at_ms) do
    with {:ok, normalized} <- normalize_smsc_id(raw_smsc_id) do
      key = reverse_key(correlation_group, normalized)

      case fetch_typed(store, key, @reverse_kind, clock) do
        {:ok, %{gateway_id: ^gateway_id} = record} ->
          updated =
            Map.merge(record, %{version: 1, kind: @reverse_kind, expires_at_ms: expires_at_ms})

          persist_reverse(store, key, updated, clock)

        {:ok, _other_owner} ->
          :ok

        :missing ->
          :ok

        {:error, _reason} = error ->
          error
      end
    end
  end

  @spec fetch_reverse(StateStore.store(), binary(), binary(), {module(), term()}) ::
          {:ok, map()} | :missing | {:error, term()}
  def fetch_reverse(store, correlation_group, raw_smsc_id, clock)
      when is_binary(correlation_group) and is_binary(raw_smsc_id) do
    with {:ok, normalized} <- normalize_smsc_id(raw_smsc_id) do
      fetch_typed(store, reverse_key(correlation_group, normalized), @reverse_kind, clock)
    end
  end

  defp check_existing_reverse(store, existing, record, clock) do
    case compare_reverse(existing, record) do
      :ok ->
        :ok

      {:error, :reverse_collision} = collision ->
        holder_closed_or_collision(store, existing, clock, collision)
    end
  end

  defp holder_closed_or_collision(store, existing, clock, collision) do
    case ClosedRecord.fetch(store, existing.gateway_id, 2, clock) do
      {:ok, %ClosedRecord{}} ->
        :ok

      :missing ->
        case fetch_request(store, existing.gateway_id, clock) do
          :missing -> :ok
          {:ok, _open} -> collision
          {:error, _reason} = error -> error
        end

      {:error, _reason} = error ->
        error
    end
  end

  defp write_reverse(store, record, clock) do
    key = reverse_key(record.correlation_group, record.normalized_smsc_id)

    case fetch_typed(store, key, @reverse_kind, clock) do
      :missing -> persist_reverse(store, key, record, clock)
      {:ok, existing} -> reuse_or_compare(store, key, existing, record, clock)
      {:error, _reason} = error -> error
    end
  end

  # An SMSC may reuse a message id within a correlation group. A new message
  # takes the mapping over only from a closed message (closed delivery marker
  # present or request record gone); an open holder keeps it and the new
  # segment becomes uncorrelatable.
  defp reuse_or_compare(store, key, existing, record, clock) do
    case check_existing_reverse(store, existing, record, clock) do
      :ok ->
        if compare_reverse(existing, record) == :ok,
          do: :ok,
          else: persist_reverse(store, key, record, clock)

      other ->
        other
    end
  end

  defp persist_reverse(store, key, record, clock) do
    with {:ok, payload} <- encode(record) do
      case StateStore.put(store, key, payload, ttl_ms(record, now_ms(clock))) do
        :ok ->
          :ok

        {:ambiguous, reason} ->
          resolve_ambiguous(store, key, record, clock, reason)

        other ->
          other
      end
    end
  end

  defp resolve_ambiguous(store, key, record, clock, reason) do
    case fetch_typed(store, key, @reverse_kind, clock) do
      {:ok, existing} -> compare_reverse(existing, record)
      :missing -> {:ambiguous, reason}
      {:error, _reason} = error -> error
    end
  end

  defp compare_reverse(existing, record) do
    if existing.gateway_id == record.gateway_id and
         existing.segment_index == record.segment_index and
         existing.source == record.source do
      :ok
    else
      {:error, :reverse_collision}
    end
  end

  defp fetch_typed(store, key, kind, clock) do
    case StateStore.fetch(store, key) do
      :missing -> :missing
      {:error, _reason} = error -> error
      {:ok, payload} -> decode_fresh(payload, kind, now_ms(clock))
    end
  end

  defp decode_fresh(payload, kind, now_ms) do
    case decode(payload, kind) do
      {:ok, record} ->
        if record.expires_at_ms <= now_ms, do: :missing, else: {:ok, record}

      {:error, _reason} = error ->
        error
    end
  end

  defp build_request(attrs, now_ms) do
    with {:ok, gateway_id} <- required_binary(attrs, :gateway_id),
         {:ok, connector_id} <- required_binary(attrs, :connector_id),
         {:ok, correlation_group} <- correlation_group(attrs, connector_id),
         {:ok, url} <- required_binary(attrs, :url),
         {:ok, level} <- required_level(attrs),
         {:ok, method} <- required_method(attrs),
         {:ok, total_segments} <- positive_int_or_default(attrs, :total_segments, 1),
         {:ok, deadline_s} <- positive_int_or_default(attrs, :deadline_s, @default_window_s),
         {:ok, closed_retention_s} <-
           positive_int_or_default(attrs, :closed_retention_s, @default_window_s),
         {:ok, expiry_s} <- expiry_s(attrs),
         {:ok, hold_s} <- hold_s(attrs) do
      {:ok,
       %{
         version: 1,
         kind: @request_kind,
         gateway_id: gateway_id,
         source: @source,
         connector_id: connector_id,
         correlation_group: correlation_group,
         url: url,
         level: level,
         method: method,
         total_segments: total_segments,
         deadline_s: deadline_s,
         closed_retention_s: closed_retention_s,
         expiry_s: expiry_s,
         created_at_ms: now_ms,
         expires_at_ms: now_ms + (hold_s + expiry_s) * 1000
       }}
    end
  end

  defp build_reverse(attrs, now_ms) do
    with {:ok, connector_id} <- required_binary(attrs, :connector_id),
         {:ok, correlation_group} <- correlation_group(attrs, connector_id),
         {:ok, raw_smsc_id} <- required_binary(attrs, :raw_smsc_id),
         {:ok, gateway_id} <- required_binary(attrs, :gateway_id),
         {:ok, segment_index} <- positive_int_or_default(attrs, :segment_index, 1),
         {:ok, normalized} <- normalize_smsc_id(raw_smsc_id),
         {:ok, expiry_s} <- expiry_s(attrs) do
      {:ok,
       %{
         version: 1,
         kind: @reverse_kind,
         connector_id: connector_id,
         correlation_group: correlation_group,
         raw_smsc_id: raw_smsc_id,
         normalized_smsc_id: normalized,
         gateway_id: gateway_id,
         segment_index: segment_index,
         source: @source,
         created_at_ms: now_ms,
         expires_at_ms: now_ms + expiry_s * 1000
       }}
    end
  end

  defp encode(record) do
    payload =
      record
      |> Map.new(fn {key, value} -> {Atom.to_string(key), value} end)
      |> :json.encode()
      |> IO.iodata_to_binary()

    {:ok, payload}
  rescue
    _error -> {:error, {:malformed_map, :invalid_state}}
  end

  defp decode(payload, expected_kind) do
    map = :json.decode(payload)

    with :ok <- version(map),
         :ok <- kind(map, expected_kind),
         :ok <- source(map) do
      record_from(map, expected_kind)
    end
  rescue
    _error -> {:error, {:malformed_map, :invalid_state}}
  end

  defp version(%{"version" => 1}), do: :ok
  defp version(%{"version" => _version}), do: {:error, {:malformed_map, :unsupported_version}}
  defp version(_map), do: {:error, {:malformed_map, :invalid_state}}

  defp kind(%{"kind" => kind}, kind), do: :ok
  defp kind(_map, _kind), do: {:error, {:malformed_map, :invalid_state}}

  defp source(%{"source" => @source}), do: :ok
  defp source(%{"source" => _source}), do: {:error, {:malformed_map, :invalid_source}}
  defp source(_map), do: {:error, {:malformed_map, :invalid_source}}

  defp record_from(map, @request_kind) do
    with gateway_id when is_binary(gateway_id) <- map["gateway_id"],
         connector_id when is_binary(connector_id) <- map["connector_id"],
         {:ok, correlation_group} <- stored_group(map, connector_id),
         url when is_binary(url) <- map["url"],
         level when level in [1, 2, 3] <- map["level"],
         method when method in ["GET", "POST"] <- map["method"],
         {:ok, total_segments} <- stored_positive_int(map, "total_segments", 1),
         {:ok, deadline_s} <- stored_positive_int(map, "deadline_s", @default_window_s),
         {:ok, closed_retention_s} <-
           stored_positive_int(map, "closed_retention_s", @default_window_s),
         expiry_s when is_integer(expiry_s) and expiry_s > 0 <- map["expiry_s"],
         created_at_ms when is_integer(created_at_ms) <- map["created_at_ms"],
         expires_at_ms when is_integer(expires_at_ms) <- map["expires_at_ms"] do
      {:ok,
       %{
         gateway_id: gateway_id,
         source: @source,
         connector_id: connector_id,
         correlation_group: correlation_group,
         url: url,
         level: level,
         method: method,
         total_segments: total_segments,
         deadline_s: deadline_s,
         closed_retention_s: closed_retention_s,
         expiry_s: expiry_s,
         created_at_ms: created_at_ms,
         expires_at_ms: expires_at_ms
       }}
    else
      _ -> {:error, {:malformed_map, :invalid_state}}
    end
  end

  defp record_from(map, @reverse_kind) do
    with connector_id when is_binary(connector_id) <- map["connector_id"],
         {:ok, correlation_group} <- stored_group(map, connector_id),
         raw_smsc_id when is_binary(raw_smsc_id) <- map["raw_smsc_id"],
         normalized when is_binary(normalized) <- map["normalized_smsc_id"],
         gateway_id when is_binary(gateway_id) <- map["gateway_id"],
         {:ok, segment_index} <- stored_positive_int(map, "segment_index", 1),
         created_at_ms when is_integer(created_at_ms) <- map["created_at_ms"],
         expires_at_ms when is_integer(expires_at_ms) <- map["expires_at_ms"] do
      {:ok,
       %{
         connector_id: connector_id,
         correlation_group: correlation_group,
         raw_smsc_id: raw_smsc_id,
         normalized_smsc_id: normalized,
         gateway_id: gateway_id,
         segment_index: segment_index,
         source: @source,
         created_at_ms: created_at_ms,
         expires_at_ms: expires_at_ms
       }}
    else
      _ -> {:error, {:malformed_map, :invalid_state}}
    end
  end

  defp positive_int_or_default(attrs, key, default) do
    case Map.get(attrs, key, default) do
      value when is_integer(value) and value > 0 -> {:ok, value}
      _invalid -> {:error, {:malformed_map, :invalid_state}}
    end
  end

  defp stored_positive_int(map, key, default) do
    case Map.get(map, key, default) do
      value when is_integer(value) and value > 0 -> {:ok, value}
      _invalid -> :error
    end
  end

  defp correlation_group(attrs, connector_id) do
    case Map.get(attrs, :correlation_group, connector_id) do
      group when is_binary(group) and group != "" -> {:ok, group}
      _invalid -> {:error, {:invalid_argument, :correlation_group}}
    end
  end

  # Records written before correlation groups existed belong to their connector.
  defp stored_group(map, connector_id) do
    case Map.get(map, "correlation_group", connector_id) do
      group when is_binary(group) and group != "" -> {:ok, group}
      _invalid -> :error
    end
  end

  defp required_binary(attrs, :raw_smsc_id) do
    case Map.get(attrs, :raw_smsc_id) do
      value when is_binary(value) and value != "" -> {:ok, value}
      _ -> {:error, :invalid_smsc_id}
    end
  end

  defp required_binary(attrs, key) do
    case Map.get(attrs, key) do
      value when is_binary(value) and value != "" -> {:ok, value}
      _ -> {:error, {:malformed_map, :invalid_state}}
    end
  end

  defp required_level(attrs) do
    case Map.get(attrs, :level) do
      level when level in [1, 2, 3] -> {:ok, level}
      _ -> {:error, {:malformed_map, :invalid_state}}
    end
  end

  defp required_method(attrs) do
    case Map.get(attrs, :method) do
      method when method in ["GET", "POST"] -> {:ok, method}
      _ -> {:error, {:malformed_map, :invalid_state}}
    end
  end

  defp expiry_s(attrs) do
    case Map.get(attrs, :expiry_s, @default_expiry_s) do
      expiry when is_integer(expiry) and expiry > 0 -> {:ok, expiry}
      _ -> {:error, {:malformed_map, :invalid_state}}
    end
  end

  defp hold_s(attrs) do
    case Map.get(attrs, :hold_s, 0) do
      hold when is_integer(hold) and hold >= 0 -> {:ok, hold}
      _ -> {:error, {:malformed_map, :invalid_state}}
    end
  end

  defp ttl_ms(record, now_ms) do
    remaining = record.expires_at_ms - now_ms
    if remaining > 0, do: remaining, else: 1
  end

  defp now_ms({module, context}), do: module.now_ms(context)

  defp ascii_upcase(<<byte, rest::binary>>) when byte in ?a..?z do
    <<byte - 32, ascii_upcase(rest)::binary>>
  end

  defp ascii_upcase(<<byte, rest::binary>>), do: <<byte, ascii_upcase(rest)::binary>>
  defp ascii_upcase(<<>>), do: <<>>

  defp strip_leading_zeros(<<"0", rest::binary>>), do: strip_leading_zeros(rest)
  defp strip_leading_zeros(rest), do: rest
end
