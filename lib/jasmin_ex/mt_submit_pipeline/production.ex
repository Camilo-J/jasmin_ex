defmodule JasminEx.MtSubmitPipeline.Production do
  @moduledoc false

  alias JasminEx.Dlr.Config, as: DlrConfig
  alias JasminEx.Dlr.Map, as: DlrMap
  alias JasminEx.Dlr.Request, as: DlrRequest
  alias JasminEx.Messaging.Envelope
  alias JasminEx.Messaging.WorkQueue
  alias JasminEx.MtSubmitPipeline.ConcatReference
  alias JasminEx.MtSubmitPipeline.ConcatReference.Lease
  alias JasminEx.MtSubmitPipeline.Segmentation
  alias JasminEx.MtSubmitPipeline.SegmentDispatch
  alias JasminEx.Routing
  alias JasminEx.Routing.Routable
  alias JasminEx.Routing.RouteTable
  alias JasminEx.Smpp.Client.Config, as: ConnectorConfig
  alias JasminEx.Smpp.PDU.Coding
  alias JasminEx.Smpp.PDU.Tlv

  @allowed_keys MapSet.new([:uid, :to, :from, :content, :hex_content, :coding])
  @allowed_coding [0, 1, 2, 3, 8]
  @max_encoded_octets 254
  @default_max_attempts 3

  def stages(opts) when is_map(opts) do
    router = Map.fetch!(opts, :router)
    queue = Map.fetch!(opts, :queue)

    %{
      validate: &validate/1,
      route: &route(&1, router),
      prepare: &prepare(&1, opts),
      dispatch: &dispatch(&1, queue, opts)
    }
  end

  def validate(input) when is_map(input) do
    with :ok <- reject_unknown(input),
         {:ok, uid} <- require_binary(input, :uid, :missing_uid),
         {:ok, to} <- require_binary(input, :to, :missing_to),
         {:ok, from} <- require_binary(input, :from, :missing_from),
         {:ok, payload} <- validate_payload(input) do
      {:ok, Map.merge(payload, %{uid: uid, to: to, from: from})}
    end
  end

  def validate(_input), do: {:error, :unknown_field}

  def validate_payload(input) when is_map(input) do
    payload = Map.take(input, [:content, :hex_content, :coding])

    with {:ok, content} <- resolve_content(payload),
         {:ok, coding} <- resolve_coding(payload),
         {:ok, encoded} <- encoded_short_message(payload, content, coding) do
      {:ok,
       %{
         content: content,
         coding: coding,
         encoded_short_message: encoded
       }}
    end
  end

  def validate_payload(_input), do: {:error, :unknown_field}

  def route(message, router) do
    snapshot = Routing.snapshot(router)

    with {:ok, user} <- fetch_user(snapshot, message.uid),
         {:ok, group} <- fetch_group(snapshot, user.gid),
         {:ok, routable} <-
           Routable.new(
             user: user,
             group: group,
             source: message.from,
             destination: message.to,
             content: message.content,
             tags: []
           ),
         {:ok, route} <- fetch_route(snapshot, routable) do
      {:ok, Map.merge(message, %{route: route, connector_id: route.connector.id})}
    end
  end

  def prepare(message, opts) do
    message_id = message_id(opts)

    with {:ok, message} <- prepare_multipart(message, message_id, opts) do
      {:ok, Map.put(message, :message_id, message_id)}
    end
  end

  @doc false
  def resume_prepare(%{encoded_short_message: encoded} = message, message_id, _checkpoint)
      when byte_size(encoded) <= @max_encoded_octets,
      do: {:ok, Map.put(message, :message_id, message_id)}

  def resume_prepare(message, message_id, %{concat: concat, reference: reference}) do
    with {:ok, plan} <-
           plan(message, concat: concat, max_segments: 255, reference: reference) do
      multipart = %{plan: plan, reference: reference, lease: nil}
      {:ok, Map.merge(message, %{message_id: message_id, multipart: multipart})}
    end
  end

  @doc false
  def envelopes(%{multipart: multipart} = message, opts),
    do: child_envelopes(message, opts, multipart)

  def envelopes(message, opts) do
    with {:ok, envelope} <- envelope(message, opts), do: {:ok, [envelope]}
  end

  def envelope(message, opts \\ %{}) do
    ttl_ms = ttl_ms(message, opts)
    now = DateTime.utc_now()

    Envelope.new(%{
      gateway_id: message.message_id,
      connector_id: message.connector_id,
      attempt: 1,
      max_attempts: Map.get(opts, :max_attempts, @default_max_attempts),
      enqueued_at: DateTime.to_iso8601(now),
      expires_at: DateTime.to_iso8601(DateTime.add(now, ttl_ms, :millisecond)),
      submit_sm: submit_sm(message, opts)
    })
  end

  def dispatch(%{multipart: multipart} = message, queue, opts) do
    with {:ok, envelopes} <- child_envelopes(message, opts, multipart),
         :ok <- register_dlr(message, opts) do
      queue
      |> SegmentDispatch.run(message.message_id, envelopes)
      |> after_multipart_dispatch(message, opts)
    else
      {:ambiguous, reason} ->
        _ = release_reference(message, opts)
        {:error, {:ambiguous, reason}}

      error ->
        _ = release_reference(message, opts)
        error
    end
  end

  def dispatch(message, queue, opts) do
    with {:ok, envelope} <- envelope(message, opts) do
      dispatch_registered(message, queue, opts, envelope)
    end
  end

  defp after_multipart_dispatch({:ok, _message_id} = ok, _message, _opts), do: ok

  defp after_multipart_dispatch({:error, :pre_publish, reason}, message, opts) do
    _ = release_reference(message, opts)
    _ = delete_dlr(message, opts)
    {:error, reason}
  end

  defp after_multipart_dispatch({:error, :post_publish, reason}, _message, _opts),
    do: {:error, reason}

  defp dispatch_registered(message, queue, opts, envelope) do
    case register_dlr(message, opts) do
      :ok -> after_enqueue(WorkQueue.enqueue(queue, envelope), message, opts)
      {:error, reason} -> {:error, reason}
      {:ambiguous, reason} -> {:error, {:ambiguous, reason}}
    end
  end

  defp after_enqueue(:ok, message, _opts), do: {:ok, message.message_id}

  # The broker may hold the message, so its DLR registration must survive.
  defp after_enqueue({:ambiguous, _reason} = result, _message, _opts), do: {:error, result}

  defp after_enqueue({:error, _reason}, message, opts) do
    _ = delete_dlr(message, opts)
    {:error, :non_ok}
  end

  defp submit_sm(message, opts) do
    submit = %{
      source_addr: message.from,
      destination_addr: message.to,
      short_message: message.encoded_short_message,
      data_coding: message.coding
    }

    if request_receipt?(opts), do: Map.put(submit, :registered_delivery, 1), else: submit
  end

  defp prepare_multipart(%{encoded_short_message: encoded} = message, _message_id, _opts)
       when byte_size(encoded) <= @max_encoded_octets,
       do: {:ok, message}

  defp prepare_multipart(message, message_id, opts) do
    options = [
      concat: Map.get(opts, :concat, :udh),
      max_segments: Map.get(opts, :max_segments, 5)
    ]

    with {:ok, _template} <- plan(message, options ++ [reference: 1]),
         {:ok, reference, lease} <- allocate_reference(message, message_id, opts) do
      case plan(message, options ++ [reference: reference]) do
        {:ok, plan} ->
          {:ok, Map.put(message, :multipart, %{plan: plan, reference: reference, lease: lease})}

        error ->
          _ = release_lease(lease, opts)
          error
      end
    end
  end

  defp plan(message, options) do
    case Segmentation.plan(message.encoded_short_message, message.coding, options) do
      {:error, {:too_many_segments, _actual, _maximum}} -> {:error, :message_too_long}
      other -> other
    end
  end

  defp allocate_reference(_message, _message_id, %{reference_allocator: allocator})
       when is_function(allocator, 0) do
    case allocator.() do
      {:ok, reference} when reference in 1..255 -> {:ok, reference, nil}
      {:error, :exhausted} -> {:error, :concat_reference_exhausted}
      _other -> {:error, :concat_reference_unavailable}
    end
  rescue
    _error -> {:error, :concat_reference_unavailable}
  catch
    :exit, _reason -> {:error, :concat_reference_unavailable}
    :throw, _value -> {:error, :concat_reference_unavailable}
  end

  defp allocate_reference(message, message_id, opts) do
    store = Map.get(opts, :concat_reference)

    allocate_opts =
      [
        owner_id: lease_owner_id(message_id),
        ttl_ms: Map.get(opts, :concat_reference_ttl_ms, ConcatReference.default_ttl_ms())
      ]
      |> maybe_put_kw(:clock, Map.get(opts, :concat_reference_clock))

    case ConcatReference.allocate(store, message.to, allocate_opts) do
      {:ok, %Lease{reference: reference} = lease} -> {:ok, reference, lease}
      {:error, :exhausted} -> {:error, :concat_reference_exhausted}
      _other -> {:error, :concat_reference_unavailable}
    end
  end

  @doc false
  def release_reference(%{multipart: %{lease: %Lease{} = lease}}, opts),
    do: release_lease(lease, opts)

  def release_reference(_message, _opts), do: :ok

  defp release_lease(%Lease{} = lease, opts) do
    ConcatReference.release(Map.get(opts, :concat_reference), lease)
  end

  defp release_lease(_lease, _opts), do: :ok

  defp lease_owner_id(message_id) do
    "#{message_id}:#{Base.url_encode64(:crypto.strong_rand_bytes(8), padding: false)}"
  end

  defp maybe_put_kw(keyword, _key, nil), do: keyword
  defp maybe_put_kw(keyword, key, value), do: Keyword.put(keyword, key, value)

  defp ttl_ms(message, opts),
    do: Map.get_lazy(opts, :ttl_ms, fn -> validity_s(message, opts) * 1_000 end)

  defp validity_s(%{connector_id: connector_id}, opts) do
    opts
    |> Map.get(:submit_validity, %{})
    |> Map.get(connector_id, ConnectorConfig.default_submit_validity_s())
  end

  defp segment_count(%{multipart: %{plan: %{count: count}}}), do: count
  defp segment_count(_message), do: 1

  defp child_envelopes(message, opts, %{plan: %{segments: segments}}) do
    now = DateTime.utc_now()
    ttl_ms = ttl_ms(message, opts)

    Enum.reduce_while(segments, {:ok, []}, fn segment, {:ok, envelopes} ->
      case child_envelope(message, opts, now, ttl_ms, segment) do
        {:ok, envelope} -> {:cont, {:ok, [envelope | envelopes]}}
        error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, envelopes} -> {:ok, Enum.reverse(envelopes)}
      error -> error
    end
  end

  defp child_envelope(message, opts, now, ttl_ms, segment) do
    case segment_submit_sm(message, segment, opts) do
      {:ok, submit_sm} ->
        Envelope.new(%{
          gateway_id: "#{message.message_id}:#{segment.index}",
          connector_id: message.connector_id,
          attempt: 1,
          max_attempts: Map.get(opts, :max_attempts, @default_max_attempts),
          enqueued_at: DateTime.to_iso8601(now),
          expires_at: DateTime.to_iso8601(DateTime.add(now, ttl_ms, :millisecond)),
          submit_sm: submit_sm,
          segment: %{
            message_id: message.message_id,
            index: segment.index,
            count: segment.count
          }
        })

      error ->
        error
    end
  end

  defp segment_submit_sm(message, segment, opts) do
    submit = %{
      source_addr: message.from,
      destination_addr: message.to,
      short_message: segment.short_message,
      data_coding: message.coding,
      esm_class: segment.esm_class
    }

    submit =
      if request_receipt?(opts), do: Map.put(submit, :registered_delivery, 1), else: submit

    case sar_optional_parameters(segment) do
      {:ok, <<>>} ->
        {:ok, submit}

      {:ok, optional_parameters} ->
        {:ok, Map.put(submit, :optional_parameters, optional_parameters)}

      error ->
        error
    end
  end

  defp sar_optional_parameters(%{sar_msg_ref_num: reference} = segment) do
    Tlv.encode(
      sar_msg_ref_num: reference,
      sar_total_segments: segment.sar_total_segments,
      sar_segment_seqnum: segment.sar_segment_seqnum
    )
  end

  defp sar_optional_parameters(_segment), do: {:ok, <<>>}

  defp request_receipt?(%{dlr_request: %DlrRequest{request_receipt: true}}), do: true
  defp request_receipt?(_opts), do: false

  @doc false
  def register_dlr(message, opts) do
    case Map.get(opts, :dlr_request) do
      %DlrRequest{register_callback: true} = request ->
        persist_dlr(message, request, opts)

      _other ->
        :ok
    end
  end

  defp persist_dlr(message, request, opts) do
    case Map.get(opts, :dlr_store) do
      nil ->
        {:error, :dlr_unavailable}

      store ->
        config = dlr_config(opts)
        windows = DlrConfig.windows(config, message.connector_id)

        DlrMap.register(
          store,
          %{
            gateway_id: message.message_id,
            connector_id: message.connector_id,
            correlation_group: DlrConfig.correlation_group(config, message.connector_id),
            url: request.url,
            level: request.level,
            method: request.method,
            total_segments: segment_count(message),
            deadline_s: windows.deadline_s,
            closed_retention_s: windows.closed_retention_s,
            expiry_s: DlrConfig.open_ttl_s(config, message.connector_id),
            hold_s: validity_s(message, opts)
          },
          Map.get(opts, :dlr_clock, {__MODULE__, :system})
        )
    end
  end

  @doc false
  def delete_dlr(message, opts) do
    case {Map.get(opts, :dlr_request), Map.get(opts, :dlr_store)} do
      {%DlrRequest{register_callback: true}, store} when not is_nil(store) ->
        DlrMap.delete_request(store, message.message_id)

      _other ->
        :ok
    end
  end

  defp dlr_config(opts), do: Map.get(opts, :dlr_config) || DlrConfig.new()

  def now_ms(:system), do: System.system_time(:millisecond)

  defp reject_unknown(input) do
    keys = MapSet.new(Map.keys(input))

    if MapSet.subset?(keys, @allowed_keys) do
      :ok
    else
      {:error, :unknown_field}
    end
  end

  defp require_binary(input, key, reason) do
    case Map.get(input, key) do
      value when is_binary(value) and value != "" -> {:ok, value}
      _missing -> {:error, reason}
    end
  end

  defp resolve_content(input) do
    content = Map.get(input, :content)
    hex = Map.get(input, :hex_content)

    cond do
      filled?(content) and filled?(hex) -> {:error, :ambiguous_content}
      filled?(content) -> {:ok, content}
      filled?(hex) -> decode_hex(hex)
      true -> {:error, :missing_content}
    end
  end

  defp filled?(value) when is_binary(value) and value != "", do: true
  defp filled?(_value), do: false

  defp decode_hex(hex) do
    case Base.decode16(hex, case: :mixed) do
      {:ok, binary} -> {:ok, binary}
      :error -> {:error, :malformed_hex}
    end
  end

  defp resolve_coding(input) do
    case Map.get(input, :coding, 0) do
      coding when coding in @allowed_coding -> {:ok, coding}
      _invalid -> {:error, :invalid_coding}
    end
  end

  defp encoded_short_message(input, content, coding) do
    wire_bytes(input, content, coding)
  end

  defp wire_bytes(input, content, coding) do
    if filled?(Map.get(input, :hex_content)) do
      case Coding.decode_short_message(coding, content) do
        {:ok, _decoded} -> {:ok, content}
        :error -> {:error, :invalid_content}
      end
    else
      case Coding.encode_short_message(coding, content) do
        {:ok, encoded} -> {:ok, encoded}
        :error -> {:error, :invalid_content}
      end
    end
  end

  defp fetch_user(%{users: users}, uid) do
    case Map.fetch(users, uid) do
      {:ok, user} -> {:ok, user}
      :error -> {:error, :unknown_user}
    end
  end

  defp fetch_group(_snapshot, nil), do: {:ok, nil}

  defp fetch_group(%{groups: groups}, gid) do
    case Map.fetch(groups, gid) do
      {:ok, group} -> {:ok, group}
      :error -> {:error, :unknown_group}
    end
  end

  defp fetch_route(snapshot, routable) do
    case RouteTable.winning_route(snapshot.routes, routable) do
      nil -> {:error, :no_route}
      route -> {:ok, route}
    end
  end

  @doc false
  def message_id(%{id_fun: fun}) when is_function(fun, 0), do: fun.()

  def message_id(_opts) do
    Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
  end
end
