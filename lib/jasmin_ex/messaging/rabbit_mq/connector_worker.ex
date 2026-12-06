defmodule JasminEx.Messaging.RabbitMQ.ConnectorWorker do
  @moduledoc false
  use GenServer

  alias JasminEx.Billing.Fingerprint
  alias JasminEx.Messaging.{Envelope, SettlementJournal, StateStoreJournal}
  alias JasminEx.Messaging.RabbitMQ.{Client, Connection, Telemetry}

  def start_link(opts),
    do: GenServer.start_link(__MODULE__, opts, name_opts(Keyword.get(opts, :name, __MODULE__)))

  def child_spec(opts), do: opts |> super() |> Map.put(:id, Keyword.get(opts, :id, __MODULE__))

  def inflight(server \\ __MODULE__), do: GenServer.call(server, :inflight)

  @impl true
  def init(opts) do
    {:ok,
     %{
       config: Keyword.fetch!(opts, :config),
       client: Keyword.get(opts, :client, JasminEx.Messaging.RabbitMQ.Client),
       connection: Keyword.get(opts, :connection),
       connection_server: Keyword.get(opts, :connection_server),
       connector_id: Keyword.fetch!(opts, :connector_id),
       store: Keyword.get(opts, :store),
       submit: Keyword.get(opts, :submit),
       republish: Keyword.get(opts, :republish),
       dlr_enabled: Keyword.get(opts, :dlr_enabled, false),
       dlr_publisher: Keyword.get(opts, :dlr_publisher),
       dlr_clock: Keyword.get(opts, :dlr_clock, {__MODULE__, :system}),
       dlr_outcome_ttl_ms: Keyword.get(opts, :dlr_outcome_ttl_ms),
       settle_segment: Keyword.get(opts, :settle_segment),
       bound: false,
       phase: :idle,
       channel: nil,
       mon: nil,
       consumer_tag: nil,
       inflight: nil
     }}
  end

  @impl true
  def handle_call(:inflight, _from, state), do: {:reply, state.inflight, state}

  @impl true
  def handle_info({:smpp_bound, id, _kind}, %{connector_id: id} = state),
    do: {:noreply, resume(%{state | bound: true})}

  def handle_info({:smpp_bind_lost, id, _reason}, %{connector_id: id} = state),
    do: {:noreply, teardown(%{state | bound: false})}

  def handle_info({:DOWN, ref, :process, _, _}, %{mon: ref} = state),
    do: {:noreply, recover_down(state)}

  def handle_info({:basic_deliver, _payload, meta} = delivery, %{inflight: nil} = state) do
    if meta[:redelivered] do
      Telemetry.emit([:redelivery], %{}, %{connector_id: state.connector_id, redelivered: true})
    end

    {:noreply, dispatch(%{state | inflight: delivery, phase: :pre_submit})}
  end

  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def terminate(_, state), do: state |> settle_before_close() |> close_if_open()

  defp consume(%{channel: ch} = state) when not is_nil(ch), do: state

  defp consume(state) do
    with {:ok, conn} <- resolve(state),
         {:ok, ch} <- state.client.open_channel(conn) do
      consume_opened(state, ch)
    else
      _ -> state
    end
  end

  defp consume_opened(state, ch) do
    with :ok <- state.client.qos(ch, prefetch_count: 1),
         {:ok, tag} <- state.client.consume(ch, queue(state), self(), no_ack: false) do
      Telemetry.emit([:channel, :up], %{}, %{role: :consumer, connector_id: state.connector_id})
      Telemetry.emit([:consumer, :started], %{}, %{connector_id: state.connector_id})
      %{state | channel: ch, mon: Process.monitor(ch.pid), consumer_tag: tag}
    else
      _ ->
        _ = state.client.close_channel(ch)
        state
    end
  end

  defp teardown(%{channel: nil} = state), do: state

  defp teardown(state) do
    state = settle_before_close(state)

    case state.inflight do
      nil -> close_if_open(state)
      _ -> state
    end
  end

  defp resume(%{phase: :pre_submit} = state) do
    state = dispatch(state)
    if is_nil(state.inflight), do: state |> close_if_open() |> consume(), else: state
  end

  defp resume(state), do: consume(state)

  defp settle_before_close(%{phase: :pre_submit} = state), do: state

  defp settle_before_close(%{inflight: {:basic_deliver, payload, meta}} = state) do
    case Envelope.decode(payload) do
      {:ok, envelope} -> recover_unclassified(state, envelope, meta)
      {:error, _} -> finish(state, :reject, meta)
    end
  end

  defp settle_before_close(state), do: settle_classified(state)

  defp recover_unclassified(state, envelope, meta) do
    case StateStoreJournal.read(state.store, envelope.gateway_id, envelope.attempt) do
      {:ok, record} ->
        case SettlementJournal.known_response(record) do
          {:ok, _known} ->
            state

          :none ->
            persist_unclassified(state, envelope, meta)
        end

      :missing ->
        persist_unclassified(state, envelope, meta)

      _other ->
        state
    end
  end

  defp persist_unclassified(state, envelope, meta) do
    case persist_dispatching(state, envelope) do
      :ok ->
        settle_quarantine(state, envelope, meta, evidence(envelope, :post_write, :bind_lost))

      _ ->
        state
    end
  end

  defp recover_down(state) do
    state = %{state | channel: nil, mon: nil, consumer_tag: nil, inflight: nil, phase: :idle}
    if state.bound, do: consume(state), else: state
  end

  defp close_if_open(%{channel: nil} = state), do: state

  defp close_if_open(%{client: client, channel: ch, mon: mon, consumer_tag: tag} = state) do
    if is_binary(tag) do
      Telemetry.emit([:consumer, :stopped], %{}, %{connector_id: state.connector_id})
      Telemetry.emit([:channel, :down], %{}, %{role: :consumer, connector_id: state.connector_id})
    end

    if is_reference(mon), do: Process.demonitor(mon, [:flush])
    if is_binary(tag), do: client.cancel(ch, tag)
    _ = client.close_channel(ch)
    %{state | channel: nil, mon: nil, consumer_tag: nil}
  end

  defp dispatch(%{inflight: {:basic_deliver, payload, meta}} = state) do
    case Envelope.decode(payload) do
      {:ok, envelope} -> dispatch_valid(state, envelope, meta)
      {:error, _reason} -> finish(state, :reject, meta)
    end
  end

  defp dispatch_valid(state, envelope, meta) do
    if dispatchable?(state) and segment_ready?(state, envelope) do
      case StateStoreJournal.read(state.store, envelope.gateway_id, envelope.attempt) do
        :missing -> submit_fresh(state, envelope, meta)
        {:ok, record} -> settle_or_replay(state, envelope, meta, record)
        _ -> state
      end
    else
      state
    end
  end

  defp submit_fresh(state, envelope, meta) do
    case persist_dispatching(state, envelope) do
      :ok ->
        classify(%{state | phase: :submit_attempted}, envelope, meta, state.submit.(envelope))

      _ ->
        state
    end
  end

  defp settle_or_replay(state, envelope, meta, record) do
    case {known_replay?(state, envelope), SettlementJournal.known_response(record)} do
      {true, {:ok, known}} -> replay_known(state, envelope, meta, known)
      _ -> settle_recorded(state, envelope, meta, record)
    end
  end

  defp known_replay?(_state, %{segment: segment}) when is_map(segment), do: true
  defp known_replay?(%{dlr_enabled: true}, _envelope), do: true
  defp known_replay?(_state, _envelope), do: false

  defp segment_ready?(_state, %{segment: nil}), do: true

  defp segment_ready?(%{settle_segment: fun}, %{segment: segment})
       when is_function(fun, 4) and is_map(segment),
       do: true

  defp segment_ready?(_state, _envelope), do: false

  defp settle_recorded(state, envelope, meta, record) do
    case SettlementJournal.redelivery_directive(record) do
      {:retry, evidence} ->
        settle_retry(state, envelope, meta, evidence_from(evidence, envelope))

      {:quarantine, evidence} ->
        settle_quarantine(state, envelope, meta, evidence_from(evidence, envelope))
    end
  end

  defp dispatchable?(%{store: {module, _}, submit: submit})
       when is_atom(module) and is_function(submit, 1),
       do: true

  defp dispatchable?(_state), do: false

  defp persist_dispatching(%{store: {module, _} = store, config: config} = state, envelope)
       when is_atom(module) do
    record =
      SettlementJournal.dispatching(envelope.gateway_id, envelope.attempt, observed_at_ms(state))

    StateStoreJournal.write(store, record, config.default_expiry_ms)
  end

  defp persist_dispatching(_state, _envelope), do: {:error, :unavailable}

  defp persist_known_response(state, envelope, attrs) do
    ttl = state.dlr_outcome_ttl_ms || SettlementJournal.outcome_retention_ms(7_200)

    with {:ok, record} <-
           StateStoreJournal.read(state.store, envelope.gateway_id, envelope.attempt),
         {:ok, recorded} <-
           SettlementJournal.record_known_response(
             record,
             known_attrs(state, envelope, attrs, record.dispatched_at_ms)
           ),
         :ok <- StateStoreJournal.write(state.store, recorded, ttl) do
      {:ok, recorded.known_response}
    end
  end

  defp known_attrs(state, envelope, attrs, dispatched_at_ms) do
    base = %{
      gateway_id: envelope.gateway_id,
      connector_id: envelope.connector_id,
      attempt: envelope.attempt,
      smsc_id: Map.get(attrs, :smsc_id),
      status: Map.fetch!(attrs, :status),
      observed_at_ms: observed_at_ms(state),
      dispatched_at_ms: dispatched_at_ms
    }

    case envelope.segment do
      %{bill_id: bill_id, index: index, count: count} ->
        Map.merge(base, %{message_id: bill_id, segment_index: index, total_segments: count})

      _single ->
        base
    end
  end

  defp checkpoint_and_publish(state, envelope, meta, attrs, decision) do
    with {:ok, known} <- persist_known_response(state, envelope, attrs),
         :ok <- publish_known(state, known) do
      finish(state, decision, meta, envelope)
    else
      _ -> state
    end
  end

  defp replay_known(state, envelope, meta, known) do
    decision = if known["status"] == "ESME_ROK", do: :ack, else: :reject

    with :ok <- maybe_settle_known(state, envelope, known),
         :ok <- maybe_publish_known(state, known) do
      finish(state, decision, meta, envelope)
    else
      _ -> state
    end
  end

  defp publish_known(%{dlr_publisher: fun}, known) when is_function(fun, 2) do
    payload = known |> :json.encode() |> IO.iodata_to_binary()
    fun.("dlr.submit_sm_resp", payload)
  end

  defp publish_known(_state, _known), do: {:error, :dlr_unavailable}

  defp maybe_publish_known(%{dlr_enabled: true} = state, known), do: publish_known(state, known)
  defp maybe_publish_known(_state, _known), do: :ok

  def now_ms(:system), do: System.system_time(:millisecond)

  defp observed_at_ms(%{dlr_clock: {module, context}}), do: module.now_ms(context)
  defp observed_at_ms(_state), do: now_ms(:system)

  defp classify(state, %{segment: segment} = envelope, meta, result) when is_map(segment) do
    classify_segment(state, envelope, meta, result)
  end

  defp classify(%{dlr_enabled: true} = state, envelope, meta, {:ok, id}) do
    checkpoint_and_publish(state, envelope, meta, %{smsc_id: id, status: :ESME_ROK}, :ack)
  end

  defp classify(
         %{dlr_enabled: true} = state,
         envelope,
         meta,
         {:error, {:submit_rejected, status}}
       ) do
    checkpoint_and_publish(state, envelope, meta, %{status: status}, :reject)
  end

  defp classify(state, envelope, meta, {:ok, _id}), do: finish(state, :ack, meta, envelope)

  defp classify(state, envelope, meta, {:error, {:submit_rejected, _reason}}),
    do: finish(state, :reject, meta, envelope)

  defp classify(state, envelope, meta, {:error, reason})
       when reason in [:disconnected, :unbinding],
       do: settle_retry(state, envelope, meta, evidence(envelope, :pre_write, reason))

  defp classify(state, envelope, meta, {:unknown, reason}),
    do: settle_quarantine(state, envelope, meta, evidence(envelope, :post_write, reason))

  defp classify(state, _envelope, _meta, _other), do: state

  defp classify_segment(state, envelope, meta, {:ok, id}) do
    checkpoint_segment(state, envelope, meta, %{smsc_id: id, status: :ESME_ROK}, :ack, :accepted)
  end

  defp classify_segment(state, envelope, meta, {:error, {:submit_rejected, status}}) do
    checkpoint_segment(state, envelope, meta, %{status: status}, :reject, :rejected)
  end

  defp classify_segment(state, envelope, meta, {:error, reason})
       when reason in [:disconnected, :unbinding] do
    settle_retry(state, envelope, meta, evidence(envelope, :pre_write, reason))
  end

  defp classify_segment(state, envelope, meta, {:unknown, reason}) do
    settle_quarantine(state, envelope, meta, evidence(envelope, :post_write, reason))
  end

  defp classify_segment(state, _envelope, _meta, _other), do: state

  defp checkpoint_segment(state, envelope, meta, attrs, decision, outcome) do
    with {:ok, known} <- persist_known_response(state, envelope, attrs),
         :ok <- apply_segment_settlement(state, envelope, outcome),
         :ok <- maybe_publish_known(state, known) do
      finish(state, decision, meta, envelope)
    else
      _ -> state
    end
  end

  defp settle_retry(state, envelope, meta, evidence) do
    if retryable?(envelope) do
      confirm_action(state, envelope, meta, :not_sent, evidence, &retry_envelope/2, false)
    else
      settle_quarantine(state, envelope, meta, evidence)
    end
  end

  defp settle_quarantine(state, envelope, meta, evidence) do
    journal_state = if evidence.stage == :pre_write, do: :not_sent, else: :sent
    confirm_action(state, envelope, meta, journal_state, evidence, &quarantine_action/2, true)
  end

  defp confirm_action(
         %{republish: republish} = state,
         envelope,
         meta,
         journal_state,
         evidence,
         fun,
         settle_after?
       )
       when is_function(republish, 1) do
    with {:ok, dispatched_at_ms} <- persist_outcome(state, envelope, journal_state, evidence),
         :ok <- maybe_settle_after(state, envelope, evidence, settle_after?),
         {:ok, action} <- fun.(envelope, evidence),
         :ok <- republish.(action),
         :ok <-
           maybe_publish_quarantine_dlr(
             state,
             envelope,
             evidence,
             dispatched_at_ms,
             settle_after?
           ) do
      emit_action(state, action, envelope)
      finish(state, :ack, meta, envelope)
    else
      _ -> state
    end
  end

  defp confirm_action(state, _envelope, _meta, _journal_state, _evidence, _fun, _settle_after?),
    do: state

  defp maybe_publish_quarantine_dlr(_state, _envelope, _evidence, _dispatched_at_ms, false),
    do: :ok

  defp maybe_publish_quarantine_dlr(
         %{dlr_enabled: true, dlr_publisher: fun} = state,
         envelope,
         evidence,
         dispatched_at_ms,
         true
       )
       when is_function(fun, 2) do
    outcome =
      case quarantine_outcome(envelope, evidence) do
        :rejected -> "failed"
        :uncertain -> "unresolved"
      end

    {gateway_id, segment_index, total_segments} = dlr_segment_identity(envelope)

    payload =
      %{
        "gateway_id" => gateway_id,
        "connector_id" => envelope.connector_id,
        "attempt" => envelope.attempt,
        "segment_index" => segment_index,
        "total_segments" => total_segments,
        "outcome" => outcome,
        "reason" => Atom.to_string(evidence.reason),
        "observed_at_ms" => observed_at_ms(state)
      }
      |> maybe_put_field("dispatched_at_ms", dispatched_at_ms)
      |> :json.encode()
      |> IO.iodata_to_binary()

    fun.("dlr.submit_outcome", payload)
  end

  defp maybe_publish_quarantine_dlr(
         %{dlr_enabled: true},
         _envelope,
         _evidence,
         _dispatched_at_ms,
         true
       ),
       do: {:error, :dlr_unavailable}

  defp maybe_publish_quarantine_dlr(_state, _envelope, _evidence, _dispatched_at_ms, true),
    do: :ok

  defp dlr_segment_identity(%{segment: %{bill_id: bill_id, index: index, count: count}}),
    do: {bill_id, index, count}

  defp dlr_segment_identity(%{gateway_id: gateway_id}), do: {gateway_id, 1, 1}

  defp maybe_put_field(map, _key, nil), do: map
  defp maybe_put_field(map, key, value), do: Map.put(map, key, value)

  defp maybe_settle_after(_state, _envelope, _evidence, false), do: :ok

  defp maybe_settle_after(state, envelope, evidence, true) do
    apply_segment_settlement(state, envelope, quarantine_outcome(envelope, evidence))
  end

  defp quarantine_outcome(envelope, evidence) do
    if evidence.stage == :pre_write and not retryable?(envelope) do
      :rejected
    else
      :uncertain
    end
  end

  defp maybe_settle_known(state, envelope, known) do
    apply_segment_settlement(state, envelope, known_outcome(known))
  end

  defp known_outcome(%{"status" => "ESME_ROK"}), do: :accepted
  defp known_outcome(_known), do: :rejected

  defp apply_segment_settlement(_state, %{segment: nil}, _outcome), do: :ok

  defp apply_segment_settlement(state, envelope, outcome) do
    with {:ok, fingerprint} <- fingerprint_from_segment(envelope.segment),
         {:ok, fun} <- settle_fun(state) do
      invoke_settle_fun(
        fun,
        envelope.segment.bill_id,
        fingerprint,
        envelope.segment.index,
        outcome
      )
    end
  end

  defp settle_fun(%{settle_segment: fun}) when is_function(fun, 4), do: {:ok, fun}
  defp settle_fun(_state), do: {:error, :missing_settlement}

  defp fingerprint_from_segment(%{
         fingerprint_version: 1,
         fingerprint_digest_base64: encoded
       })
       when is_binary(encoded) do
    case Base.decode64(encoded) do
      {:ok, digest} when byte_size(digest) == 32 ->
        if Base.encode64(digest) == encoded do
          {:ok, %Fingerprint{version: 1, digest: digest}}
        else
          {:error, :malformed_binding}
        end

      _ ->
        {:error, :malformed_binding}
    end
  end

  defp fingerprint_from_segment(_segment), do: {:error, :malformed_binding}

  defp invoke_settle_fun(fun, bill_id, fingerprint, index, outcome) do
    case fun.(bill_id, fingerprint, index, outcome) do
      {:ok, _value} -> :ok
      {:error, _reason} -> {:error, :settlement_failed}
      _other -> {:error, :malformed_result}
    end
  catch
    _kind, _reason -> {:error, :settlement_failed}
  end

  defp retry_envelope(envelope, _evidence) do
    with {:ok, next} <- increment(envelope), do: {:ok, {:retry, next}}
  end

  defp quarantine_action(envelope, evidence), do: {:ok, {:quarantine, envelope, evidence}}

  defp persist_outcome(%{store: store, config: config}, envelope, journal_state, evidence) do
    with {:ok, record} <- StateStoreJournal.read(store, envelope.gateway_id, envelope.attempt),
         {:ok, recorded} <- keep_or_record(record, {journal_state, evidence}),
         :ok <- StateStoreJournal.write(store, recorded, config.default_expiry_ms) do
      {:ok, record.dispatched_at_ms}
    end
  end

  defp keep_or_record(record, outcome) do
    case SettlementJournal.record_outcome(record, outcome) do
      {:ok, recorded} -> {:ok, recorded}
      {:error, :outcome_already_recorded} -> {:ok, record}
      other -> other
    end
  end

  defp increment(envelope), do: Envelope.retry(envelope)

  defp retryable?(envelope),
    do: envelope.attempt < envelope.max_attempts and not expired?(envelope)

  defp expired?(%{expires_at: expires_at}) do
    case DateTime.from_iso8601(expires_at) do
      {:ok, datetime, _offset} -> DateTime.compare(datetime, DateTime.utc_now()) != :gt
      _ -> true
    end
  end

  defp evidence(envelope, stage, reason) do
    evidence_from(%{stage: stage, reason: reason}, envelope)
  end

  defp evidence_from(evidence, envelope) when is_map(evidence) do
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

  @reasons %{
    "bind_lost" => :bind_lost,
    "disconnected" => :disconnected,
    "outcome_already_recorded" => :outcome_already_recorded,
    "response_timeout" => :response_timeout,
    "unbinding" => :unbinding,
    "uncertain" => :uncertain,
    "unresolved_dispatch" => :unresolved_dispatch
  }

  defp normalize_reason(reason) when is_atom(reason), do: reason
  defp normalize_reason(reason) when is_binary(reason), do: Map.get(@reasons, reason, :uncertain)
  defp normalize_reason(_reason), do: :uncertain

  defp emit_action(state, {:retry, _next}, envelope) do
    Telemetry.emit([:retry], %{}, %{
      connector_id: state.connector_id,
      gateway_id: envelope.gateway_id,
      attempt: envelope.attempt
    })
  end

  defp emit_action(state, {:quarantine, _envelope, _evidence}, envelope) do
    age_ms = Telemetry.age_ms(envelope)
    depth = observed_depth(state)
    ids = %{connector_id: state.connector_id, gateway_id: envelope.gateway_id}
    meta = Telemetry.quarantine_meta(state.config, depth, age_ms, ids)
    Telemetry.emit([:quarantine], %{depth: depth, age_ms: age_ms}, meta)
  end

  defp observed_depth(%{channel: nil}), do: 0

  defp observed_depth(state) do
    case state.client.declare_queue(
           state.channel,
           queue(state) <> ".quarantine",
           Client.queue_declare_opts()
         ) do
      {:ok, %{message_count: n}} when is_integer(n) -> n
      _ -> 0
    end
  end

  defp finish(state, decision, meta, envelope \\ nil) do
    extras = %{decision: decision, connector_id: state.connector_id}
    extras = if envelope, do: Map.put(extras, :gateway_id, envelope.gateway_id), else: extras
    Telemetry.emit([:settlement], %{}, extras)
    settle_classified(%{state | inflight: {:classified, decision, meta}})
  end

  defp settle_classified(%{inflight: {:classified, decision, meta}} = state) do
    case apply_settle(state, decision, meta) do
      :ok -> %{state | inflight: nil, phase: :idle}
      _ -> state
    end
  end

  defp settle_classified(state), do: state

  defp apply_settle(%{channel: nil}, _decision, _meta), do: {:error, :channel_closed}

  defp apply_settle(%{client: client, channel: ch}, :ack, %{delivery_tag: tag}),
    do: client.ack(ch, tag)

  defp apply_settle(%{client: client, channel: ch}, :reject, %{delivery_tag: tag}),
    do: client.reject(ch, tag, requeue: false)

  defp queue(state), do: state.config.queue_prefix <> "." <> state.connector_id

  defp resolve(%{connection: conn}) when not is_nil(conn), do: {:ok, conn}

  defp resolve(%{connection_server: server}) when not is_nil(server),
    do: Connection.get(server)

  defp resolve(_), do: {:error, :disconnected}

  defp name_opts(nil), do: []
  defp name_opts(name), do: [name: name]
end
