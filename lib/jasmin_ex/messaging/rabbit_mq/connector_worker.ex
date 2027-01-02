defmodule JasminEx.Messaging.RabbitMQ.ConnectorWorker do
  @moduledoc """
  Consumes a connector's work queue and submits one message at a time, with
  prefetch 1 on its own channel. A connector runs `submit_window` of them.

  For a new message the order is: drop other copies or settle against the journal
  record, check validity, wait for the limiter, create the record, submit. The
  record is created atomically, so of all workers and gateways only one sends a
  given segment and attempt.

  A `:dispatching` record without a known response may belong to a worker that is
  still waiting for the SMSC, for example after its channel closed and the broker
  handed the delivery over. Its reader waits for the response timeout plus a
  margin, counted from the dispatch, before deciding. It waits on a timer, so
  bind loss is still handled: the delivery then goes back to the broker.

  Waiting for a slot does not block the worker either: on a bind loss, a lost
  channel or a shutdown it gives up its place and the delivery goes back.

  A worker never depends on the next bind to make progress. While it is bound
  without a channel, or holds a delivery that a store or broker failure left
  unsettled, it tries again every `:recover_after_ms`. An SMSC answer is kept in
  memory until it is stored, so an outage does not turn it into an unknown
  outcome. Deliveries of a channel it no longer uses are ignored, because the
  broker hands them over again.

  A message past its validity is never sent. It is journaled as not sent and
  quarantined, and reported as failed with reason `VALIDITY_EXPIRED`.

  Throttling, a full SMSC queue and submits that were certainly not written are
  retried until the validity ends. A system error is retried while attempts
  remain. Every other rejection is final.
  """
  use GenServer

  alias JasminEx.Messaging.{Envelope, SettlementJournal}
  alias JasminEx.Messaging.RabbitMQ.{Client, Connection, Telemetry}
  alias JasminEx.Messaging.RabbitMQ.ConnectorWorker.{DlrEvent, Evidence, SubmitJournal}
  alias JasminEx.Smpp.SubmitLimiter

  @default_response_timeout_ms 5_000
  @default_settle_margin_ms 5_000
  @default_recover_after_ms 1_000

  def start_link(opts),
    do: GenServer.start_link(__MODULE__, opts, name_opts(Keyword.get(opts, :name, __MODULE__)))

  def child_spec(opts), do: opts |> super() |> Map.put(:id, Keyword.get(opts, :id, __MODULE__))

  def inflight(server \\ __MODULE__), do: GenServer.call(server, :inflight)

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)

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
       limiter: Keyword.get(opts, :limiter),
       response_window_ms:
         Keyword.get(opts, :response_timeout_ms, @default_response_timeout_ms) +
           Keyword.get(opts, :settle_margin_ms, @default_settle_margin_ms),
       recover_after_ms: Keyword.get(opts, :recover_after_ms, @default_recover_after_ms),
       recovery: nil,
       result: nil,
       slot: nil,
       timer: nil,
       waited: false,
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
    do: noreply(resume(%{state | bound: true}))

  def handle_info({:smpp_bind_lost, id, _reason}, %{connector_id: id} = state),
    do: noreply(teardown(%{state | bound: false}))

  def handle_info({:report_bound, forwarder}, %{bound: true} = state) do
    send(forwarder, {:bound_report, {:smpp_bound, state.connector_id, :reconnect}})
    {:noreply, state}
  end

  def handle_info({:timeout, timer, :response_window_passed}, %{timer: timer} = state) do
    noreply(dispatch(%{state | timer: nil, waited: true, phase: :pre_submit}))
  end

  def handle_info({:timeout, timer, :recover}, %{recovery: timer} = state),
    do: noreply(recover(%{state | recovery: nil}))

  def handle_info({:DOWN, ref, :process, _, _}, %{mon: ref} = state),
    do: noreply(recover_down(state))

  def handle_info({:basic_deliver, _payload, meta} = delivery, %{inflight: nil} = state) do
    if current_delivery?(state, meta) do
      emit_redelivery(state, meta)

      noreply(
        dispatch(%{state | inflight: delivery, phase: :pre_submit, waited: false, result: nil})
      )
    else
      noreply(state)
    end
  end

  def handle_info(message, %{slot: slot} = state) when not is_nil(slot) do
    case SubmitLimiter.answer(message, slot) do
      {:ok, granted} -> noreply(use_slot(%{state | slot: nil, phase: :pre_submit}, granted))
      :error -> noreply(%{state | slot: nil, phase: :pre_submit})
      :unrelated -> noreply(state)
    end
  end

  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def format_status(status) do
    Map.new(status, fn
      {:state, state} -> {:state, %{state | inflight: redact(state.inflight)}}
      {:message, message} -> {:message, redact(message)}
      {:log, events} -> {:log, Enum.map(events, &redact_event/1)}
      other -> other
    end)
  end

  @impl true
  def terminate(_, state), do: state |> settle_before_close() |> close_if_open()

  defp redact({:basic_deliver, _payload, meta}), do: {:basic_deliver, :redacted, meta}
  defp redact(other), do: other

  defp redact_event({:in, message}), do: {:in, redact(message)}
  defp redact_event({:in, message, from}), do: {:in, redact(message), from}
  defp redact_event(event), do: redact(event)

  defp noreply(state), do: {:noreply, arm_recovery(state)}

  defp arm_recovery(%{recovery: nil} = state) do
    if unsettled?(state) do
      %{state | recovery: :erlang.start_timer(state.recover_after_ms, self(), :recover)}
    else
      state
    end
  end

  defp arm_recovery(state), do: state

  defp unsettled?(%{inflight: nil} = state), do: state.bound and is_nil(state.channel)
  defp unsettled?(%{phase: phase}) when phase in [:awaiting_slot, :awaiting_response], do: false
  defp unsettled?(%{inflight: {:classified, _decision, _meta}}), do: true
  defp unsettled?(%{phase: :pre_submit, bound: bound}), do: bound
  defp unsettled?(%{result: result}), do: not is_nil(result)

  defp recover(%{inflight: nil} = state), do: follow_bind(state)

  defp recover(%{phase: phase} = state) when phase in [:awaiting_slot, :awaiting_response],
    do: state

  defp recover(%{inflight: {:classified, _decision, _meta}, channel: nil} = state),
    do: state |> forget() |> follow_bind()

  defp recover(%{inflight: {:classified, _decision, _meta}} = state),
    do: state |> settle_classified() |> follow_bind()

  defp recover(%{phase: :pre_submit, bound: true} = state), do: dispatch(state)
  defp recover(%{phase: :pre_submit} = state), do: state
  defp recover(%{result: nil} = state), do: state
  defp recover(state), do: state |> settle_result() |> follow_bind()

  defp follow_bind(%{inflight: nil, bound: true} = state), do: consume(state)
  defp follow_bind(%{inflight: nil} = state), do: close_if_open(state)
  defp follow_bind(state), do: state

  defp settle_result(%{inflight: {:basic_deliver, payload, meta}, result: result} = state) do
    {:ok, envelope} = Envelope.decode(payload)

    with {:ok, record} <-
           SubmitJournal.read(state.store, envelope),
         {:ok, known} <- SettlementJournal.known_response(record) do
      replay_known(state, envelope, meta, known)
    else
      _not_stored -> classify(state, envelope, meta, result)
    end
  end

  defp current_delivery?(%{channel: nil}, _meta), do: false

  defp current_delivery?(%{consumer_tag: current}, meta),
    do: Map.get(meta, :consumer_tag, current) == current

  defp emit_redelivery(state, meta) do
    if meta[:redelivered] do
      Telemetry.emit([:redelivery], %{}, %{connector_id: state.connector_id, redelivered: true})
    end
  end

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

  defp settle_before_close(%{phase: phase} = state)
       when phase in [:awaiting_slot, :awaiting_response],
       do: forget(state)

  defp settle_before_close(%{inflight: {:basic_deliver, _, _}, result: result} = state)
       when not is_nil(result),
       do: settle_result(state)

  defp settle_before_close(%{inflight: {:basic_deliver, payload, meta}} = state) do
    case Envelope.decode(payload) do
      {:ok, envelope} -> recover_unclassified(state, envelope, meta)
      {:error, _} -> finish(state, :reject, meta)
    end
  end

  defp settle_before_close(state), do: settle_classified(state)

  defp recover_unclassified(state, envelope, meta) do
    case SubmitJournal.read(state.store, envelope) do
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
    case create_record(state, dispatching_record(state, envelope)) do
      result when result in [:ok, :exists] ->
        settle_quarantine(state, envelope, meta, Evidence.new(envelope, :post_write, :bind_lost))

      _ ->
        state
    end
  end

  defp recover_down(state) do
    state = forget(%{state | channel: nil, mon: nil, consumer_tag: nil})
    if state.bound, do: consume(state), else: state
  end

  defp forget(state) do
    if state.timer, do: :erlang.cancel_timer(state.timer)
    if state.slot, do: SubmitLimiter.cancel(state.limiter, state.slot)
    %{state | inflight: nil, phase: :idle, timer: nil, result: nil, slot: nil}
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
    if dispatchable?(state) do
      case SubmitJournal.read(state.store, envelope) do
        :missing -> submit_fresh(state, envelope, meta)
        {:ok, record} -> settle_known(state, envelope, meta, record)
        _ -> state
      end
    else
      state
    end
  end

  defp submit_fresh(state, envelope, meta) do
    cond do
      expired?(envelope) ->
        expire(state, envelope, meta)

      is_nil(state.limiter) ->
        submit_once(state, envelope, meta)

      true ->
        slot = SubmitLimiter.request(state.limiter, expires_in_ms: remaining_ms(envelope))
        %{state | slot: slot, phase: :awaiting_slot}
    end
  end

  defp use_slot(%{inflight: {:basic_deliver, payload, meta}} = state, granted) do
    {:ok, envelope} = Envelope.decode(payload)

    case granted do
      :ok -> submit_once(state, envelope, meta)
      :expired -> expire(state, envelope, meta)
    end
  end

  defp submit_once(state, envelope, meta) do
    case create_record(state, dispatching_record(state, envelope)) do
      :ok ->
        result = state.submit.(envelope)
        classify(%{state | phase: :submit_attempted, result: result}, envelope, meta, result)

      :exists ->
        settle_existing(state, envelope, meta)

      _ ->
        state
    end
  end

  defp expire(state, envelope, meta) do
    evidence = Evidence.new(envelope, :pre_write, :validity_expired)
    record = dispatching_record(state, envelope)
    {:ok, record} = SettlementJournal.record_outcome(record, {:not_sent, evidence})

    case create_record(state, record) do
      :ok -> settle_quarantine(state, envelope, meta, evidence)
      :exists -> settle_existing(state, envelope, meta)
      _ -> state
    end
  end

  defp settle_existing(state, envelope, meta) do
    case SubmitJournal.read(state.store, envelope) do
      {:ok, record} -> settle_known(state, envelope, meta, record)
      _ -> state
    end
  end

  defp settle_known(state, envelope, meta, record) do
    if SettlementJournal.other_copy?(record, envelope.enqueued_at) do
      Telemetry.emit([:duplicate], %{}, %{
        connector_id: state.connector_id,
        gateway_id: envelope.gateway_id,
        attempt: envelope.attempt
      })

      finish(state, :ack, meta, envelope)
    else
      settle_or_replay(state, envelope, meta, record)
    end
  end

  defp settle_or_replay(state, envelope, meta, record) do
    case SettlementJournal.known_response(record) do
      {:ok, known} -> replay_known(state, envelope, meta, known)
      :none -> await_or_settle(state, envelope, meta, record)
    end
  end

  defp await_or_settle(state, envelope, meta, record) do
    case response_wait_ms(state, record) do
      0 ->
        settle_recorded(state, envelope, meta, record)

      delay_ms ->
        timer = :erlang.start_timer(delay_ms, self(), :response_window_passed)
        %{state | timer: timer, phase: :awaiting_response}
    end
  end

  defp response_wait_ms(%{waited: false} = state, %{state: :dispatching, dispatched_at_ms: at})
       when is_integer(at) do
    window = state.response_window_ms
    (at + window - observed_at_ms(state)) |> max(0) |> min(window)
  end

  defp response_wait_ms(_state, _record), do: 0

  defp settle_recorded(state, envelope, meta, record) do
    case SettlementJournal.redelivery_directive(record) do
      {:retry, evidence} ->
        settle_retry(state, envelope, meta, Evidence.restore(evidence, envelope))

      {:quarantine, evidence} ->
        settle_quarantine(state, envelope, meta, Evidence.restore(evidence, envelope))
    end
  end

  defp dispatchable?(%{store: {module, _}, submit: submit})
       when is_atom(module) and is_function(submit, 1),
       do: true

  defp dispatchable?(_state), do: false

  defp dispatching_record(state, envelope),
    do: SubmitJournal.dispatching(envelope, observed_at_ms(state))

  defp create_record(state, record),
    do: SubmitJournal.create(state.store, record, state.config.default_expiry_ms)

  defp record_response(state, envelope, attrs) do
    ttl_ms = state.dlr_outcome_ttl_ms || SettlementJournal.outcome_retention_ms(7_200)
    SubmitJournal.record_response(state.store, envelope, observed(state, attrs), ttl_ms)
  end

  defp observed(state, attrs), do: Map.put(attrs, :observed_at_ms, observed_at_ms(state))

  defp checkpoint_and_publish(state, envelope, meta, attrs, decision) do
    with {:ok, known} <- record_response(state, envelope, attrs),
         :ok <- publish_known(state, known) do
      finish(state, decision, meta, envelope)
    else
      _ -> state
    end
  end

  defp replay_known(state, envelope, meta, known) do
    decision = if known["status"] == "ESME_ROK", do: :ack, else: :reject

    case maybe_publish_known(state, known) do
      :ok -> finish(state, decision, meta, envelope)
      _ -> state
    end
  end

  defp publish_known(state, known), do: publish_dlr(state, DlrEvent.response(known))

  defp publish_dlr(%{dlr_publisher: fun}, {routing_key, payload}) when is_function(fun, 2),
    do: fun.(routing_key, payload)

  defp publish_dlr(_state, _event), do: {:error, :dlr_unavailable}

  defp maybe_publish_known(%{dlr_enabled: true} = state, known), do: publish_known(state, known)
  defp maybe_publish_known(_state, _known), do: :ok

  def now_ms(:system), do: System.system_time(:millisecond)

  defp observed_at_ms(%{dlr_clock: {module, context}}), do: module.now_ms(context)
  defp observed_at_ms(_state), do: now_ms(:system)

  defp classify(state, envelope, meta, {:error, {:submit_rejected, :ESME_RTHROTTLED}}) do
    if state.limiter, do: SubmitLimiter.throttled(state.limiter)
    settle_retry(state, envelope, meta, Evidence.new(envelope, :pre_write, :throttled))
  end

  defp classify(state, envelope, meta, {:error, {:submit_rejected, :ESME_RMSGQFUL}}),
    do: settle_retry(state, envelope, meta, Evidence.new(envelope, :pre_write, :queue_full))

  defp classify(
         state,
         %{attempt: attempt, max_attempts: max_attempts} = envelope,
         meta,
         {:error, {:submit_rejected, :ESME_RSYSERR}}
       )
       when attempt < max_attempts,
       do: settle_retry(state, envelope, meta, Evidence.new(envelope, :pre_write, :system_error))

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

  defp classify(state, envelope, meta, {:ok, id}),
    do: remember_and_finish(state, envelope, meta, %{smsc_id: id, status: :ESME_ROK}, :ack)

  defp classify(state, envelope, meta, {:error, {:submit_rejected, status}}),
    do: remember_and_finish(state, envelope, meta, %{status: status}, :reject)

  defp classify(state, envelope, meta, {:error, reason})
       when reason in [:disconnected, :unbinding],
       do: settle_retry(state, envelope, meta, Evidence.new(envelope, :pre_write, reason))

  defp classify(state, envelope, meta, {:unknown, reason}),
    do: settle_quarantine(state, envelope, meta, Evidence.new(envelope, :post_write, reason))

  defp classify(state, _envelope, _meta, _unsupported), do: %{state | result: nil}

  defp remember_and_finish(state, envelope, meta, attrs, decision) do
    ttl_ms = state.config.default_expiry_ms
    _ = SubmitJournal.remember_response(state.store, envelope, observed(state, attrs), ttl_ms)
    finish(state, decision, meta, envelope)
  end

  defp classify_segment(state, envelope, meta, {:ok, id}) do
    checkpoint_segment(state, envelope, meta, %{smsc_id: id, status: :ESME_ROK}, :ack)
  end

  defp classify_segment(state, envelope, meta, {:error, {:submit_rejected, status}}) do
    checkpoint_segment(state, envelope, meta, %{status: status}, :reject)
  end

  defp classify_segment(state, envelope, meta, {:error, reason})
       when reason in [:disconnected, :unbinding] do
    settle_retry(state, envelope, meta, Evidence.new(envelope, :pre_write, reason))
  end

  defp classify_segment(state, envelope, meta, {:unknown, reason}) do
    settle_quarantine(state, envelope, meta, Evidence.new(envelope, :post_write, reason))
  end

  defp classify_segment(state, _envelope, _meta, _unsupported), do: %{state | result: nil}

  defp checkpoint_segment(state, envelope, meta, attrs, decision) do
    with {:ok, known} <- record_response(state, envelope, attrs),
         :ok <- maybe_publish_known(state, known) do
      finish(state, decision, meta, envelope)
    else
      _ -> state
    end
  end

  defp settle_retry(state, envelope, meta, evidence) do
    cond do
      evidence.reason == :validity_expired or expired?(envelope) ->
        expired = %{evidence | reason: :validity_expired}
        settle_quarantine(state, envelope, meta, expired)

      evidence.reason == :system_error ->
        confirm_action(state, envelope, meta, :not_sent, evidence, &retry_envelope/2, false)

      true ->
        confirm_action(state, envelope, meta, :not_sent, evidence, &retry_for_free/2, false)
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
         final?
       )
       when is_function(republish, 1) do
    with {:ok, dispatched_at_ms} <- record_outcome(state, envelope, {journal_state, evidence}),
         {:ok, action} <- fun.(envelope, evidence),
         :ok <- republish.(action),
         :ok <- publish_outcome(state, envelope, evidence, dispatched_at_ms, final?) do
      emit_action(state, action, envelope)
      finish(state, :ack, meta, envelope)
    else
      _ -> state
    end
  end

  defp confirm_action(state, _envelope, _meta, _journal_state, _evidence, _fun, _final?),
    do: state

  defp publish_outcome(%{dlr_enabled: true} = state, envelope, evidence, dispatched_at_ms, true) do
    event = DlrEvent.outcome(envelope, evidence, observed_at_ms(state), dispatched_at_ms)
    publish_dlr(state, event)
  end

  defp publish_outcome(_state, _envelope, _evidence, _dispatched_at_ms, _final?), do: :ok

  defp retry_envelope(envelope, _evidence) do
    with {:ok, next} <- Envelope.retry(envelope), do: {:ok, {:retry, next}}
  end

  defp retry_for_free(envelope, _evidence) do
    with {:ok, next} <- Envelope.retry_keeping_attempts(envelope), do: {:ok, {:retry, next}}
  end

  defp quarantine_action(envelope, evidence), do: {:ok, {:quarantine, envelope, evidence}}

  defp record_outcome(state, envelope, outcome) do
    ttl_ms = state.config.default_expiry_ms
    SubmitJournal.record_outcome(state.store, envelope, outcome, ttl_ms)
  end

  defp expired?(envelope), do: remaining_ms(envelope) <= 0

  defp remaining_ms(%{expires_at: expires_at}) do
    case DateTime.from_iso8601(expires_at) do
      {:ok, datetime, _offset} -> DateTime.diff(datetime, DateTime.utc_now(), :millisecond)
      _ -> 0
    end
  end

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
  catch
    :exit, _reason -> 0
  end

  defp finish(state, decision, meta, envelope \\ nil) do
    extras = %{decision: decision, connector_id: state.connector_id}
    extras = if envelope, do: Map.put(extras, :gateway_id, envelope.gateway_id), else: extras
    Telemetry.emit([:settlement], %{}, extras)

    settle_classified(%{
      state
      | inflight: {:classified, decision, meta},
        phase: :submit_attempted
    })
  end

  defp settle_classified(%{inflight: {:classified, decision, meta}} = state) do
    case apply_settle(state, decision, meta) do
      :ok -> %{state | inflight: nil, phase: :idle, result: nil}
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
