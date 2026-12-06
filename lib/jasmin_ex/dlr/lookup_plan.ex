defmodule JasminEx.Dlr.LookupPlan do
  @moduledoc false

  require Logger

  alias JasminEx.Dlr.{Aggregate, ClosedRecord, Event, Telemetry}
  alias JasminEx.Dlr.Map, as: DlrMap
  alias JasminEx.StateStore

  @phases [:planned, :forwarded, :complete]
  @default_closed_retention_s 3_600

  @spec key(binary()) :: binary()
  def key(event_id) when is_binary(event_id) do
    <<"DLR", 1, "plan", byte_size(event_id)::32, event_id::binary>>
  end

  @spec process(binary(), map(), keyword()) :: :ok | :retry | :terminal
  def process(payload, _meta, context) when is_binary(payload) do
    case Event.decode(payload) do
      {:ok, event} -> process_event(event, context)
      {:error, _reason} -> :terminal
    end
  end

  @spec process_event(map(), keyword()) :: :ok | :retry | :terminal
  def process_event(event, context) when is_map(event) and is_list(context) do
    case fetch(store(context), event.event_id, clock(context)) do
      {:ok, plan} -> execute(plan, context)
      :missing -> dispatch_missing(event, context)
      {:error, :expired} -> :terminal
      {:error, {:malformed_plan, _reason}} -> :terminal
      {:error, _reason} -> :retry
    end
  end

  defp dispatch_missing(event, context) do
    case resolve_gateway_event(event, context) do
      {:ok, gateway_id, scoped_event} -> create_and_execute(gateway_id, scoped_event, context)
      {:retry, _reason} -> :retry
      {:terminal, _reason} -> :terminal
    end
  end

  @doc """
  Processes a DLR event behind a gateway-id boundary so future lookup
  partitioning can route directly by message id without changing aggregation.
  """
  @spec process_for_gateway(binary(), map(), keyword()) :: :ok | :retry | :terminal
  def process_for_gateway(gateway_id, event, context)
      when is_binary(gateway_id) and is_map(event) and is_list(context) do
    store = store(context)
    clock = clock(context)

    case fetch(store, event.event_id, clock) do
      {:ok, plan} -> execute(plan, context)
      :missing -> create_and_execute(gateway_id, event, context)
      {:error, :expired} -> :terminal
      {:error, {:malformed_plan, _reason}} -> :terminal
      {:error, _reason} -> :retry
    end
  end

  @spec persist(StateStore.store(), map(), {module(), term()}) ::
          :ok | {:error | :ambiguous, term()}
  def persist(store, plan, clock) do
    with {:ok, payload} <- encode(plan) do
      StateStore.put(store, key(plan.event_id), payload, ttl(plan, now_ms(clock)))
    end
  end

  @spec fetch(StateStore.store(), binary(), {module(), term()}) ::
          {:ok, map()} | :missing | {:error, term()}
  def fetch(store, event_id, clock) do
    case StateStore.fetch(store, key(event_id)) do
      :missing -> :missing
      {:error, _reason} = error -> error
      {:ok, payload} -> decode_fresh(payload, now_ms(clock))
    end
  end

  @spec encode(map()) :: {:ok, binary()} | {:error, :invalid_plan}
  def encode(plan) when is_map(plan) do
    with :ok <- validate(plan) do
      payload =
        %{
          "version" => 1,
          "event_id" => plan.event_id,
          "phase" => Atom.to_string(plan.phase),
          "expires_at_ms" => plan.expires_at_ms,
          "job" => encode_job(plan.job),
          "reverse" => encode_reverse(plan.reverse),
          "cleanup" => encode_cleanup(plan.cleanup)
        }
        |> maybe_encode_extra_jobs(Map.get(plan, :extra_jobs))
        |> maybe_encode_closure(Map.get(plan, :closure))

      {:ok, payload |> :json.encode() |> IO.iodata_to_binary()}
    end
  rescue
    _error -> {:error, :invalid_plan}
  end

  def encode(_plan), do: {:error, :invalid_plan}

  @spec decode(binary()) :: {:ok, map()} | {:error, atom()}
  def decode(payload) when is_binary(payload) do
    case :json.decode(payload) do
      %{"version" => 1} = map -> decode_v1(map)
      %{"version" => _version} -> {:error, :unsupported_version}
      _other -> {:error, :invalid_plan}
    end
  rescue
    _error -> {:error, :invalid_plan}
  end

  defp resolve_gateway_event(%{kind: kind, gateway_id: gateway_id} = event, _context)
       when kind in [:submit_sm_resp, :submit_outcome] and is_binary(gateway_id) do
    {:ok, gateway_id, event}
  end

  defp resolve_gateway_event(%{kind: :deliver_sm} = event, context) do
    with :ok <- fresh_event(event, now_ms(clock(context))),
         {:ok, record} <- fetch_reverse_for_receipt(event, context),
         :ok <- match_receipt_group(event, record) do
      scoped =
        event
        |> Map.put(:reverse_record, record)
        |> Map.put(:segment_index, Map.get(record, :segment_index, 1))

      {:ok, record.gateway_id, scoped}
    end
  end

  defp resolve_gateway_event(_event, _context), do: {:terminal, :unknown_event}

  defp fetch_reverse_for_receipt(event, context) do
    case DlrMap.fetch_reverse(
           store(context),
           event.correlation_group,
           event.raw_smsc_id,
           clock(context)
         ) do
      {:ok, record} -> {:ok, record}
      :missing -> {:retry, :reverse_map_missing}
      {:error, {:malformed_map, _reason} = reason} -> {:terminal, reason}
      {:error, reason} -> {:retry, {:store, reason}}
    end
  end

  defp match_receipt_group(event, record) do
    if event.correlation_group == record.correlation_group,
      do: :ok,
      else: {:terminal, :connector_mismatch}
  end

  defp create_and_execute(gateway_id, event, context) do
    case build(gateway_id, event, context) do
      {:handled, result} ->
        result

      {:ok, plan, next_aggregate} ->
        persist_and_execute(plan, next_aggregate, context)

      other ->
        classify_plan_error(other)
    end
  end

  defp persist_and_execute(plan, next_aggregate, context) do
    with :ok <- persist(store(context), plan, clock(context)),
         :ok <- persist_aggregate(next_aggregate, context) do
      execute(plan, context)
    else
      other -> classify_plan_error(other)
    end
  end

  defp classify_plan_error({:retry, _reason}), do: :retry
  defp classify_plan_error({:terminal, _reason}), do: :terminal
  defp classify_plan_error({:error, {:malformed_plan, _reason}}), do: :terminal
  defp classify_plan_error({:error, {:malformed_aggregate, _reason}}), do: :terminal
  defp classify_plan_error({:error, {:malformed_closed_record, _reason}}), do: :terminal
  defp classify_plan_error({:error, _reason}), do: :retry
  defp classify_plan_error({:ambiguous, _reason}), do: :retry

  defp build(gateway_id, %{kind: kind} = event, context)
       when kind in [:submit_sm_resp, :submit_outcome] do
    now = now_ms(clock(context))

    with :ok <- fresh_event(event, now),
         {:ok, request} <- fetch_request_or_recover_submit(gateway_id, context),
         :ok <- match_submit(gateway_id, event, request),
         {:ok, aggregate} <- load_aggregate(gateway_id, request, now, context) do
      plan_submit(event, request, aggregate, now, context)
    end
  end

  defp build(gateway_id, %{kind: :deliver_sm} = event, context) do
    now = now_ms(clock(context))

    with :ok <- fresh_event(event, now),
         :open <- check_closed_delivery(gateway_id, event, context),
         {:ok, request} <- fetch_request_for_receipt(gateway_id, context),
         :ok <- match_receipt_group(event, request),
         :ok <- receipt_requested(request),
         {:ok, aggregate} <- load_aggregate(gateway_id, request, now, context) do
      plan_receipt(event, request, aggregate, now)
    end
  end

  defp build(_gateway_id, _event, _context), do: {:terminal, :unknown_event}

  defp check_closed_delivery(gateway_id, event, context) do
    case ClosedRecord.fetch(store(context), gateway_id, 2, clock(context)) do
      :missing ->
        :open

      {:ok, %ClosedRecord{pending_publish: true} = pending} ->
        {:handled, recover_pending_delivery(pending, event, context)}

      {:ok, %ClosedRecord{pending_publish: false}} ->
        report_late_receipt(event)
        {:handled, :ok}

      {:error, {:malformed_closed_record, _reason} = reason} ->
        {:terminal, reason}

      {:error, reason} ->
        {:retry, {:store, reason}}
    end
  end

  defp recover_pending_delivery(pending, event, context) do
    reverses = recovery_reverses(pending.gateway_id, event, context)

    with :ok <- publish(pending.job, context),
         :ok <- ClosedRecord.persist(store(context), ClosedRecord.shrink(pending), clock(context)),
         :ok <- expire_reverses(reverses, pending.expires_at_ms, context),
         :ok <- cleanup_if_no_open_stage(pending.gateway_id, context) do
      :ok
    else
      _other -> :retry
    end
  end

  defp recovery_reverses(gateway_id, event, context) do
    agg_reverses =
      case Aggregate.fetch(store(context), gateway_id, clock(context)) do
        {:ok, %Aggregate{} = agg} ->
          Enum.map(
            Aggregate.reverse_smsc_ids(agg),
            &%{group: agg.correlation_group, raw_smsc_id: &1, gateway_id: gateway_id}
          )

        _other ->
          []
      end

    event_reverse =
      case event do
        %{correlation_group: group, raw_smsc_id: id} when is_binary(group) and is_binary(id) ->
          [%{group: group, raw_smsc_id: id, gateway_id: gateway_id}]

        _other ->
          []
      end

    Enum.uniq(agg_reverses ++ event_reverse)
  end

  defp cleanup_if_no_open_stage(gateway_id, context) do
    case Aggregate.fetch(store(context), gateway_id, clock(context)) do
      {:ok, %Aggregate{} = agg} ->
        if Aggregate.all_closed?(agg), do: cleanup({:request, gateway_id}, context), else: :ok

      :missing ->
        cleanup({:request, gateway_id}, context)

      _other ->
        :retry
    end
  end

  defp fetch_request_or_recover_submit(gateway_id, context) do
    case fetch_request_for_submit(gateway_id, context) do
      {:terminal, :submit_map_missing} -> recover_closed_submit(gateway_id, context)
      other -> other
    end
  end

  defp recover_closed_submit(gateway_id, context) do
    case ClosedRecord.fetch(store(context), gateway_id, 1, clock(context)) do
      {:ok, %ClosedRecord{pending_publish: true} = pending} ->
        {:handled, recover_pending_stage(pending, context)}

      {:ok, %ClosedRecord{pending_publish: false}} ->
        {:handled, :ok}

      :missing ->
        {:terminal, :submit_map_missing}

      {:error, {:malformed_closed_record, _reason} = reason} ->
        {:terminal, reason}

      {:error, reason} ->
        {:retry, {:store, reason}}
    end
  end

  defp recover_pending_stage(pending, context) do
    with :ok <- publish(pending.job, context),
         :ok <- ClosedRecord.persist(store(context), ClosedRecord.shrink(pending), clock(context)) do
      :ok
    else
      _other -> :retry
    end
  end

  defp report_late_receipt(event) do
    Logger.info(
      "DLR late receipt ignored for closed delivery " <>
        "(connector=#{event.connector_id} group=#{event.correlation_group})"
    )

    Telemetry.emit([:late_receipt], %{count: 1}, %{
      connector_id: event.connector_id,
      reason_class: :late_receipt
    })
  end

  defp plan_submit(event, request, aggregate, now, context) do
    input = submit_input(event)

    with {:ok, reverse, input} <-
           resolve_submit_reverse(event, request, input, aggregate, context) do
      {agg1, acc_result} = Aggregate.record_submit(aggregate, input, now)
      {agg2, del_result} = Aggregate.evaluate_delivery(agg1, now)
      jobs = stage_jobs([acc_result, del_result], event, request)
      closure = closure_meta(jobs, request, agg2, now)
      build_stage_plan(event, request, jobs, reverse, agg2, closure)
    end
  end

  defp plan_receipt(event, request, aggregate, now) do
    {next_agg, del_result} = Aggregate.record_receipt(aggregate, receipt_input(event), now)
    jobs = stage_jobs([del_result], event, request)
    closure = closure_meta(jobs, request, next_agg, now)

    persist_agg? =
      del_result == :open or
        (del_result != :already_closed and not Aggregate.all_closed?(next_agg))

    cleanup =
      if del_result != :already_closed and Aggregate.all_closed?(next_agg),
        do: {:request, request.gateway_id},
        else: nil

    agg_to_persist = if persist_agg?, do: next_agg, else: nil

    {:ok, assemble_plan(event, jobs, nil, cleanup, closure), agg_to_persist}
  end

  defp closure_meta([], _request, _agg, _now), do: nil

  defp closure_meta(jobs, request, agg, now) do
    reverses =
      if Enum.any?(jobs, &(&1.level == 2)) do
        group = agg.correlation_group || request.correlation_group

        Enum.map(Aggregate.reverse_smsc_ids(agg), fn raw_smsc_id ->
          %{group: group, raw_smsc_id: raw_smsc_id, gateway_id: request.gateway_id}
        end)
      else
        []
      end

    %{
      closed_at_ms: now,
      closed_retention_s: Map.get(request, :closed_retention_s, @default_closed_retention_s),
      reverse_expiries: reverses
    }
  end

  defp resolve_submit_reverse(
         %{kind: :submit_sm_resp} = event,
         request,
         %{outcome: :accepted} = input,
         aggregate,
         context
       ) do
    if Aggregate.delivery_open?(aggregate) do
      reverse = build_reverse(event, request, input.segment_index)
      check_reverse_for_submit(reverse, input, context)
    else
      {:ok, nil, input}
    end
  end

  defp resolve_submit_reverse(_event, _request, input, _aggregate, _context),
    do: {:ok, nil, input}

  defp check_reverse_for_submit(reverse, input, context) do
    case DlrMap.check_reverse_collision(store(context), reverse, clock(context)) do
      :ok ->
        {:ok, reverse, input}

      {:error, :reverse_collision} ->
        _ = report_collision(reverse)
        {:ok, nil, %{input | uncorrelatable: true}}

      {:error, {:malformed_map, _reason} = reason} ->
        {:terminal, reason}

      {:error, reason} ->
        {:retry, {:store, reason}}
    end
  end

  defp build_stage_plan(event, request, jobs, reverse, next_agg, closure) do
    cleanup = if Aggregate.all_closed?(next_agg), do: {:request, request.gateway_id}, else: nil
    agg_to_persist = if cleanup == nil, do: next_agg, else: nil
    {:ok, assemble_plan(event, jobs, reverse, cleanup, closure), agg_to_persist}
  end

  defp assemble_plan(event, jobs, reverse, cleanup, closure) do
    {primary, extras} = split_jobs(jobs)

    %{
      version: 1,
      event_id: event.event_id,
      phase: :planned,
      expires_at_ms: event.deadline_ms,
      job: primary,
      reverse: reverse,
      cleanup: cleanup
    }
    |> maybe_put_extra_jobs(extras)
    |> maybe_put_closure(closure)
  end

  defp maybe_put_extra_jobs(plan, []), do: plan
  defp maybe_put_extra_jobs(plan, extras), do: Map.put(plan, :extra_jobs, extras)

  defp maybe_put_closure(plan, nil), do: plan
  defp maybe_put_closure(plan, closure), do: Map.put(plan, :closure, closure)

  defp split_jobs([]), do: {nil, []}
  defp split_jobs([single]), do: {single, []}
  defp split_jobs([first | rest]), do: {first, rest}

  defp stage_jobs(results, event, request) do
    closed =
      for {:closed, level, payload} <- results do
        {level, payload}
      end

    case closed do
      [] ->
        []

      [{_level, payload}] ->
        [build_job(event, request, payload, event.event_id)]

      many ->
        Enum.map(many, fn {level, payload} ->
          build_job(event, request, payload, "#{event.event_id}:l#{level}")
        end)
    end
  end

  defp receipt_input(event) do
    %{
      segment_index: Map.get(event, :segment_index, 1),
      raw_smsc_id: event.raw_smsc_id,
      status: event.status,
      err: Map.get(event, :err),
      sub: Map.get(event, :sub),
      dlvrd: Map.get(event, :dlvrd),
      subdate: Map.get(event, :subdate),
      donedate: Map.get(event, :donedate),
      text: Map.get(event, :text),
      received_at_ms: event.observed_at_ms
    }
  end

  defp fetch_request_for_receipt(gateway_id, context) do
    case DlrMap.fetch_request(store(context), gateway_id, clock(context)) do
      {:ok, %{level: level} = request} when level in [1, 2, 3] -> {:ok, request}
      {:ok, _invalid_level} -> {:terminal, {:malformed_map, :invalid_state}}
      :missing -> {:retry, :request_map_missing}
      {:error, {:malformed_map, _reason} = reason} -> {:terminal, reason}
      {:error, reason} -> {:retry, {:store, reason}}
    end
  end

  defp receipt_requested(%{level: 1}), do: {:terminal, :receipt_not_requested}
  defp receipt_requested(_request), do: :ok

  defp submit_input(%{kind: :submit_sm_resp} = event) do
    success? = event.status == "ESME_ROK" and is_binary(event.raw_smsc_id)

    %{
      segment_index: Map.get(event, :segment_index, 1),
      outcome: if(success?, do: :accepted, else: :failed),
      status: event.status,
      raw_smsc_id: if(success?, do: event.raw_smsc_id, else: nil),
      submit_proven: true,
      uncorrelatable: not success?,
      dispatched_at_ms: Map.get(event, :dispatched_at_ms)
    }
  end

  defp submit_input(%{kind: :submit_outcome} = event) do
    %{
      segment_index: Map.get(event, :segment_index, 1),
      outcome: event.outcome,
      status: nil,
      raw_smsc_id: nil,
      submit_proven: false,
      uncorrelatable: true,
      dispatched_at_ms: Map.get(event, :dispatched_at_ms)
    }
  end

  defp fetch_request_for_submit(gateway_id, context) do
    case DlrMap.fetch_request(store(context), gateway_id, clock(context)) do
      {:ok, %{level: level} = request} when level in [1, 2, 3] -> {:ok, request}
      {:ok, _invalid_level} -> {:terminal, {:malformed_map, :invalid_state}}
      :missing -> {:terminal, :submit_map_missing}
      {:error, {:malformed_map, _reason} = reason} -> {:terminal, reason}
      {:error, reason} -> {:retry, {:store, reason}}
    end
  end

  defp load_aggregate(gateway_id, request, now, context) do
    case Aggregate.fetch(store(context), gateway_id, clock(context)) do
      {:ok, aggregate} -> {:ok, aggregate}
      :missing -> {:ok, Aggregate.new(request, now)}
      {:error, {:malformed_aggregate, _reason} = reason} -> {:terminal, reason}
      {:error, reason} -> {:retry, {:store, reason}}
    end
  end

  defp match_submit(gateway_id, event, request) do
    if gateway_id == request.gateway_id and event.connector_id == request.connector_id,
      do: :ok,
      else: {:terminal, :connector_mismatch}
  end

  defp fresh_event(%{deadline_ms: deadline}, now) when deadline > now, do: :ok
  defp fresh_event(_event, _now), do: {:terminal, :expired}

  defp persist_aggregate(nil, _context), do: :ok

  defp persist_aggregate(aggregate, context),
    do: Aggregate.persist(store(context), aggregate, clock(context))

  defp build_job(event, request, payload, job_id) do
    %{
      job_id: job_id,
      event_id: event.event_id,
      gateway_id: request.gateway_id,
      url: request.url,
      level: payload["level"],
      created_at_ms: event.observed_at_ms,
      deadline_ms: event.deadline_ms,
      payload: payload
    }
  end

  defp build_reverse(event, request, segment_index) do
    %{
      connector_id: request.connector_id,
      correlation_group: request.correlation_group,
      raw_smsc_id: event.raw_smsc_id,
      gateway_id: request.gateway_id,
      segment_index: segment_index,
      expiry_s: request.expiry_s
    }
  end

  defp execute(%{phase: :complete}, _context), do: :ok

  defp execute(%{phase: :planned} = plan, context) do
    case apply_reverse(plan.reverse, context) do
      :ok -> publish_and_advance(plan, context)
      {:terminal, _reason} -> :terminal
      :retry -> :retry
    end
  end

  defp execute(%{phase: :forwarded} = plan, context) do
    with :ok <- cleanup(plan.cleanup, context),
         {:ok, _complete} <- mark(plan, :complete, context) do
      :ok
    else
      :retry -> :retry
    end
  end

  defp publish_and_advance(plan, context) do
    with :ok <- publish_and_shrink_jobs(plan, context),
         :ok <- expire_plan_reverses(plan, context),
         {:ok, forwarded} <- mark(plan, :forwarded, context) do
      execute(forwarded, context)
    else
      :retry -> :retry
    end
  end

  defp publish_and_shrink_jobs(plan, context) do
    jobs =
      [plan.job | Map.get(plan, :extra_jobs, [])]
      |> Enum.reject(&is_nil/1)

    {closed_at_ms, retention_s} = closure_timing(plan, context)

    Enum.reduce_while(jobs, :ok, fn job, :ok ->
      case publish_and_shrink_one(job, closed_at_ms, retention_s, context) do
        :ok -> {:cont, :ok}
        :retry -> {:halt, :retry}
      end
    end)
  end

  defp publish_and_shrink_one(job, closed_at_ms, retention_s, context) do
    case ClosedRecord.fetch(store(context), job.gateway_id, job.level, clock(context)) do
      {:ok, %ClosedRecord{pending_publish: false}} ->
        :ok

      {:ok, %ClosedRecord{pending_publish: true} = pending} ->
        confirm_and_shrink(pending, context)

      :missing ->
        pending = ClosedRecord.new_pending(job, closed_at_ms, retention_s)

        case ClosedRecord.persist(store(context), pending, clock(context)) do
          :ok -> confirm_and_shrink(pending, context)
          _other -> :retry
        end

      _other ->
        :retry
    end
  end

  defp confirm_and_shrink(pending, context) do
    with :ok <- publish(pending.job, context),
         :ok <- ClosedRecord.persist(store(context), ClosedRecord.shrink(pending), clock(context)) do
      :ok
    else
      _other -> :retry
    end
  end

  defp expire_plan_reverses(%{closure: %{reverse_expiries: [_ | _] = entries}} = plan, context) do
    {closed_at_ms, retention_s} = closure_timing(plan, context)
    expire_reverses(entries, closed_at_ms + retention_s * 1_000, context)
  end

  defp expire_plan_reverses(_plan, _context), do: :ok

  defp expire_reverses(entries, expires_at_ms, context) do
    Enum.reduce_while(entries, :ok, fn %{group: group, raw_smsc_id: id, gateway_id: gw}, :ok ->
      case DlrMap.expire_reverse(store(context), group, id, gw, expires_at_ms, clock(context)) do
        :ok -> {:cont, :ok}
        _other -> {:halt, :retry}
      end
    end)
  end

  defp closure_timing(
         %{closure: %{closed_at_ms: closed_at, closed_retention_s: retention}},
         _ctx
       ),
       do: {closed_at, retention}

  defp closure_timing(_plan, context), do: {now_ms(clock(context)), @default_closed_retention_s}

  defp apply_reverse(nil, _context), do: :ok

  defp apply_reverse(reverse, context) do
    case DlrMap.put_reverse(store(context), reverse, clock(context)) do
      :ok -> :ok
      {:error, {:malformed_map, _reason} = reason} -> {:terminal, reason}
      {:error, :reverse_collision} -> report_collision(reverse)
      _other -> :retry
    end
  end

  # The SMSC reused an id still held by an open message: the new message's
  # segment stays uncorrelatable rather than stealing the mapping.
  defp report_collision(reverse) do
    Logger.warning(
      "DLR reverse mapping collision: SMSC id reused while held by an open message " <>
        "(connector=#{reverse.connector_id} group=#{reverse.correlation_group})"
    )

    Telemetry.emit([:reverse_collision], %{count: 1}, %{
      connector_id: reverse.connector_id,
      reason_class: :reverse_collision
    })

    {:terminal, :reverse_collision}
  end

  defp publish(nil, _context), do: :ok

  defp publish(job, context) do
    case Keyword.fetch!(context, :publisher).(job) do
      :ok -> :ok
      _other -> :retry
    end
  end

  defp cleanup(nil, _context), do: :ok

  defp cleanup({:request, gateway_id}, context) do
    with req when req in [:deleted, :missing] <- DlrMap.delete_request(store(context), gateway_id),
         agg when agg in [:deleted, :missing] <- Aggregate.delete(store(context), gateway_id) do
      :ok
    else
      _other -> :retry
    end
  end

  defp mark(plan, phase, context) do
    updated = %{plan | phase: phase}

    case persist(store(context), updated, clock(context)) do
      :ok -> {:ok, updated}
      _other -> :retry
    end
  end

  defp validate(
         %{
           version: 1,
           event_id: event_id,
           phase: phase,
           expires_at_ms: expires_at_ms,
           job: job,
           reverse: reverse,
           cleanup: cleanup
         } = plan
       )
       when is_binary(event_id) and event_id != "" and phase in @phases and
              is_integer(expires_at_ms) do
    with :ok <- validate_job(job),
         :ok <- validate_extra_jobs(Map.get(plan, :extra_jobs)),
         :ok <- validate_reverse(reverse),
         do: validate_cleanup(cleanup)
  end

  defp validate(_plan), do: {:error, :invalid_plan}

  defp validate_extra_jobs(nil), do: :ok

  defp validate_extra_jobs(jobs) when is_list(jobs) do
    Enum.reduce_while(jobs, :ok, fn job, :ok ->
      case validate_job(job) do
        :ok when is_map(job) -> {:cont, :ok}
        _invalid -> {:halt, {:error, :invalid_plan}}
      end
    end)
  end

  defp validate_extra_jobs(_jobs), do: {:error, :invalid_plan}

  defp validate_job(nil), do: :ok

  defp validate_job(job) when is_map(job) do
    required = [
      :job_id,
      :event_id,
      :gateway_id,
      :url,
      :level,
      :created_at_ms,
      :deadline_ms,
      :payload
    ]

    if Enum.all?(required, &Map.has_key?(job, &1)) and job.level in [1, 2] and
         is_map(job.payload),
       do: :ok,
       else: {:error, :invalid_plan}
  end

  defp validate_job(_job), do: {:error, :invalid_plan}

  defp validate_reverse(nil), do: :ok

  defp validate_reverse(reverse) when is_map(reverse) do
    if Enum.all?(
         [:connector_id, :raw_smsc_id, :gateway_id, :expiry_s],
         &Map.has_key?(reverse, &1)
       ),
       do: :ok,
       else: {:error, :invalid_plan}
  end

  defp validate_reverse(_reverse), do: {:error, :invalid_plan}
  defp validate_cleanup(nil), do: :ok
  defp validate_cleanup({:request, id}) when is_binary(id) and id != "", do: :ok
  defp validate_cleanup(_cleanup), do: {:error, :invalid_plan}

  defp maybe_encode_extra_jobs(payload, nil), do: payload
  defp maybe_encode_extra_jobs(payload, []), do: payload

  defp maybe_encode_extra_jobs(payload, jobs) when is_list(jobs) do
    Map.put(payload, "extra_jobs", Enum.map(jobs, &encode_job/1))
  end

  defp maybe_encode_closure(payload, nil), do: payload

  defp maybe_encode_closure(payload, closure) when is_map(closure) do
    Map.put(payload, "closure", %{
      "closed_at_ms" => closure.closed_at_ms,
      "closed_retention_s" => closure.closed_retention_s,
      "reverse_expiries" =>
        Enum.map(closure.reverse_expiries, fn entry ->
          %{
            "group" => entry.group,
            "raw_smsc_id" => entry.raw_smsc_id,
            "gateway_id" => entry.gateway_id
          }
        end)
    })
  end

  defp encode_job(nil), do: :null

  defp encode_job(job) do
    %{
      "job_id" => job.job_id,
      "event_id" => job.event_id,
      "gateway_id" => job.gateway_id,
      "url" => job.url,
      "level" => job.level,
      "created_at_ms" => job.created_at_ms,
      "deadline_ms" => job.deadline_ms,
      "payload" => job.payload
    }
  end

  defp encode_reverse(nil), do: :null

  defp encode_reverse(reverse) do
    %{
      "connector_id" => reverse.connector_id,
      "correlation_group" => reverse.correlation_group,
      "raw_smsc_id" => reverse.raw_smsc_id,
      "gateway_id" => reverse.gateway_id,
      "segment_index" => Map.get(reverse, :segment_index, 1),
      "expiry_s" => reverse.expiry_s
    }
  end

  defp encode_cleanup(nil), do: :null
  defp encode_cleanup({:request, id}), do: %{"kind" => "request", "gateway_id" => id}

  defp decode_v1(map) do
    with {:ok, phase} <- decode_phase(map["phase"]),
         {:ok, job} <- decode_job(map["job"]),
         {:ok, extra_jobs} <- decode_extra_jobs(map["extra_jobs"]),
         {:ok, closure} <- decode_closure(map["closure"]),
         {:ok, reverse} <- decode_reverse(map["reverse"]),
         {:ok, cleanup} <- decode_cleanup(map["cleanup"]),
         event_id when is_binary(event_id) and event_id != "" <- map["event_id"],
         expires_at_ms when is_integer(expires_at_ms) <- map["expires_at_ms"] do
      plan =
        %{
          version: 1,
          event_id: event_id,
          phase: phase,
          expires_at_ms: expires_at_ms,
          job: job,
          reverse: reverse,
          cleanup: cleanup
        }
        |> maybe_put_extra_jobs(extra_jobs)
        |> maybe_put_closure(closure)

      with :ok <- validate(plan), do: {:ok, plan}
    else
      _other -> {:error, :invalid_plan}
    end
  end

  defp decode_closure(nil), do: {:ok, nil}

  defp decode_closure(%{
         "closed_at_ms" => closed_at_ms,
         "closed_retention_s" => retention_s,
         "reverse_expiries" => reverses
       })
       when is_integer(closed_at_ms) and is_integer(retention_s) and retention_s > 0 and
              is_list(reverses) do
    with {:ok, decoded_reverses} <- decode_reverse_expiries(reverses) do
      {:ok,
       %{
         closed_at_ms: closed_at_ms,
         closed_retention_s: retention_s,
         reverse_expiries: decoded_reverses
       }}
    end
  end

  defp decode_closure(_other), do: {:error, :invalid_plan}

  defp decode_reverse_expiries(list) do
    Enum.reduce_while(list, {:ok, []}, fn
      %{"group" => group, "raw_smsc_id" => id, "gateway_id" => gw}, {:ok, acc}
      when is_binary(group) and is_binary(id) and is_binary(gw) ->
        {:cont, {:ok, [%{group: group, raw_smsc_id: id, gateway_id: gw} | acc]}}

      _invalid, _acc ->
        {:halt, {:error, :invalid_plan}}
    end)
    |> case do
      {:ok, decoded} -> {:ok, Enum.reverse(decoded)}
      error -> error
    end
  end

  defp decode_extra_jobs(nil), do: {:ok, []}

  defp decode_extra_jobs(list) when is_list(list) do
    Enum.reduce_while(list, {:ok, []}, fn entry, {:ok, acc} ->
      case decode_job(entry) do
        {:ok, job} when is_map(job) -> {:cont, {:ok, [job | acc]}}
        _invalid -> {:halt, {:error, :invalid_plan}}
      end
    end)
    |> case do
      {:ok, jobs} -> {:ok, Enum.reverse(jobs)}
      error -> error
    end
  end

  defp decode_extra_jobs(_other), do: {:error, :invalid_plan}

  defp decode_phase("planned"), do: {:ok, :planned}
  defp decode_phase("forwarded"), do: {:ok, :forwarded}
  defp decode_phase("complete"), do: {:ok, :complete}
  defp decode_phase(_phase), do: {:error, :invalid_plan}

  defp decode_job(:null), do: {:ok, nil}

  defp decode_job(map) when is_map(map) do
    job = %{
      job_id: map["job_id"],
      event_id: map["event_id"],
      gateway_id: map["gateway_id"],
      url: map["url"],
      level: map["level"],
      created_at_ms: map["created_at_ms"],
      deadline_ms: map["deadline_ms"],
      payload: map["payload"]
    }

    with :ok <- validate_job(job), do: {:ok, job}
  end

  defp decode_job(_map), do: {:error, :invalid_plan}

  defp decode_reverse(:null), do: {:ok, nil}

  defp decode_reverse(map) when is_map(map) do
    reverse = %{
      connector_id: map["connector_id"],
      correlation_group: Map.get(map, "correlation_group", map["connector_id"]),
      raw_smsc_id: map["raw_smsc_id"],
      gateway_id: map["gateway_id"],
      segment_index: Map.get(map, "segment_index", 1),
      expiry_s: map["expiry_s"]
    }

    with :ok <- validate_reverse(reverse), do: {:ok, reverse}
  end

  defp decode_reverse(_map), do: {:error, :invalid_plan}

  defp decode_cleanup(:null), do: {:ok, nil}

  defp decode_cleanup(%{"kind" => "request", "gateway_id" => id})
       when is_binary(id) and id != "",
       do: {:ok, {:request, id}}

  defp decode_cleanup(_cleanup), do: {:error, :invalid_plan}

  defp decode_fresh(payload, now_ms) do
    case decode(payload) do
      {:ok, %{expires_at_ms: expires_at_ms}} when expires_at_ms <= now_ms -> {:error, :expired}
      {:ok, plan} -> {:ok, plan}
      {:error, reason} -> {:error, {:malformed_plan, reason}}
    end
  end

  defp store(context), do: Keyword.fetch!(context, :store)
  defp clock(context), do: Keyword.fetch!(context, :clock)
  defp now_ms({module, value}), do: module.now_ms(value)
  defp ttl(plan, now_ms), do: max(plan.expires_at_ms - now_ms, 1)
end
