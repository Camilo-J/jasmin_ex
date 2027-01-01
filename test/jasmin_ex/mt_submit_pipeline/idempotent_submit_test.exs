defmodule JasminEx.MtSubmitPipeline.IdempotentSubmitTest do
  use ExUnit.Case, async: true

  alias JasminEx.Dlr.Config, as: DlrConfig
  alias JasminEx.Dlr.LookupPlan
  alias JasminEx.Dlr.Map, as: DlrMap
  alias JasminEx.Dlr.Request, as: DlrRequest
  alias JasminEx.Messaging.SettlementJournal
  alias JasminEx.Messaging.StateStoreJournal
  alias JasminEx.MtSubmitPipeline
  alias JasminEx.MtSubmitPipeline.ConcatReference.Memory, as: ReferenceMemory
  alias JasminEx.MtSubmitPipeline.Idempotency.Memory
  alias JasminEx.Routing
  alias JasminEx.Routing.Config
  alias JasminEx.Routing.ConnectorRef
  alias JasminEx.Routing.Filter
  alias JasminEx.Routing.Router

  @moduletag :tmp_dir
  @t0 1_000_000
  @long String.duplicate("a", 400)

  defmodule Queue do
    def enqueue(agent, envelope) do
      Agent.get_and_update(agent, fn state ->
        {reply, replies} = List.pop_at(state.replies, 0, :ok)
        {reply, %{state | replies: replies, envelopes: state.envelopes ++ [envelope]}}
      end)
      |> then(&if is_function(&1, 0), do: &1.(), else: &1)
    end

    def start do
      {:ok, pid} = Agent.start_link(fn -> %{replies: [], envelopes: []} end)
      pid
    end

    def script(agent, replies), do: Agent.update(agent, &%{&1 | replies: replies, envelopes: []})
    def envelopes(agent), do: Agent.get(agent, & &1.envelopes)
    def ids(agent), do: Enum.map(envelopes(agent), & &1.gateway_id)
  end

  defmodule Store do
    def put(table, key, value, ttl_ms) do
      case :ets.lookup(table, :fail_put) do
        [{:fail_put, reply}] ->
          reply

        [] ->
          :ets.insert(table, {key, value, ttl_ms})
          :ok
      end
    end

    def fetch(table, key) do
      case :ets.lookup(table, :fail_fetch) do
        [{:fail_fetch, reply}] ->
          reply

        [] ->
          case :ets.lookup(table, key) do
            [{^key, value, _ttl_ms}] -> {:ok, value}
            [] -> :missing
          end
      end
    end

    def delete(table, key) do
      case :ets.take(table, key) do
        [_entry] -> :deleted
        [] -> :missing
      end
    end

    def start, do: {__MODULE__, :ets.new(:idempotent_submit_store, [:public])}
  end

  defmodule FaultyIdempotency do
    def claim(ctx, id, attrs), do: run(ctx, :claim, [id, attrs])

    def checkpoint(ctx, id, owner, cp, now, lease),
      do: run(ctx, :checkpoint, [id, owner, cp, now, lease])

    def accept(ctx, id, message_id), do: run(ctx, :accept, [id, message_id])
    def interrupt(ctx, id, owner), do: run(ctx, :interrupt, [id, owner])
    def release(ctx, id, owner), do: run(ctx, :release, [id, owner])

    defp run({inner, faults}, operation, args) do
      case Agent.get_and_update(faults, &Map.pop(&1, operation)) do
        nil -> apply(Memory, operation, [inner | args])
        :ambiguous -> apply(Memory, operation, [inner | args]) && {:error, :unavailable}
        {:after, fun} -> tap(apply(Memory, operation, [inner | args]), fn _ -> fun.() end)
        reply -> reply
      end
    end
  end

  setup %{tmp_dir: tmp_dir} do
    config = Config.new(snapshot_path: Path.join(tmp_dir, "routing.json"))
    router = start_supervised!({Router, name: nil, config: config})
    {:ok, group} = Routing.put_group(router, gid: "ops")

    {:ok, _user} =
      Routing.put_user(router, uid: "u1", username: "alice", secret: "s3cret", group: group)

    put_route(router, "c1", 10)

    {:ok, idempotency} = Memory.start_link()
    {:ok, faults} = Agent.start_link(fn -> %{} end)
    {:ok, references} = ReferenceMemory.start_link()
    {:ok, ids} = Agent.start_link(fn -> 0 end)
    {:ok, clock} = Agent.start_link(fn -> @t0 end)
    queue = Queue.start()
    store = Store.start()

    opts = %{
      router: router,
      queue: {Queue, queue},
      id_fun: fn -> "mid-#{Agent.get_and_update(ids, &{&1 + 1, &1 + 1})}" end,
      concat_reference: ReferenceMemory.store(references),
      idempotency: {FaultyIdempotency, {idempotency, faults}},
      idempotency_key_digest: :crypto.hash(:sha256, "client-key"),
      idempotency_clock: fn -> Agent.get(clock, & &1) end,
      journal_store: store
    }

    %{opts: opts, queue: queue, faults: faults, clock: clock, router: router, store: store}
  end

  defp put_route(router, connector_id, order) do
    {:ok, connector} = ConnectorRef.new(connector_id)
    {:ok, destination} = Filter.Destination.new(address: "21200000")

    {:ok, _route} =
      Routing.put_route(router,
        kind: :static,
        order: order,
        connector: connector,
        filters: [destination]
      )
  end

  defp input(content \\ "hello"),
    do: %{uid: "u1", to: "21200000", from: "1616", content: content, coding: 0}

  defp submit(ctx, content \\ "hello", extra \\ %{}),
    do: MtSubmitPipeline.submit(input(content), Map.merge(ctx.opts, extra))

  defp advance(ctx, ms), do: Agent.update(ctx.clock, &(&1 + ms))
  defp fault(ctx, operation, reply), do: Agent.update(ctx.faults, &Map.put(&1, operation, reply))

  defp journal(ctx, gateway_id) do
    record = SettlementJournal.dispatching(gateway_id, 1, @t0)
    :ok = StateStoreJournal.write(ctx.store, record, 7_200_000)
  end

  test "a new key queues once and a retry returns the same id", ctx do
    assert {:ok, "mid-1"} = submit(ctx)
    put_route(ctx.router, "c2", 20)
    assert {:ok, "mid-1"} = submit(ctx)
    assert Queue.ids(ctx.queue) == ["mid-1"]
  end

  test "the same bytes sent as text or hex are the same body", ctx do
    assert {:ok, "mid-1"} = submit(ctx)

    hex =
      input() |> Map.delete(:content) |> Map.put(:hex_content, Base.encode16("hello"))

    assert {:ok, "mid-1"} = MtSubmitPipeline.submit(hex, ctx.opts)
  end

  test "any change of the body or a DLR option is a reuse", ctx do
    dlr = fn params ->
      {:ok, request} = DlrRequest.normalize(params)

      %{
        dlr_request: request,
        dlr_store: ctx.store,
        dlr_config: DlrConfig.new(enabled: true)
      }
    end

    base = %{"dlr-url" => "http://example.com/a", "dlr-level" => "2"}
    assert {:ok, "mid-1"} = submit(ctx, "hello", dlr.(base))

    changes = [
      dlr.(%{base | "dlr-url" => "http://example.com/b"}),
      dlr.(%{base | "dlr-level" => "3"}),
      dlr.(Map.delete(base, "dlr-url")),
      dlr.(%{})
    ]

    for change <- changes do
      assert {:error, :idempotency_key_reused} = submit(ctx, "hello", change)
    end

    for field <- [%{to: "21200001"}, %{from: "1617"}, %{content: "bye"}, %{coding: 3}] do
      assert {:error, :idempotency_key_reused} =
               MtSubmitPipeline.submit(
                 Map.merge(input(), field),
                 Map.merge(ctx.opts, dlr.(base))
               )
    end

    assert Queue.ids(ctx.queue) == ["mid-1"]
  end

  test "invalid input does not claim the key", ctx do
    assert {:error, {:validate, :missing_content}} = submit(ctx, "")
    assert {:ok, "mid-1"} = submit(ctx)
  end

  test "certain failures release the key so a retry starts fresh", ctx do
    assert {:error, {:route, :no_route}} =
             MtSubmitPipeline.submit(%{input() | to: "999"}, ctx.opts)

    assert {:error, {:prepare, :concat_reference_unavailable}} =
             submit(ctx, @long, %{concat_reference: nil})

    Queue.script(ctx.queue, [{:error, :non_ok}])
    assert {:error, {:dispatch, :non_ok}} = submit(ctx)
    assert {:ok, id} = submit(ctx)
    assert Queue.ids(ctx.queue) == ["mid-3", id]
    assert id != "mid-3"
  end

  test "a DLR registration failure releases the key", ctx do
    {:ok, request} = DlrRequest.normalize(%{"dlr-url" => "http://example.com/a"})
    dlr = %{dlr_request: request, dlr_store: ctx.store, dlr_config: DlrConfig.new(enabled: true)}
    :ets.insert(elem(ctx.store, 1), {:fail_put, {:error, :unavailable}})
    assert {:error, {:dispatch, :unavailable}} = submit(ctx, "hello", dlr)
    assert Queue.envelopes(ctx.queue) == []

    :ets.delete(elem(ctx.store, 1), :fail_put)
    assert {:ok, "mid-2"} = submit(ctx, "hello", dlr)
  end

  test "a claim error publishes nothing and the retry works", ctx do
    fault(ctx, :claim, {:error, :unavailable})
    assert {:error, :idempotency_unavailable} = submit(ctx)
    assert Queue.envelopes(ctx.queue) == []
    assert {:ok, _id} = submit(ctx)
  end

  test "an ambiguous claim publishes nothing and the retry takes it over", ctx do
    fault(ctx, :claim, :ambiguous)
    assert {:error, :idempotency_unavailable} = submit(ctx)
    assert Queue.envelopes(ctx.queue) == []
    assert {:ok, "mid-1"} = submit(ctx)
    assert Queue.ids(ctx.queue) == ["mid-1"]
  end

  for reply <- [{:error, :unavailable}, :ambiguous] do
    test "a checkpoint answering #{inspect(reply)} publishes nothing", ctx do
      fault(ctx, :checkpoint, unquote(Macro.escape(reply)))
      assert {:error, :idempotency_unavailable} = submit(ctx)
      assert Queue.envelopes(ctx.queue) == []
      assert {:ok, "mid-" <> _} = submit(ctx)
      assert length(Queue.envelopes(ctx.queue)) == 1
    end
  end

  test "losing ownership at checkpoint publishes nothing", ctx do
    fault(ctx, :checkpoint, {:error, :not_owned})
    assert {:error, :idempotency_in_progress} = submit(ctx)
    assert Queue.envelopes(ctx.queue) == []
  end

  test "a running first request answers in progress", ctx do
    fault(ctx, :accept, {:error, :unavailable})
    assert {:ok, "mid-1"} = submit(ctx)
    assert {:error, :idempotency_in_progress} = submit(ctx)
  end

  test "accept failing after publish still succeeds and a late retry resumes", ctx do
    fault(ctx, :accept, {:error, :unavailable})
    assert {:ok, "mid-1"} = submit(ctx)
    journal(ctx, "mid-1")
    advance(ctx, 30_000)
    assert {:ok, "mid-1"} = submit(ctx)
    assert Queue.ids(ctx.queue) == ["mid-1"]
  end

  test "a single ambiguous publish is repeated with the same id and connector", ctx do
    Queue.script(ctx.queue, [{:ambiguous, :timeout}])
    assert {:error, {:dispatch, {:ambiguous, :timeout}}} = submit(ctx)
    put_route(ctx.router, "c2", 20)
    assert {:ok, "mid-1"} = submit(ctx)
    assert [first, second] = Queue.envelopes(ctx.queue)
    assert {first.gateway_id, first.connector_id} == {"mid-1", "c1"}
    assert {second.gateway_id, second.connector_id} == {"mid-1", "c1"}
    assert second.submit_sm == first.submit_sm
  end

  test "a nack while resuming keeps the record", ctx do
    Queue.script(ctx.queue, [{:ambiguous, :timeout}, {:error, :non_ok}])
    assert {:error, _} = submit(ctx)
    assert {:error, {:dispatch, :non_ok}} = submit(ctx)
    assert {:ok, "mid-1"} = submit(ctx)
    assert Queue.ids(ctx.queue) == ["mid-1", "mid-1", "mid-1"]
  end

  test "an interrupted multipart resumes with the same ids and reference", ctx do
    Queue.script(ctx.queue, [:ok, {:ambiguous, :timeout}])
    assert {:error, {:dispatch, :uncertain}} = submit(ctx, @long)
    [one, two] = Queue.envelopes(ctx.queue)
    journal(ctx, one.gateway_id)

    Queue.script(ctx.queue, [])
    put_route(ctx.router, "c2", 20)

    assert {:ok, "mid-1"} =
             submit(ctx, @long, %{concat: :sar, max_segments: 1, concat_reference: nil})

    assert Queue.ids(ctx.queue) == ["mid-1:2", "mid-1:3"]
    [resumed_two, resumed_three] = Queue.envelopes(ctx.queue)
    assert resumed_two.submit_sm == two.submit_sm
    assert resumed_two.connector_id == "c1"
    assert resumed_three.segment == %{message_id: "mid-1", index: 3, count: 3}
    assert <<5, 0, 3, reference, _::binary>> = one.submit_sm.short_message
    assert <<5, 0, 3, ^reference, _::binary>> = resumed_three.submit_sm.short_message
  end

  test "a journal read error while resuming publishes nothing", ctx do
    Queue.script(ctx.queue, [{:ambiguous, :timeout}])
    assert {:error, _} = submit(ctx)
    Queue.script(ctx.queue, [])
    :ets.insert(elem(ctx.store, 1), {:fail_fetch, {:error, :unavailable}})
    assert {:error, :idempotency_unavailable} = submit(ctx)
    assert Queue.envelopes(ctx.queue) == []
  end

  test "after the resume window nothing is published", ctx do
    Queue.script(ctx.queue, [{:ambiguous, :timeout}])
    assert {:error, _} = submit(ctx)
    Queue.script(ctx.queue, [])
    advance(ctx, 3_600_000)
    assert {:error, :idempotency_unresolved} = submit(ctx)
    assert Queue.envelopes(ctx.queue) == []
  end

  test "without a key the envelopes are identical and the store is never called", ctx do
    fault(ctx, :claim, {:error, :unavailable})
    plain = Map.drop(ctx.opts, [:idempotency_key_digest])

    assert {:ok, "mid-1"} = MtSubmitPipeline.submit(input(), plain)
    assert {:ok, "mid-2"} = MtSubmitPipeline.submit(input(), plain)
    [first, second] = Queue.envelopes(ctx.queue)
    assert first.submit_sm == second.submit_sm
    assert Agent.get(ctx.faults, &Map.has_key?(&1, :claim))
  end

  describe "DLR on resume" do
    setup ctx do
      {:ok, jobs} = Agent.start_link(fn -> [] end)

      lookup = [
        store: ctx.store,
        clock: {__MODULE__, :clock},
        publisher: fn job -> Agent.update(jobs, &(&1 ++ [job])) end
      ]

      dlr = fn level ->
        {:ok, request} =
          DlrRequest.normalize(%{"dlr-url" => "http://example.com/a", "dlr-level" => level})

        %{
          dlr_request: request,
          dlr_store: ctx.store,
          dlr_config: DlrConfig.new(enabled: true),
          dlr_clock: {__MODULE__, :clock}
        }
      end

      %{jobs: jobs, lookup: lookup, dlr: dlr}
    end

    test "a first copy already sent and closed gets no second callback", ctx do
      dlr = ctx.dlr.(1)
      Queue.script(ctx.queue, [{:ambiguous, :timeout}])
      assert {:error, _} = submit(ctx, "hello", dlr)

      journal(ctx, "mid-1")
      assert :ok = LookupPlan.process_event(submit_event("mid-1", 1, 1), ctx.lookup)
      assert length(Agent.get(ctx.jobs, & &1)) == 1

      Queue.script(ctx.queue, [])
      assert {:ok, "mid-1"} = submit(ctx, "hello", dlr)
      assert Queue.envelopes(ctx.queue) == []
      assert DlrMap.fetch_request(ctx.store, "mid-1", {__MODULE__, :clock}) == :missing

      assert :ok = LookupPlan.process_event(submit_event("mid-1", 1, 1), ctx.lookup)
      assert length(Agent.get(ctx.jobs, & &1)) == 1
    end

    test "a closed message is not registered again without a journal record", ctx do
      dlr = ctx.dlr.(1)
      Queue.script(ctx.queue, [{:ambiguous, :timeout}])
      assert {:error, _} = submit(ctx, "hello", dlr)
      assert :ok = LookupPlan.process_event(submit_event("mid-1", 1, 1), ctx.lookup)

      assert {:ok, "mid-1"} = submit(ctx, "hello", dlr)
      assert DlrMap.fetch_request(ctx.store, "mid-1", {__MODULE__, :clock}) == :missing
    end

    test "open state is not reset while the remaining segments are published", ctx do
      dlr = ctx.dlr.(2)
      Queue.script(ctx.queue, [:ok, {:ambiguous, :timeout}])
      assert {:error, _} = submit(ctx, @long, dlr)
      {:ok, before} = DlrMap.fetch_request(ctx.store, "mid-1", {__MODULE__, :clock})

      assert {:ok, "mid-1"} =
               submit(ctx, @long, %{dlr | dlr_clock: {__MODULE__, :later}})

      assert {:ok, ^before} =
               DlrMap.fetch_request(ctx.store, "mid-1", {__MODULE__, :clock})
    end

    test "a slow first request that is rejected keeps the registration of its successor", ctx do
      dlr = ctx.dlr.(1)
      test = self()

      slow = fn ->
        advance(ctx, 30_000)
        send(test, {:retry, submit(ctx, "hello", dlr)})
        {:error, :non_ok}
      end

      Queue.script(ctx.queue, [slow, :ok])
      assert {:error, {:dispatch, :non_ok}} = submit(ctx, "hello", dlr)
      assert_received {:retry, {:ok, "mid-1"}}
      assert {:ok, _} = DlrMap.fetch_request(ctx.store, "mid-1", {__MODULE__, :clock})
      assert {:ok, "mid-1"} = submit(ctx, "hello", dlr)
    end

    test "a missing registration is written before publishing", ctx do
      dlr = ctx.dlr.(1)
      Queue.script(ctx.queue, [{:ambiguous, :timeout}])
      assert {:error, _} = submit(ctx, "hello", dlr)
      :deleted = DlrMap.delete_request(ctx.store, "mid-1")

      assert {:ok, "mid-1"} = submit(ctx, "hello", dlr)
      assert {:ok, _} = DlrMap.fetch_request(ctx.store, "mid-1", {__MODULE__, :clock})
    end

    test "a slow first request stalled after checkpoint does not reopen a closed DLR", ctx do
      dlr = ctx.dlr.(1)
      test = self()

      fault(
        ctx,
        :checkpoint,
        {:after,
         fn ->
           advance(ctx, 30_000)
           send(test, {:retry, submit(ctx, "hello", dlr)})
           assert :ok = LookupPlan.process_event(submit_event("mid-1", 1, 1), ctx.lookup)
         end}
      )

      assert {:ok, "mid-1"} = submit(ctx, "hello", dlr)
      assert_received {:retry, {:ok, "mid-1"}}
      assert DlrMap.fetch_request(ctx.store, "mid-1", {__MODULE__, :clock}) == :missing
      assert length(Agent.get(ctx.jobs, & &1)) == 1
    end
  end

  def now_ms(:clock), do: @t0
  def now_ms(:later), do: @t0 + 60_000

  defp submit_event(gateway_id, index, total) do
    %{
      kind: :submit_sm_resp,
      event_id: "c1:#{gateway_id}:1:submit_sm_resp",
      gateway_id: gateway_id,
      connector_id: "c1",
      attempt: 1,
      segment_index: index,
      total_segments: total,
      status: "ESME_ROK",
      raw_smsc_id: "abc",
      observed_at_ms: @t0,
      deadline_ms: @t0 + 7_200_000
    }
  end
end
