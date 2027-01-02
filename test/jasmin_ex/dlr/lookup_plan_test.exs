defmodule JasminEx.Dlr.LookupPlanTest do
  use ExUnit.Case, async: true

  alias JasminEx.Dlr.{Aggregate, ClosedRecord, Event, LookupPlan, Worker}
  alias JasminEx.Dlr.Map, as: DlrMap

  defmodule Clock do
    def now_ms(value), do: value
  end

  defmodule Store do
    def put(agent, key, value, ttl) do
      Agent.update(agent, fn state ->
        state
        |> Map.update!(:events, &[{:put, key} | &1])
        |> put_in([:entries, key], {value, ttl})
      end)

      :ok
    end

    def fetch(agent, key) do
      Agent.get(agent, fn state ->
        case state.entries[key] do
          {value, _ttl} -> {:ok, value}
          nil -> :missing
        end
      end)
    end

    def delete(agent, key) do
      Agent.get_and_update(agent, fn state ->
        event = {:delete, key}

        if Map.has_key?(state.entries, key) do
          {:deleted,
           %{state | entries: Map.delete(state.entries, key), events: [event | state.events]}}
        else
          {:missing, %{state | events: [event | state.events]}}
        end
      end)
    end

    def events(agent), do: Agent.get(agent, &Enum.reverse(&1.events))
    def clear(agent), do: Agent.update(agent, &%{&1 | events: []})
  end

  test "versioned plan codec round-trips bounded actions and phase" do
    plan = plan_fixture()

    assert {:ok, encoded} = LookupPlan.encode(plan)
    assert {:ok, decoded} = LookupPlan.decode(encoded)
    assert decoded == plan
    assert {:error, :unsupported_version} = LookupPlan.decode(~s({"version":2}))
    assert {:error, :invalid_plan} = LookupPlan.decode(~s({"version":1,"phase":"wat"}))
  end

  test "persists the plan before reverse mutation and publish, then cleans up after confirm" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    :ok = DlrMap.register(store, request_fixture(%{level: 3}), clock)
    Store.clear(agent)

    publisher = fn job ->
      Agent.update(agent, &%{&1 | events: [{:publish, job.job_id} | &1.events]})
      :ok
    end

    assert :ok =
             LookupPlan.process_event(submit_event(),
               store: store,
               clock: clock,
               publisher: publisher
             )

    events = Store.events(agent)
    plan_key = LookupPlan.key("event-submit")
    agg_key = Aggregate.key("G1")
    reverse_key = DlrMap.reverse_key("c1", "AB12")
    closed_key = ClosedRecord.key("G1", 1)

    assert [
             {:put, ^plan_key},
             {:put, ^agg_key},
             {:put, ^reverse_key},
             {:put, ^closed_key},
             {:publish, "event-submit"},
             {:put, ^closed_key},
             {:put, ^plan_key},
             {:put, ^plan_key}
           ] = events

    assert {:ok, %{phase: :complete}} = LookupPlan.fetch(store, "event-submit", clock)
  end

  test "a receipt on another connector of the same correlation group reaches the message" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()

    :ok =
      DlrMap.register(store, request_fixture(%{level: 2, correlation_group: "smsc-x"}), clock)

    publisher = fn job ->
      send(test, {:published, job})
      :ok
    end

    context = [store: store, clock: clock, publisher: publisher]
    assert :ok = LookupPlan.process_event(submit_event(), context)
    assert {:ok, %{connector_id: "c1"}} = DlrMap.fetch_reverse(store, "smsc-x", "00ab12", clock)

    assert :ok =
             LookupPlan.process_event(
               receipt_event(%{connector_id: "c2", correlation_group: "smsc-x"}),
               context
             )

    assert_receive {:published, %{gateway_id: "G1", level: 2}}

    assert :retry =
             LookupPlan.process_event(
               receipt_event(%{
                 event_id: "event-other",
                 connector_id: "c3",
                 correlation_group: "c3"
               }),
               context
             )

    refute_receive {:published, _job}
  end

  test "a reused SMSC id held by an open message keeps G1, preserves acceptance, and closes delivery SUBMIT_UNCONFIRMED" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()
    handler_id = {__MODULE__, :reverse_collision, self()}

    :ok =
      :telemetry.attach(
        handler_id,
        [:jasmin_ex, :dlr, :reverse_collision],
        fn _event, _measurements, metadata, pid -> send(pid, {:collision, metadata}) end,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    :ok = DlrMap.register(store, request_fixture(%{level: 2}), clock)
    :ok = DlrMap.register(store, request_fixture(%{gateway_id: "G2", level: 3}), clock)

    publisher = fn job ->
      send(test, {:published, job})
      :ok
    end

    context = [store: store, clock: clock, publisher: publisher]
    assert :ok = LookupPlan.process_event(submit_event(), context)

    second = %{submit_event() | event_id: "event-submit-2", gateway_id: "G2"}

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        assert :ok = LookupPlan.process_event(second, context)
      end)

    assert log =~ "DLR reverse mapping collision"
    assert_receive {:collision, %{connector_id: "c1", reason_class: :reverse_collision}}
    assert {:ok, %{gateway_id: "G1"}} = DlrMap.fetch_reverse(store, "c1", "00ab12", clock)

    assert_receive {:published, %{gateway_id: "G2", level: 1, payload: %{"status" => "ACCEPTED"}}}

    assert_receive {:published,
                    %{
                      gateway_id: "G2",
                      level: 2,
                      payload: %{
                        "status" => "UNRESOLVED",
                        "reason" => "SUBMIT_UNCONFIRMED",
                        "connector" => "c1",
                        "segments" => [%{"index" => 1, "id_smsc" => "00ab12"}]
                      }
                    }}
  end

  test "forwarded replay retries cleanup without publishing the callback again" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    :ok = DlrMap.register(store, request_fixture(), clock)
    :ok = LookupPlan.persist(store, %{plan_fixture() | phase: :forwarded}, clock)
    Store.clear(agent)

    publisher = fn _job -> flunk("forwarded replay must not republish") end

    assert :ok =
             LookupPlan.process_event(submit_event(),
               store: store,
               clock: clock,
               publisher: publisher
             )

    refute Enum.any?(Store.events(agent), &match?({:publish, _}, &1))
    assert {:ok, %{phase: :complete}} = LookupPlan.fetch(store, "event-submit", clock)
  end

  test "publication failure preserves planned phase and asks broker to retry" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    :ok = DlrMap.register(store, request_fixture(), clock)

    assert :retry =
             LookupPlan.process_event(submit_event(),
               store: store,
               clock: clock,
               publisher: fn _job -> {:error, :unroutable} end
             )

    assert {:ok, %{phase: :planned}} = LookupPlan.fetch(store, "event-submit", clock)
    assert {:ok, _request} = DlrMap.fetch_request(store, "G1", clock)
  end

  test "an expired durable plan is terminal and is never rebuilt" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    initial_clock = {Clock, 1_000}
    :ok = DlrMap.register(store, request_fixture(), initial_clock)
    :ok = LookupPlan.persist(store, plan_fixture(), initial_clock)
    Store.clear(agent)

    assert :terminal =
             LookupPlan.process_event(submit_event(),
               store: store,
               clock: {Clock, 80_000},
               publisher: fn _job -> flunk("expired plans must not be rebuilt") end
             )

    assert Store.events(agent) == []
  end

  test "planning rejects an event whose deadline has passed on the current clock" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    :ok = DlrMap.register(store, request_fixture(), {Clock, 1_000})
    Store.clear(agent)

    assert :terminal =
             LookupPlan.process_event(submit_event(),
               store: store,
               clock: {Clock, 80_000},
               publisher: fn _job -> flunk("expired events must not be published") end
             )

    assert :missing = Store.fetch(agent, LookupPlan.key("event-submit"))
    assert Store.events(agent) == []
  end

  test "multipart level 1 aggregates all segments behind gateway_id before closing acceptance" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()

    :ok =
      DlrMap.register(
        store,
        request_fixture(%{level: 1, total_segments: 3, deadline_s: 600, closed_retention_s: 300}),
        clock
      )

    publisher = fn job ->
      send(test, {:published, job})
      :ok
    end

    context = [store: store, clock: clock, publisher: publisher]

    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "ev-1",
                 segment_index: 1,
                 total_segments: 3,
                 raw_smsc_id: "s1",
                 dispatched_at_ms: 900
               }),
               context
             )

    refute_receive {:published, _job}

    assert :ok =
             LookupPlan.process_event(
               %{
                 kind: :submit_outcome,
                 event_id: "ev-2",
                 gateway_id: "G1",
                 connector_id: "c1",
                 attempt: 1,
                 segment_index: 2,
                 total_segments: 3,
                 outcome: :unresolved,
                 reason: "response_timeout",
                 dispatched_at_ms: 950,
                 observed_at_ms: 1_000,
                 deadline_ms: 80_000
               },
               context
             )

    refute_receive {:published, _job}

    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "ev-3",
                 segment_index: 3,
                 total_segments: 3,
                 raw_smsc_id: "s3",
                 dispatched_at_ms: 980
               }),
               context
             )

    assert_receive {:published, job}
    assert job.level == 1
    assert job.payload["status"] == "UNRESOLVED"
    assert job.payload["connector"] == "c1"
    assert job.payload["total_segments"] == 3

    assert job.payload["segments"] == [
             %{"index" => 1, "id_smsc" => "s1", "message_status" => "ESME_ROK"},
             %{"index" => 2},
             %{"index" => 3, "id_smsc" => "s3", "message_status" => "ESME_ROK"}
           ]

    assert :missing = DlrMap.fetch_request(store, "G1", clock)
  end

  test "multipart level 3 closes acceptance once submitted while keeping open state for delivery" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()

    :ok =
      DlrMap.register(
        store,
        request_fixture(%{level: 3, total_segments: 2, deadline_s: 600, closed_retention_s: 300}),
        clock
      )

    publisher = fn job ->
      send(test, {:published, job})
      :ok
    end

    context = [store: store, clock: clock, publisher: publisher]

    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "ev-1",
                 segment_index: 1,
                 total_segments: 2,
                 raw_smsc_id: "s1",
                 dispatched_at_ms: 900
               }),
               context
             )

    refute_receive {:published, _job}

    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "ev-2",
                 segment_index: 2,
                 total_segments: 2,
                 raw_smsc_id: "s2",
                 dispatched_at_ms: 950
               }),
               context
             )

    assert_receive {:published, %{level: 1, payload: %{"status" => "ACCEPTED"}}}
    assert {:ok, _request} = DlrMap.fetch_request(store, "G1", clock)
    assert {:ok, %{segment_index: 1}} = DlrMap.fetch_reverse(store, "c1", "s1", clock)
    assert {:ok, %{segment_index: 2}} = DlrMap.fetch_reverse(store, "c1", "s2", clock)
  end

  test "multipart level 2 aggregates delivery receipts, stores intermediate evidence, and closes on all DELIVRD" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()

    :ok = DlrMap.register(store, request_fixture(%{level: 2, total_segments: 2}), clock)

    context = [
      store: store,
      clock: clock,
      publisher: fn job -> send(test, {:published, job}) && :ok end
    ]

    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "sub-1",
                 segment_index: 1,
                 total_segments: 2,
                 raw_smsc_id: "s1"
               }),
               context
             )

    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "sub-2",
                 segment_index: 2,
                 total_segments: 2,
                 raw_smsc_id: "s2"
               }),
               context
             )

    assert :ok =
             LookupPlan.process_event(
               receipt_event(%{event_id: "dlr-1a", raw_smsc_id: "s1", status: "ACCEPTD"}),
               context
             )

    refute_receive {:published, _job}

    assert :ok =
             LookupPlan.process_event(
               receipt_event(%{event_id: "dlr-1b", raw_smsc_id: "s1", status: "DELIVRD"}),
               context
             )

    refute_receive {:published, _job}

    assert :ok =
             LookupPlan.process_event(
               receipt_event(%{event_id: "dlr-2", raw_smsc_id: "s2", status: "DELIVRD"}),
               context
             )

    assert_receive {:published, %{level: 2, payload: payload}}
    assert payload["status"] == "DELIVERED"
    assert payload["total_segments"] == 2

    assert [
             %{"index" => 1, "id_smsc" => "s1", "message_status" => "DELIVRD"},
             %{"index" => 2, "id_smsc" => "s2", "message_status" => "DELIVRD"}
           ] = payload["segments"]

    assert :missing = DlrMap.fetch_request(store, "G1", clock)
  end

  test "level 3 submit rejection closes delivery immediately and acceptance once all segments submit" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()

    :ok = DlrMap.register(store, request_fixture(%{level: 3, total_segments: 2}), clock)

    context = [
      store: store,
      clock: clock,
      publisher: fn job -> send(test, {:published, job}) && :ok end
    ]

    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "sub-1",
                 segment_index: 1,
                 total_segments: 2,
                 status: "ESME_RINVDSTADR",
                 raw_smsc_id: nil
               }),
               context
             )

    assert_receive {:published, %{level: 2, payload: l2}}
    assert l2["status"] == "FAILED"

    assert l2["segments"] == [
             %{"index" => 1, "message_status" => "ESME_RINVDSTADR"},
             %{"index" => 2}
           ]

    refute_receive {:published, %{level: 1}}
    assert {:ok, _request} = DlrMap.fetch_request(store, "G1", clock)

    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "sub-2",
                 segment_index: 2,
                 total_segments: 2,
                 raw_smsc_id: "s2"
               }),
               context
             )

    assert_receive {:published, %{level: 1, payload: l1}}
    assert l1["status"] == "FAILED"

    assert l1["segments"] == [
             %{"index" => 1, "message_status" => "ESME_RINVDSTADR"},
             %{"index" => 2, "id_smsc" => "s2", "message_status" => "ESME_ROK"}
           ]

    refute_receive {:published, %{level: 2}}
    assert :missing = DlrMap.fetch_request(store, "G1", clock)
  end

  test "single-segment level 2 submit rejection emits FAILED delivery callback and cleans up" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()

    :ok = DlrMap.register(store, request_fixture(%{level: 2}), clock)

    context = [
      store: store,
      clock: clock,
      publisher: fn job -> send(test, {:published, job}) && :ok end
    ]

    assert :ok =
             LookupPlan.process_event(
               %{submit_event() | status: "ESME_RSUBMITFAIL", raw_smsc_id: nil},
               context
             )

    assert_receive {:published, %{level: 2, payload: payload}}
    assert payload["status"] == "FAILED"
    assert payload["connector"] == "c1"
    assert payload["segments"] == [%{"index" => 1, "message_status" => "ESME_RSUBMITFAIL"}]
    assert :missing = DlrMap.fetch_request(store, "G1", clock)
  end

  test "an expired submit outcome publishes FAILED with reason VALIDITY_EXPIRED" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()

    :ok = DlrMap.register(store, request_fixture(%{level: 2}), clock)

    outcome = %{
      kind: :submit_outcome,
      event_id: "out-expired",
      gateway_id: "G1",
      connector_id: "c1",
      attempt: 1,
      segment_index: 1,
      total_segments: 1,
      outcome: :failed,
      reason: "VALIDITY_EXPIRED",
      dispatched_at_ms: 900,
      observed_at_ms: 1_000,
      deadline_ms: 80_000
    }

    assert :ok =
             LookupPlan.process_event(outcome,
               store: store,
               clock: clock,
               publisher: fn job -> send(test, {:published, job}) && :ok end
             )

    assert_receive {:published, %{level: 2, payload: payload}}
    assert %{"status" => "FAILED", "reason" => "VALIDITY_EXPIRED"} = payload
  end

  test "multipart level 2 with one unresolved submit closes SUBMIT_UNCONFIRMED once sibling delivers" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()

    :ok = DlrMap.register(store, request_fixture(%{level: 2, total_segments: 2}), clock)

    context = [
      store: store,
      clock: clock,
      publisher: fn job -> send(test, {:published, job}) && :ok end
    ]

    assert :ok =
             LookupPlan.process_event(
               %{
                 kind: :submit_outcome,
                 event_id: "out-1",
                 gateway_id: "G1",
                 connector_id: "c1",
                 attempt: 1,
                 segment_index: 1,
                 total_segments: 2,
                 outcome: :unresolved,
                 reason: "response_timeout",
                 dispatched_at_ms: 900,
                 observed_at_ms: 1_000,
                 deadline_ms: 80_000
               },
               context
             )

    refute_receive {:published, _job}

    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "sub-2",
                 segment_index: 2,
                 total_segments: 2,
                 raw_smsc_id: "s2"
               }),
               context
             )

    refute_receive {:published, _job}

    assert :ok =
             LookupPlan.process_event(
               receipt_event(%{event_id: "dlr-2", raw_smsc_id: "s2", status: "DELIVRD"}),
               context
             )

    assert_receive {:published, %{level: 2, payload: payload}}
    assert payload["status"] == "UNRESOLVED"
    assert payload["reason"] == "SUBMIT_UNCONFIRMED"
    assert payload["connector"] == "c1"

    assert [%{"index" => 1}, %{"index" => 2, "id_smsc" => "s2", "message_status" => "DELIVRD"}] =
             payload["segments"]

    assert :missing = DlrMap.fetch_request(store, "G1", clock)
  end

  test "closure writes pending closed record before publish, shrinks after confirm, and bounds reverse TTL" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()

    :ok =
      DlrMap.register(
        store,
        request_fixture(%{level: 2, deadline_s: 600, closed_retention_s: 300, expiry_s: 4_500}),
        clock
      )

    publisher = fn job ->
      send(test, {:published, job})

      # During publish, the closed record must already exist with pending_publish: true and frozen payload.
      send(test, {:during_publish, ClosedRecord.fetch(store, "G1", 2, {Clock, 2_000})})
      :ok
    end

    assert :ok =
             LookupPlan.process_event(submit_event(),
               store: store,
               clock: clock,
               publisher: publisher
             )

    assert :ok =
             LookupPlan.process_event(
               receipt_event(%{observed_at_ms: 2_000}),
               store: store,
               clock: {Clock, 2_000},
               publisher: publisher
             )

    assert_receive {:during_publish,
                    {:ok, %ClosedRecord{pending_publish: true, job: %{payload: frozen}}}}

    assert_receive {:published, %{level: 2, payload: ^frozen}}

    # After confirm, the closed record is shrunk and open request/aggregate are deleted.
    assert {:ok,
            %ClosedRecord{
              pending_publish: false,
              job: nil,
              status: "DELIVERED",
              closed_at_ms: 2_000,
              expires_at_ms: 302_000
            }} =
             ClosedRecord.fetch(store, "G1", 2, {Clock, 2_000})

    assert :missing = DlrMap.fetch_request(store, "G1", {Clock, 2_000})
    assert :missing = Aggregate.fetch(store, "G1", {Clock, 2_000})

    # Reverse key expires at closed_at + closed_retention_s (2_000 + 300_000 = 302_000).
    assert {:ok, %{expires_at_ms: 302_000}} =
             DlrMap.fetch_reverse(store, "c1", "00ab12", {Clock, 2_000})

    assert :missing = DlrMap.fetch_reverse(store, "c1", "00ab12", {Clock, 302_000})
  end

  test "recovery republishes the frozen payload from a pending closed record and shrinks on confirm" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()

    :ok =
      DlrMap.register(
        store,
        request_fixture(%{level: 2, deadline_s: 600, closed_retention_s: 300, expiry_s: 4_500}),
        clock
      )

    assert :ok =
             LookupPlan.process_event(submit_event(),
               store: store,
               clock: clock,
               publisher: fn _ -> :ok end
             )

    # First delivery attempt fails during publish: closed record stays pending with frozen payload.
    assert :retry =
             LookupPlan.process_event(
               receipt_event(%{observed_at_ms: 2_000}),
               store: store,
               clock: {Clock, 2_000},
               publisher: fn _ -> {:error, :unroutable} end
             )

    assert {:ok, %ClosedRecord{pending_publish: true, job: frozen_job}} =
             ClosedRecord.fetch(store, "G1", 2, {Clock, 2_000})

    # Simulate losing the LookupPlan entry before retry so recovery must rely on ClosedRecord.
    Store.delete(agent, LookupPlan.key("event-receipt"))

    assert :ok =
             LookupPlan.process_event(
               receipt_event(%{observed_at_ms: 2_500}),
               store: store,
               clock: {Clock, 2_500},
               publisher: fn job ->
                 send(test, {:republished, job})
                 :ok
               end
             )

    assert_receive {:republished, ^frozen_job}

    assert {:ok, %ClosedRecord{pending_publish: false, job: nil}} =
             ClosedRecord.fetch(store, "G1", 2, {Clock, 2_500})
  end

  test "late receipt during retention window is logged and counted without callback or TTL extension" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    clock = {Clock, 1_000}
    test = self()
    handler_id = {__MODULE__, :late_receipt, self()}

    :ok =
      :telemetry.attach(
        handler_id,
        [:jasmin_ex, :dlr, :late_receipt],
        fn _event, _measurements, metadata, pid -> send(pid, {:late, metadata}) end,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    :ok =
      DlrMap.register(
        store,
        request_fixture(%{level: 2, deadline_s: 600, closed_retention_s: 300, expiry_s: 4_500}),
        clock
      )

    publisher = fn job ->
      send(test, {:published, job})
      :ok
    end

    assert :ok =
             LookupPlan.process_event(submit_event(),
               store: store,
               clock: clock,
               publisher: publisher
             )

    assert :ok =
             LookupPlan.process_event(
               receipt_event(%{event_id: "dlr-1", observed_at_ms: 2_000}),
               store: store,
               clock: {Clock, 2_000},
               publisher: publisher
             )

    assert_receive {:published, %{level: 2, payload: %{"status" => "DELIVERED"}}}

    # Late conflicting receipt within the retention window (t = 50_000 < 302_000).
    log =
      ExUnit.CaptureLog.capture_log(fn ->
        assert :ok =
                 LookupPlan.process_event(
                   receipt_event(%{
                     event_id: "dlr-late",
                     status: "UNDELIV",
                     observed_at_ms: 50_000
                   }),
                   store: store,
                   clock: {Clock, 50_000},
                   publisher: publisher
                 )
      end)

    assert log =~ "DLR late receipt"
    assert_receive {:late, %{connector_id: "c1", reason_class: :late_receipt}}
    refute_receive {:published, _job}

    # Marker and reverse key TTL must NOT have been extended.
    assert {:ok, %{expires_at_ms: 302_000}} = ClosedRecord.fetch(store, "G1", 2, {Clock, 50_000})

    assert {:ok, %{expires_at_ms: 302_000}} =
             DlrMap.fetch_reverse(store, "c1", "00ab12", {Clock, 50_000})

    # After the retention window expires, the receipt is treated as an orphan (reverse missing).
    assert :retry =
             LookupPlan.process_event(
               receipt_event(%{
                 event_id: "dlr-after-window",
                 observed_at_ms: 305_000,
                 deadline_ms: 400_000
               }),
               store: store,
               clock: {Clock, 305_000},
               publisher: publisher
             )
  end

  test "schedules one wake-up per delivery message on first dispatch, re-tiers early wake-ups, and closes DLR_TIMEOUT when due" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    test = self()

    :ok =
      DlrMap.register(
        store,
        request_fixture(%{
          level: 2,
          total_segments: 2,
          deadline_s: 700,
          closed_retention_s: 300,
          expiry_s: 4_600
        }),
        {Clock, 1_000}
      )

    publisher = fn job ->
      send(test, {:published, job})
      :ok
    end

    deadline_publisher = fn routing_key, payload ->
      send(test, {:wakeup, routing_key, payload})
      :ok
    end

    base_ctx = [store: store, publisher: publisher, deadline_publisher: deadline_publisher]

    # Segment 1 dispatch schedules one wake-up (remaining = 700_000ms -> 10m tier).
    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "sub-1",
                 segment_index: 1,
                 total_segments: 2,
                 raw_smsc_id: "s1",
                 dispatched_at_ms: 1_000,
                 observed_at_ms: 1_000,
                 deadline_ms: 4_601_000
               }),
               Keyword.put(base_ctx, :clock, {Clock, 1_000})
             )

    assert_receive {:wakeup, "dlr_deadline.wait.10m", wakeup1_payload}
    assert {:ok, wakeup1} = Event.decode(wakeup1_payload)
    assert wakeup1.gateway_id == "G1"
    assert wakeup1.deadline_at_ms == 701_000
    assert wakeup1.hop == 1

    # Segment 2 dispatch does NOT schedule a second wake-up.
    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "sub-2",
                 segment_index: 2,
                 total_segments: 2,
                 raw_smsc_id: "s2",
                 dispatched_at_ms: 2_000,
                 observed_at_ms: 2_000,
                 deadline_ms: 4_601_000
               }),
               Keyword.put(base_ctx, :clock, {Clock, 2_000})
             )

    refute_receive {:wakeup, _key, _payload}

    # Wake-up 1 expires at t = 601_000 (100_000ms left -> re-tiers to 1m with hop 2).
    assert :ok =
             LookupPlan.process_event(
               wakeup1,
               Keyword.put(base_ctx, :clock, {Clock, 601_000})
             )

    refute_receive {:published, _job}
    assert_receive {:wakeup, "dlr_deadline.wait.1m", wakeup2_payload}
    assert {:ok, wakeup2} = Event.decode(wakeup2_payload)
    assert wakeup2.hop == 2
    assert wakeup2.deadline_at_ms == 701_000

    # Wake-up 2 arrives past deadline (t = 705_000 >= 701_000) -> closes UNRESOLVED / DLR_TIMEOUT.
    assert :ok =
             LookupPlan.process_event(
               wakeup2,
               Keyword.put(base_ctx, :clock, {Clock, 705_000})
             )

    assert_receive {:published, %{level: 2, payload: payload}}
    assert payload["status"] == "UNRESOLVED"
    assert payload["reason"] == "DLR_TIMEOUT"
    assert payload["connector"] == "c1"

    assert payload["segments"] == [
             %{"index" => 1, "id_smsc" => "s1"},
             %{"index" => 2, "id_smsc" => "s2"}
           ]

    # Closed marker is shrunk and reverse keys expire at closed_at + closed_retention_s (705_000 + 300_000).
    assert {:ok,
            %ClosedRecord{
              pending_publish: false,
              job: nil,
              status: "UNRESOLVED",
              reason: "DLR_TIMEOUT",
              expires_at_ms: 1_005_000
            }} =
             ClosedRecord.fetch(store, "G1", 2, {Clock, 705_000})

    assert {:ok, %{expires_at_ms: 1_005_000}} =
             DlrMap.fetch_reverse(store, "c1", "s1", {Clock, 705_000})

    assert :missing = DlrMap.fetch_request(store, "G1", {Clock, 705_000})
    assert :missing = Aggregate.fetch(store, "G1", {Clock, 705_000})

    # Duplicate wake-up after closure is a no-op.
    assert :ok =
             LookupPlan.process_event(
               %{wakeup2 | event_id: "deadline:G1:701000:3", hop: 3},
               Keyword.put(base_ctx, :clock, {Clock, 710_000})
             )

    refute_receive {:published, _job}
    refute_receive {:wakeup, _key, _payload}
  end

  test "level 1 acceptance-only requests never schedule a delivery deadline wake-up" do
    {:ok, agent} = Agent.start_link(fn -> %{entries: %{}, events: []} end)
    store = {Store, agent}
    test = self()

    :ok = DlrMap.register(store, request_fixture(%{level: 1, total_segments: 2}), {Clock, 1_000})

    assert :ok =
             LookupPlan.process_event(
               Map.merge(submit_event(), %{
                 event_id: "sub-l1",
                 segment_index: 1,
                 total_segments: 2,
                 dispatched_at_ms: 1_000
               }),
               store: store,
               clock: {Clock, 1_000},
               publisher: fn _ -> :ok end,
               deadline_publisher: fn key, payload ->
                 send(test, {:wakeup, key, payload})
                 :ok
               end
             )

    refute_receive {:wakeup, _key, _payload}
  end

  test "worker accepts a context-bearing processor tuple" do
    context = %{marker: make_ref()}

    assert :ok =
             Worker.invoke_processor(
               {__MODULE__, :processor, context},
               "payload",
               %{routing_key: "dlr.submit_sm_resp"}
             )

    assert_received {:processed, "payload", "dlr.submit_sm_resp", ^context}
  end

  def processor(payload, meta, context) do
    send(self(), {:processed, payload, meta.routing_key, context})
    :ok
  end

  defp plan_fixture do
    %{
      version: 1,
      event_id: "event-submit",
      phase: :planned,
      expires_at_ms: 80_000,
      reverse: nil,
      cleanup: {:request, "G1"},
      job: %{
        job_id: "event-submit",
        event_id: "event-submit",
        gateway_id: "G1",
        url: "https://example.com/dlr",
        level: 1,
        created_at_ms: 1_000,
        deadline_ms: 80_000,
        payload: %{
          "schema_version" => 1,
          "id" => "G1",
          "level" => 1,
          "status" => "ACCEPTED",
          "status_origin" => "gateway",
          "connector" => "c1",
          "total_segments" => 1,
          "segments" => [%{"index" => 1, "message_status" => "ESME_ROK"}]
        }
      }
    }
  end

  defp request_fixture(overrides \\ %{}) do
    Map.merge(
      %{
        gateway_id: "G1",
        connector_id: "c1",
        url: "https://example.com/dlr",
        level: 1,
        method: "POST",
        expiry_s: 86_400
      },
      overrides
    )
  end

  defp submit_event do
    %{
      kind: :submit_sm_resp,
      event_id: "event-submit",
      gateway_id: "G1",
      connector_id: "c1",
      status: "ESME_ROK",
      raw_smsc_id: "00ab12",
      observed_at_ms: 1_000,
      deadline_ms: 80_000
    }
  end

  defp receipt_event(overrides) do
    Map.merge(
      %{
        kind: :deliver_sm,
        event_id: "event-receipt",
        connector_id: "c1",
        correlation_group: "c1",
        raw_smsc_id: "00ab12",
        normalized_smsc_id: "AB12",
        status: "DELIVRD",
        sub: "001",
        dlvrd: "001",
        subdate: "2601011200",
        donedate: "2601011201",
        err: "000",
        text: "hello",
        observed_at_ms: 1_000,
        deadline_ms: 80_000
      },
      overrides
    )
  end
end
