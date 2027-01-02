defmodule JasminEx.Messaging.RabbitMQ.ConnectorWorker.DlrEventTest do
  use ExUnit.Case, async: true

  alias JasminEx.Messaging.RabbitMQ.ConnectorWorker.DlrEvent

  @envelope %{gateway_id: "gw-1", connector_id: "conn-1", attempt: 2, segment: nil}

  test "encodes a known response as it was stored" do
    known = %{"gateway_id" => "gw-1", "status" => "ESME_ROK"}

    assert {"dlr.submit_sm_resp", payload} = DlrEvent.response(known)
    assert :json.decode(payload) == known
  end

  test "reports an uncertain submit as unresolved" do
    evidence = %{stage: :post_write, reason: :bind_lost}

    assert {"dlr.submit_outcome", payload} = DlrEvent.outcome(@envelope, evidence, 20, 10)

    assert :json.decode(payload) == %{
             "gateway_id" => "gw-1",
             "connector_id" => "conn-1",
             "attempt" => 2,
             "segment_index" => 1,
             "total_segments" => 1,
             "outcome" => "unresolved",
             "reason" => "bind_lost",
             "observed_at_ms" => 20,
             "dispatched_at_ms" => 10
           }
  end

  test "reports an expired message as failed, without an unknown dispatch time" do
    evidence = %{stage: :pre_write, reason: :validity_expired}

    assert {_routing_key, payload} = DlrEvent.outcome(@envelope, evidence, 20, nil)
    decoded = :json.decode(payload)

    assert %{"outcome" => "failed", "reason" => "VALIDITY_EXPIRED"} = decoded
    refute Map.has_key?(decoded, "dispatched_at_ms")
  end

  test "identifies a segment by its message" do
    envelope = %{@envelope | segment: %{message_id: "msg-1", index: 2, count: 3}}
    evidence = %{stage: :post_write, reason: :disconnected}

    assert {_routing_key, payload} = DlrEvent.outcome(envelope, evidence, 20, 10)

    assert %{"gateway_id" => "msg-1", "segment_index" => 2, "total_segments" => 3} =
             :json.decode(payload)
  end
end
