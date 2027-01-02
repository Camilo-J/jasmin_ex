defmodule JasminEx.Messaging.RabbitMQ.ConnectorWorker.EvidenceTest do
  use ExUnit.Case, async: true

  alias JasminEx.Messaging.RabbitMQ.ConnectorWorker.Evidence

  @envelope %{
    gateway_id: "gw-1",
    connector_id: "conn-1",
    submit_sm: %{source_addr: "100", destination_addr: "200"}
  }

  test "describes the envelope, the stage and the reason" do
    assert Evidence.new(@envelope, :pre_write, :throttled) == %{
             stage: :pre_write,
             reason: :throttled,
             gateway_id: "gw-1",
             connector_id: "conn-1",
             source_addr: "100",
             destination_addr: "200"
           }
  end

  test "restores evidence stored with string keys and values" do
    stored = %{"stage" => "pre_write", "reason" => "queue_full"}

    assert Evidence.restore(stored, @envelope) == Evidence.new(@envelope, :pre_write, :queue_full)
  end

  test "treats anything unknown as possibly sent" do
    stored = %{"stage" => "other", "reason" => "never seen"}

    assert %{stage: :post_write, reason: :uncertain} = Evidence.restore(stored, @envelope)

    assert %{stage: :post_write, reason: :uncertain} =
             Evidence.restore(%{"reason" => 1}, @envelope)
  end
end
