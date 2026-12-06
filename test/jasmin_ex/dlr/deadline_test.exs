defmodule JasminEx.Dlr.DeadlineTest do
  use ExUnit.Case, async: true

  alias JasminEx.Dlr.Deadline

  test "exposes the four fixed tiers in descending order" do
    assert Deadline.tiers() == [
             {"1h", 3_600_000},
             {"10m", 600_000},
             {"1m", 60_000},
             {"10s", 10_000}
           ]
  end

  test "selects the largest tier not exceeding remaining time and smallest tier for sub-10s" do
    assert Deadline.select_tier(0) == :due
    assert Deadline.select_tier(-500) == :due
    assert Deadline.select_tier(1) == {:wait, "10s", "dlr_deadline.wait.10s"}
    assert Deadline.select_tier(9_999) == {:wait, "10s", "dlr_deadline.wait.10s"}
    assert Deadline.select_tier(10_000) == {:wait, "10s", "dlr_deadline.wait.10s"}
    assert Deadline.select_tier(59_999) == {:wait, "10s", "dlr_deadline.wait.10s"}
    assert Deadline.select_tier(60_000) == {:wait, "1m", "dlr_deadline.wait.1m"}
    assert Deadline.select_tier(599_999) == {:wait, "1m", "dlr_deadline.wait.1m"}
    assert Deadline.select_tier(600_000) == {:wait, "10m", "dlr_deadline.wait.10m"}
    assert Deadline.select_tier(3_599_999) == {:wait, "10m", "dlr_deadline.wait.10m"}
    assert Deadline.select_tier(3_600_000) == {:wait, "1h", "dlr_deadline.wait.1h"}
    assert Deadline.select_tier(7_200_000) == {:wait, "1h", "dlr_deadline.wait.1h"}
  end

  test "builds deterministic queue names and routing keys outside dlr.*" do
    assert Deadline.queue_name("jasmin_ex.dlr", "1h") == "jasmin_ex.dlr.deadline.wait.1h"
    assert Deadline.routing_key("10m") == "dlr_deadline.wait.10m"
    refute String.starts_with?(Deadline.routing_key("10s"), "dlr.")
  end
end
