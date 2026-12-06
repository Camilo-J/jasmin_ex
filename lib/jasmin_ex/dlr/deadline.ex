defmodule JasminEx.Dlr.Deadline do
  @moduledoc """
  Fixed RabbitMQ wait-queue tiers for delivery decision deadline wake-ups.

  A wake-up is published to the largest tier whose TTL does not exceed the
  remaining time until the deadline (or the smallest 10-second tier when less
  than 10 seconds remain). Expired wake-ups dead-letter into the DLR topic
  exchange with routing key `dlr.deadline`.
  """

  @tiers [
    {"1h", 3_600_000},
    {"10m", 600_000},
    {"1m", 60_000},
    {"10s", 10_000}
  ]

  @type tier_name :: String.t()
  @type tier_selection :: :due | {:wait, tier_name(), String.t()}

  @spec tiers() :: [{tier_name(), pos_integer()}]
  def tiers, do: @tiers

  @spec queue_name(String.t(), tier_name()) :: String.t()
  def queue_name(prefix, tier) when is_binary(prefix) and is_binary(tier) do
    "#{prefix}.deadline.wait.#{tier}"
  end

  @spec routing_key(tier_name()) :: String.t()
  def routing_key(tier) when is_binary(tier), do: "dlr_deadline.wait.#{tier}"

  @spec select_tier(integer()) :: tier_selection()
  def select_tier(remaining_ms) when is_integer(remaining_ms) and remaining_ms <= 0, do: :due

  def select_tier(remaining_ms) when is_integer(remaining_ms) do
    {tier, _ttl_ms} =
      Enum.find(@tiers, List.last(@tiers), fn {_tier, ttl_ms} -> remaining_ms >= ttl_ms end)

    {:wait, tier, routing_key(tier)}
  end
end
