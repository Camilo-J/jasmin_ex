defmodule JasminEx.HttpApi.Config do
  @moduledoc false

  defstruct enabled: false,
            host: {127, 0, 0, 1},
            port: 1401,
            concat: :udh,
            max_segments: 5,
            concat_reference_ttl_s: 3_600,
            idempotency_ttl_s: 86_400

  def new(opts \\ [])

  def new(opts) when is_list(opts) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError, "HTTP API configuration must be a keyword list"
    end

    %__MODULE__{
      enabled: Keyword.get(opts, :enabled, false),
      host: Keyword.get(opts, :host, {127, 0, 0, 1}),
      port: Keyword.get(opts, :port, 1401),
      concat: concat!(Keyword.get(opts, :concat, :udh)),
      max_segments: max_segments!(Keyword.get(opts, :max_segments, 5)),
      concat_reference_ttl_s:
        concat_reference_ttl_s!(Keyword.get(opts, :concat_reference_ttl_s, 3_600)),
      idempotency_ttl_s: idempotency_ttl_s!(Keyword.get(opts, :idempotency_ttl_s, 86_400))
    }
  end

  def new(_opts), do: raise(ArgumentError, "HTTP API configuration must be a keyword list")

  defp concat!(concat) when concat in [:udh, :sar], do: concat
  defp concat!(_concat), do: raise(ArgumentError, "HTTP API concat must be :udh or :sar")

  defp max_segments!(max_segments) when is_integer(max_segments) and max_segments in 1..5,
    do: max_segments

  defp max_segments!(_max_segments),
    do: raise(ArgumentError, "HTTP API max_segments must be an integer from 1 to 5")

  defp concat_reference_ttl_s!(ttl_s) when is_integer(ttl_s) and ttl_s > 0, do: ttl_s

  defp concat_reference_ttl_s!(_ttl_s),
    do: raise(ArgumentError, "HTTP API concat_reference_ttl_s must be a positive integer")

  # Must outlive the one-hour resume window, or an interrupted message would be
  # forgotten and sent again instead of being reported as unresolved.
  defp idempotency_ttl_s!(ttl_s) when is_integer(ttl_s) and ttl_s >= 7_200, do: ttl_s

  defp idempotency_ttl_s!(_ttl_s),
    do: raise(ArgumentError, "HTTP API idempotency_ttl_s must be an integer of at least 7200")
end
