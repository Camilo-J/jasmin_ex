defmodule JasminEx.Smpp.Client.SubmitOptionsTest do
  use ExUnit.Case, async: true

  alias JasminEx.Smpp.Client.Config

  @base [
    connector_id: "alpha",
    host: ~c"localhost",
    port: 2775,
    system_id: "user",
    password: "pw",
    system_type: "type",
    bind_as: :transceiver
  ]

  test "defaults to a window of 10, no rate limit and a validity of 24 hours" do
    config = Config.new!(@base)

    assert config.submit_window == 10
    assert config.submit_throughput == nil
    assert config.submit_validity == 86_400
  end

  test "accepts values inside the documented ranges" do
    for window <- [1, 100], throughput <- [nil, 1, 0.5, 250] do
      config =
        Config.new!(
          @base ++ [submit_window: window, submit_throughput: throughput, submit_validity: 1]
        )

      assert {config.submit_window, config.submit_throughput, config.submit_validity} ==
               {window, throughput, 1}
    end
  end

  test "rejects invalid values" do
    for {key, value} <- [
          submit_window: 0,
          submit_window: 101,
          submit_window: 1.5,
          submit_window: nil,
          submit_throughput: 0,
          submit_throughput: -1,
          submit_throughput: "5",
          submit_validity: 0,
          submit_validity: 1.5,
          submit_validity: nil
        ] do
      assert_raise ArgumentError, ~r/#{key}/, fn -> Config.new!(@base ++ [{key, value}]) end
    end
  end
end
