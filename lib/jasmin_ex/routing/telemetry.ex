defmodule JasminEx.Routing.Telemetry do
  @moduledoc false

  @drop [
    :username,
    :uid,
    :gid,
    :secret,
    :password,
    :salt,
    :digest,
    :source,
    :destination,
    :content,
    :tags,
    :path,
    :address,
    :connector_id,
    :route_order,
    :route_id,
    :user_id
  ]

  @spec emit([atom()], map(), map()) :: :ok
  def emit(event, measurements \\ %{}, metadata)
      when is_list(event) and is_map(measurements) and is_map(metadata) do
    :telemetry.execute(
      [:jasmin_ex, :routing | event],
      keep_measurements(event, measurements),
      keep_metadata(event, metadata)
    )
  end

  defp keep_measurements(_event, measurements), do: Map.drop(measurements, @drop)

  defp keep_metadata(_, metadata), do: Map.drop(metadata, @drop)
end
