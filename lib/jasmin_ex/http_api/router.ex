defmodule JasminEx.HttpApi.Router do
  @moduledoc false

  use Plug.Router

  alias JasminEx.Dlr.Request, as: DlrRequest
  alias JasminEx.HttpApi.Metrics
  alias JasminEx.HttpApi.Response
  alias JasminEx.MtSubmitPipeline
  alias JasminEx.Routing

  @send_keys ~w(username password to from content hex-content coding dlr dlr-url dlr-level dlr-method)

  plug(:match)
  plug(:dispatch)

  def init(opts) when is_map(opts), do: opts

  def call(conn, opts) do
    conn
    |> Plug.Conn.put_private(:http_api, opts)
    |> super(opts)
  end

  get "/ping" do
    finish(conn, :ping, Response.ok("pong"))
  end

  get "/metrics" do
    body = Metrics.scrape(opts(conn).metrics)
    finish(conn, :metrics, Response.ok(body))
  end

  get "/send" do
    finish(conn, :send, Response.error(:method_not_allowed))
  end

  post "/send" do
    {conn, result} = send_request(conn)
    finish(conn, :send, send_response(result))
  end

  match _ do
    finish(conn, :send, Response.error(:method_not_allowed))
  end

  defp send_request(conn) do
    opts = opts(conn)

    with {:ok, conn, user, params} <- read_authenticated_form(conn, @send_keys),
         {:ok, dlr} <- DlrRequest.normalize(params),
         :ok <- DlrRequest.authorize(dlr, user),
         :ok <- require_dlr_available(opts, dlr),
         :ok <- require_publisher(opts.queue),
         {:ok, digest} <- idempotency_key_digest(conn),
         {:ok, input} <- pipeline_input(user, params) do
      pipeline_opts =
        opts
        |> Map.take([
          :router,
          :queue,
          :id_fun,
          :concat,
          :max_segments,
          :concat_reference,
          :concat_reference_ttl_ms,
          :concat_reference_clock,
          :dlr_store,
          :dlr_config,
          :dlr_clock
        ])
        |> Map.put(:dlr_request, dlr)
        |> put_idempotency(opts, digest)

      {conn, pipeline(opts).submit(input, pipeline_opts)}
    else
      {:error, reason} -> {conn, {:error, reason}}
    end
  end

  # Only the digest of the client key leaves this function.
  defp idempotency_key_digest(conn) do
    case Plug.Conn.get_req_header(conn, "idempotency-key") do
      [] -> {:ok, nil}
      [key] -> key |> trim_optional_whitespace() |> digest()
      _repeated -> {:error, :invalid_idempotency_key}
    end
  end

  # RFC 9110 excludes surrounding spaces and tabs from the field value.
  defp trim_optional_whitespace(key), do: Regex.replace(~r/\A[ \t]+|[ \t]+\z/, key, "")

  defp digest(key) when byte_size(key) in 1..255 do
    if visible_ascii?(key),
      do: {:ok, :crypto.hash(:sha256, key)},
      else: {:error, :invalid_idempotency_key}
  end

  defp digest(_key), do: {:error, :invalid_idempotency_key}

  defp visible_ascii?(key), do: Enum.all?(:binary.bin_to_list(key), &(&1 in 0x21..0x7E))

  defp put_idempotency(pipeline_opts, _opts, nil), do: pipeline_opts

  defp put_idempotency(pipeline_opts, opts, digest) do
    opts
    |> Map.take([:idempotency, :idempotency_ttl_ms, :idempotency_clock, :journal_store])
    |> Map.merge(pipeline_opts)
    |> Map.put(:idempotency_key_digest, digest)
  end

  defp read_authenticated_form(conn, allowed) do
    with :ok <- require_urlencoded(conn),
         {:ok, conn, params} <- parse_form(conn),
         :ok <- reject_query_credentials(conn),
         :ok <- reject_unknown(params, allowed),
         {:ok, user} <- authenticate(opts(conn).router, params) do
      {:ok, conn, user, params}
    end
  end

  defp pipeline_input(user, params) do
    with {:ok, coding} <- parse_coding(Map.get(params, "coding")) do
      input =
        %{uid: user.uid, coding: coding}
        |> maybe_put(:to, params["to"])
        |> maybe_put(:from, params["from"])
        |> maybe_put(:content, params["content"])
        |> maybe_put(:hex_content, params["hex-content"])

      {:ok, input}
    end
  end

  defp authenticate(router, params) do
    username = Map.get(params, "username", "")
    password = Map.get(params, "password", "")

    if username == "" or password == "" do
      {:error, :invalid_credentials}
    else
      Routing.authenticate(router, username, password)
    end
  end

  defp require_urlencoded(conn) do
    case Plug.Conn.get_req_header(conn, "content-type") do
      [value | _] ->
        if String.starts_with?(value, "application/x-www-form-urlencoded") do
          :ok
        else
          {:error, :unsupported_media_type}
        end

      _missing ->
        {:error, :unsupported_media_type}
    end
  end

  defp parse_form(conn) do
    case Plug.Conn.read_body(conn) do
      {:ok, body, conn} ->
        if malformed_urlencoded?(body) do
          {:error, :malformed_form}
        else
          {:ok, conn, URI.decode_query(body)}
        end

      _other ->
        {:error, :malformed_form}
    end
  end

  defp malformed_urlencoded?(body) do
    Regex.match?(~r/%(?:$|[^0-9A-Fa-f]|[0-9A-Fa-f](?:$|[^0-9A-Fa-f]))/, body)
  end

  defp reject_query_credentials(conn) do
    conn = Plug.Conn.fetch_query_params(conn)
    query = conn.query_params

    if Map.has_key?(query, "username") or Map.has_key?(query, "password") do
      {:error, :query_credential}
    else
      :ok
    end
  end

  defp reject_unknown(params, allowed) when is_list(allowed) do
    keys = MapSet.new(Map.keys(params))
    allowed = MapSet.new(allowed)

    if MapSet.subset?(keys, allowed) do
      :ok
    else
      {:error, :unknown_field}
    end
  end

  defp require_publisher(nil), do: {:error, :missing_publisher}
  defp require_publisher(_queue), do: :ok

  defp require_dlr_available(_opts, %DlrRequest{enabled: false}), do: :ok

  defp require_dlr_available(%{dlr_config: %{enabled: true}}, %DlrRequest{enabled: true}),
    do: :ok

  defp require_dlr_available(_opts, %DlrRequest{enabled: true}), do: {:error, :dlr_unavailable}

  defp send_response(result), do: Response.from(result)

  defp maybe_put(map, _key, value) when value in [nil, ""], do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)

  defp parse_coding(value) when value in [nil, ""], do: {:ok, 0}

  defp parse_coding(value) when value in ["0", "1", "2", "3", "8"] do
    {:ok, String.to_integer(value)}
  end

  defp parse_coding(_value), do: {:error, :invalid_coding}

  defp finish(conn, endpoint, {status, body}) do
    Metrics.record(opts(conn).metrics, endpoint, status)

    conn
    |> Plug.Conn.put_resp_content_type("text/plain")
    |> Plug.Conn.send_resp(status, body)
  end

  defp opts(conn), do: conn.private.http_api

  defp pipeline(opts), do: Map.get(opts, :pipeline, MtSubmitPipeline)
end
