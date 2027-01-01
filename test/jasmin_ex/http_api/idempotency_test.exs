defmodule JasminEx.HttpApi.IdempotencyTest do
  use ExUnit.Case, async: true
  import Plug.Conn
  import Plug.Test

  alias JasminEx.HttpApi.Metrics
  alias JasminEx.HttpApi.Router
  alias JasminEx.MtSubmitPipeline.Idempotency.Memory
  alias JasminEx.Routing
  alias JasminEx.Routing.Config
  alias JasminEx.Routing.ConnectorRef
  alias JasminEx.Routing.Filter

  @moduletag :tmp_dir

  defmodule Queue do
    def enqueue(agent, envelope),
      do: Agent.get_and_update(agent, &{:ok, &1 ++ [envelope]})
  end

  setup %{tmp_dir: tmp_dir} do
    config = Config.new(snapshot_path: Path.join(tmp_dir, "routing.json"))
    router = start_supervised!({JasminEx.Routing.Router, name: nil, config: config})
    {:ok, group} = Routing.put_group(router, gid: "ops")

    for {uid, username} <- [{"u1", "alice"}, {"u2", "bob"}] do
      {:ok, _user} =
        Routing.put_user(router, uid: uid, username: username, secret: "s3cret", group: group)
    end

    {:ok, connector} = ConnectorRef.new("c1")
    {:ok, destination} = Filter.Destination.new(address: "21200000")

    {:ok, _route} =
      Routing.put_route(router,
        kind: :static,
        order: 10,
        connector: connector,
        filters: [destination]
      )

    {:ok, queue} = Agent.start_link(fn -> [] end)
    {:ok, metrics} = Metrics.start_link()
    {:ok, idempotency} = Memory.start_link()

    opts = %{
      router: router,
      queue: {Queue, queue},
      metrics: metrics,
      idempotency: Memory.store(idempotency)
    }

    %{opts: opts, queue: queue}
  end

  defp fields(overrides) do
    Map.merge(
      %{
        "username" => "alice",
        "password" => "s3cret",
        "to" => "21200000",
        "from" => "1616",
        "content" => "hello"
      },
      overrides
    )
  end

  defp post(ctx, headers, overrides \\ %{}) do
    conn = conn(:post, "/send", URI.encode_query(fields(overrides)))
    conn = put_req_header(conn, "content-type", "application/x-www-form-urlencoded")
    extra = Enum.map(headers, &{"idempotency-key", &1})
    Router.call(%{conn | req_headers: conn.req_headers ++ extra}, ctx.opts)
  end

  defp queued(ctx), do: Agent.get(ctx.queue, &length/1)

  test "without the header every request queues a new message", ctx do
    first = post(ctx, [])
    second = post(ctx, [])
    assert {first.status, second.status} == {200, 200}
    assert first.resp_body != second.resp_body
    assert queued(ctx) == 2
  end

  test "the same key returns the same id and another body is 422", ctx do
    first = post(ctx, ["order-1"])
    again = post(ctx, ["order-1"])
    reused = post(ctx, ["order-1"], %{"content" => "bye"})

    assert {first.status, again.status} == {200, 200}
    assert again.resp_body == first.resp_body
    assert {reused.status, reused.resp_body} == {422, "error:idempotency_key_reused\n"}
    assert queued(ctx) == 1
  end

  test "two users may use the same key", ctx do
    first = post(ctx, ["order-1"])
    other = post(ctx, ["order-1"], %{"username" => "bob"})
    assert other.status == 200
    assert other.resp_body != first.resp_body
    assert queued(ctx) == 2
  end

  test "accepts 1 and 255 visible ASCII bytes", ctx do
    assert post(ctx, ["!"]).status == 200
    assert post(ctx, [String.duplicate("~", 255)]).status == 200
  end

  test "surrounding whitespace is not part of the key", ctx do
    first = post(ctx, ["order-1"])
    assert first.status == 200
    assert post(ctx, [" order-1\t"]).resp_body == first.resp_body
    assert queued(ctx) == 1
  end

  test "rejects invalid headers and queues nothing", ctx do
    invalid = [
      [""],
      [String.duplicate("a", 256)],
      ["has space"],
      ["tab\tinside"],
      [" \t "],
      [<<0x7F>>],
      ["é"],
      ["one", "two"],
      ["same", "same"]
    ]

    for headers <- invalid do
      conn = post(ctx, headers)
      assert {conn.status, conn.resp_body} == {400, "error:invalid_idempotency_key\n"}
    end

    assert queued(ctx) == 0
  end

  test "invalid header is rejected with 400 even when publisher or DLR is unavailable", ctx do
    no_queue = %{ctx | opts: Map.put(ctx.opts, :queue, nil)}
    conn = post(no_queue, ["has space"])
    assert {conn.status, conn.resp_body} == {400, "error:invalid_idempotency_key\n"}

    no_dlr = %{ctx | opts: Map.delete(ctx.opts, :dlr_config)}
    conn = post(no_dlr, ["has space"], %{"dlr-url" => "http://example.com/dlr"})
    assert {conn.status, conn.resp_body} == {400, "error:invalid_idempotency_key\n"}
  end

  test "a missing store is 503 only when a key is sent", ctx do
    ctx = %{ctx | opts: Map.delete(ctx.opts, :idempotency)}
    conn = post(ctx, ["order-1"])
    assert {conn.status, conn.resp_body} == {503, "error:idempotency_unavailable\n"}
    assert post(ctx, []).status == 200
    assert queued(ctx) == 1
  end

  test "409 answers are counted in metrics together with 422", ctx do
    {Memory, server} = ctx.opts.idempotency
    assert post(ctx, ["order-1"]).status == 200
    assert post(ctx, ["order-1"], %{"content" => "bye"}).status == 422

    :sys.replace_state(server, fn records ->
      Map.new(records, fn {id, record} ->
        {id, %{record | state: :pending, lease_expires_at_ms: 99_999_999_999_999}}
      end)
    end)

    busy = post(ctx, ["order-1"])
    assert {busy.status, busy.resp_body} == {409, "error:idempotency_in_progress\n"}

    :sys.replace_state(server, fn records ->
      Map.new(records, fn {id, record} ->
        checkpoint = %{connector_id: "c1", concat: nil, reference: nil}
        {id, %{record | lease_expires_at_ms: 0, created_at_ms: 0, checkpoint: checkpoint}}
      end)
    end)

    stale = post(ctx, ["order-1"])
    assert {stale.status, stale.resp_body} == {409, "error:idempotency_unresolved\n"}

    scrape = Metrics.scrape(ctx.opts.metrics)
    assert scrape =~ ~s({endpoint="send",status="409"} 2)
    assert scrape =~ ~s({endpoint="send",status="422"} 1)
  end
end
