defmodule Electric.Integration.Http1LongPollDisconnectTest do
  @moduledoc """
  A live long poll served over HTTP/1 holds an `:existing` admission permit while it waits.
  A client that closes its connection mid-wait must give that permit back at once, as an
  HTTP/2 client's RST_STREAM already does, instead of holding it until the long-poll timeout.

  Watching the socket for that close must leave the connection as Bandit expects it: a poll
  that times out still answers on a reusable connection, bytes the client sends meanwhile
  reach the next request in order, and a stopping server still answers at once.
  """
  use ExUnit.Case, async: false

  import Support.ComponentSetup
  import Support.DbSetup
  import Support.DbStructureSetup
  import Support.IntegrationSetup

  alias Electric.Plug.Router

  @moduletag :tmp_dir

  @parked_long_poll_timeout 60_000

  setup [:with_unique_db, :with_basic_tables, :with_sql_execute]
  setup :with_complete_stack

  setup ctx do
    long_poll_timeout = Map.get(ctx, :long_poll_timeout, @parked_long_poll_timeout)
    ctx = with_electric_client(ctx, router_opts: [long_poll_timeout: long_poll_timeout])

    snapshot =
      Plug.Test.conn(:get, "/v1/shape?table=items&offset=-1")
      |> Router.call(Router.init(build_router_opts(ctx)))

    assert snapshot.status == 200
    [handle] = Plug.Conn.get_resp_header(snapshot, "electric-handle")

    registry = Electric.StackSupervisor.registry_name(ctx.stack_id)
    Map.merge(ctx, %{handle: handle, registry: registry})
  end

  @tag timeout: 30_000
  test "a client closing during a long poll releases its permit once, at once", ctx do
    %{stack_id: stack_id, server_pid: server_pid} = ctx

    telemetry_ref =
      :telemetry_test.attach_event_handlers(self(), [[:electric, :plug, :serve_shape]])

    closing = park_long_poll(ctx, 1)
    {:ok, [closing_handler]} = ThousandIsland.connection_pids(server_pid)
    staying = park_long_poll(ctx, 2)

    assert %{initial: 0, existing: 2} = Electric.AdmissionControl.get_current(stack_id)

    monitor = Process.monitor(closing_handler)
    :ok = :gen_tcp.close(closing)

    assert_receive {:DOWN, ^monitor, :process, ^closing_handler, _reason}

    assert_received {[:electric, :plug, :serve_shape], ^telemetry_ref, %{count: 1},
                     %{status: 499}}

    settle_permit_monitors()
    assert %{initial: 0, existing: 1} = Electric.AdmissionControl.get_current(stack_id)

    :gen_tcp.close(staying)
  end

  @tag long_poll_timeout: 300
  @tag timeout: 30_000
  test "a long poll that times out answers, and its connection serves the next request", ctx do
    socket = connect(ctx.port)

    :ok = :gen_tcp.send(socket, live_request(ctx))
    assert {200, %{"electric-up-to-date" => _}, _body, rest} = recv_http_response(socket, "")

    :ok = :gen_tcp.send(socket, snapshot_request())
    assert {200, %{"electric-handle" => handle}, _body, ""} = recv_http_response(socket, rest)
    assert handle == ctx.handle

    assert %{initial: 0, existing: 0} = Electric.AdmissionControl.get_current(ctx.stack_id)
    :gen_tcp.close(socket)
  end

  @tag long_poll_timeout: 2_000
  @tag timeout: 30_000
  test "a request the client pipelines during a long poll is served after it", ctx do
    socket = park_long_poll(ctx, 1)

    :ok = :gen_tcp.send(socket, snapshot_request())

    assert {200, %{"electric-up-to-date" => _}, _body, rest} = recv_http_response(socket, "")
    assert {200, %{"electric-handle" => handle}, _body, ""} = recv_http_response(socket, rest)
    assert handle == ctx.handle

    :gen_tcp.close(socket)
  end

  @tag timeout: 30_000
  test "a server stopping during a watched long poll answers it at once", ctx do
    %{stack_id: stack_id} = ctx
    socket = park_long_poll(ctx, 1)

    :ok = stop_supervised(Bandit)

    assert {200, %{"electric-up-to-date" => _}, _body, _rest} = recv_http_response(socket, "")
    assert %{initial: 0, existing: 0} = Electric.AdmissionControl.get_current(stack_id)

    :gen_tcp.close(socket)
  end

  defp park_long_poll(ctx, subscribers) do
    socket = connect(ctx.port)
    :ok = :gen_tcp.send(socket, live_request(ctx))
    wait_for_subscribers(ctx.registry, ctx.handle, subscribers)
    socket
  end

  defp connect(port) do
    {:ok, socket} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 5_000)
    socket
  end

  defp live_request(%{handle: handle}) do
    "GET /v1/shape?table=items&handle=#{handle}&offset=0_0&live=true HTTP/1.1\r\n" <>
      "Host: localhost\r\n\r\n"
  end

  defp snapshot_request do
    "GET /v1/shape?table=items&offset=-1 HTTP/1.1\r\nHost: localhost\r\n\r\n"
  end

  defp wait_for_subscribers(registry, handle, n, tries \\ 400) do
    found = length(Registry.lookup(registry, handle))

    cond do
      found >= n -> :ok
      tries > 0 -> Process.sleep(25) && wait_for_subscribers(registry, handle, n, tries - 1)
      true -> flunk("only #{found}/#{n} live requests subscribed")
    end
  end

  defp settle_permit_monitors do
    :electric_admission_control
    |> :ets.lookup_element(:monitor_shards, 2)
    |> Tuple.to_list()
    |> Enum.each(&:sys.get_state/1)
  end

  defp recv_http_response(socket, buffer) do
    {head, rest} = recv_until_headers(socket, buffer)
    [status_line | header_lines] = String.split(head, "\r\n")
    [_, status_str | _] = String.split(status_line, " ")

    headers =
      Map.new(header_lines, fn line ->
        [name, value] = String.split(line, ":", parts: 2)
        {String.downcase(String.trim(name)), String.trim(value)}
      end)

    {body, trailing} =
      cond do
        headers["transfer-encoding"] == "chunked" ->
          recv_chunked_body(socket, rest, [])

        is_binary(headers["content-length"]) ->
          len = String.to_integer(headers["content-length"])
          recv_exact_bytes(socket, rest, len)

        true ->
          {rest, ""}
      end

    {String.to_integer(status_str), headers, body, trailing}
  end

  defp recv_until_headers(socket, buffer) do
    case String.split(buffer, "\r\n\r\n", parts: 2) do
      [head, rest] ->
        {head, rest}

      [_] ->
        {:ok, chunk} = :gen_tcp.recv(socket, 0, 5_000)
        recv_until_headers(socket, buffer <> chunk)
    end
  end

  defp recv_exact_bytes(_socket, buffer, len) when byte_size(buffer) >= len do
    <<body::binary-size(^len), rest::binary>> = buffer
    {body, rest}
  end

  defp recv_exact_bytes(socket, buffer, len) do
    {:ok, chunk} = :gen_tcp.recv(socket, 0, 5_000)
    recv_exact_bytes(socket, buffer <> chunk, len)
  end

  defp recv_chunked_body(socket, buffer, acc) do
    case String.split(buffer, "\r\n", parts: 2) do
      [size_hex, rest] ->
        case size_hex |> String.trim() |> String.to_integer(16) do
          0 ->
            {"\r\n", trailing} = recv_exact_bytes(socket, rest, 2)
            {acc |> Enum.reverse() |> IO.iodata_to_binary(), trailing}

          size ->
            {chunk_and_crlf, next_rest} = recv_exact_bytes(socket, rest, size + 2)
            <<chunk::binary-size(^size), "\r\n">> = chunk_and_crlf
            recv_chunked_body(socket, next_rest, [chunk | acc])
        end

      [_] ->
        {:ok, more} = :gen_tcp.recv(socket, 0, 5_000)
        recv_chunked_body(socket, buffer <> more, acc)
    end
  end
end
