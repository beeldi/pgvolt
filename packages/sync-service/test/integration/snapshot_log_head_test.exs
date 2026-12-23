defmodule Electric.Integration.SnapshotLogHeadTest do
  use ExUnit.Case, async: false

  import Support.ComponentSetup
  import Support.DbSetup
  import Support.DbStructureSetup
  import Plug.Conn
  import Plug.Test

  alias Electric.Plug.Router

  @moduletag :tmp_dir
  setup [:with_unique_db, :with_basic_tables, :with_complete_stack]

  test "the head belongs to this shape and resumes before subsequent writes", ctx do
    :ok = Electric.StatusMonitor.wait_until_active(ctx.stack_id, timeout: 5_000)
    opts = Router.init(build_router_opts(ctx))

    get = fn params ->
      conn("GET", "/v1/shape", Map.merge(%{table: "items", log: "changes_only"}, params))
      |> put_req_header("electric-request-log-head", "true")
      |> Router.call(opts)
    end

    insert = fn value ->
      Postgrex.query!(ctx.db_conn, "INSERT INTO items VALUES (gen_random_uuid(), $1)", [value])
    end

    insert.("copied")
    initial = get.(%{offset: "-1"})
    assert [handle] = get_resp_header(initial, "electric-handle")
    assert [start] = get_resp_header(initial, "electric-offset")
    insert.("before")
    historical = get.(%{handle: handle, offset: start, live: "true"})
    assert [head] = get_resp_header(historical, "electric-offset")
    refute head == start

    page = get.(%{offset: "-1"})
    assert [%{"headers" => %{"control" => "snapshot-end"}}] = Jason.decode!(page.resp_body)
    assert [^handle] = get_resp_header(page, "electric-handle")
    assert [^start] = get_resp_header(page, "electric-offset")
    assert [^head] = get_resp_header(page, "electric-log-head")

    insert.("after")
    resumed = get.(%{handle: handle, offset: head, live: "true"})

    assert [%{"value" => %{"value" => "after"}}, %{"headers" => %{"control" => "up-to-date"}}] =
             Jason.decode!(resumed.resp_body)
  end
end
