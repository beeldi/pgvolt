defmodule Electric.Plug.PostShapeRequestsTest do
  use ExUnit.Case, async: false
  use Repatch.ExUnit

  import Plug.Test
  import Support.ComponentSetup
  import Support.DbSetup
  import Support.DbStructureSetup

  alias Electric.Plug.Router
  alias Electric.Telemetry.OpenTelemetry

  @moduletag :tmp_dir

  @secret "post-shape-test-secret"

  setup [:with_unique_db, :with_basic_tables, :with_sql_execute]
  setup :with_complete_stack

  setup ctx do
    :ok =
      Electric.StatusMonitor.wait_until_active(ctx.stack_id,
        timeout: ExUnit.configuration()[:assert_receive_timeout]
      )

    %{
      opts_off:
        Router.init(
          build_router_opts(ctx,
            allow_shape_deletion: true,
            long_poll_timeout: 5_000,
            sse_timeout: 2_000
          )
        ),
      opts_on:
        Router.init(
          build_router_opts(ctx,
            allow_shape_deletion: true,
            feature_flags: ["post_shape_requests"],
            long_poll_timeout: 5_000,
            sse_timeout: 2_000
          )
        )
    }
  end

  test "a body shape request can ask for a head with the same snapshot", %{opts_on: opts} do
    conn =
      post_shape(opts, %{table: "items", offset: "-1"},
        headers: [{"electric-request-log-head", "true"}]
      )

    assert conn.status == 200
    assert ["0_inf"] = Plug.Conn.get_resp_header(conn, "electric-log-head")
    assert ["no-store"] = Plug.Conn.get_resp_header(conn, "cache-control")
    assert [%{"headers" => %{"control" => "snapshot-end"}}] = Jason.decode!(conn.resp_body)
  end

  defp post_shape(opts, body, extra_opts \\ []) do
    path = Keyword.get(extra_opts, :path, "/v1/shape")
    content_type = Keyword.get(extra_opts, :content_type, "application/json")
    headers = Keyword.get(extra_opts, :headers, [])
    raw = if is_binary(body), do: body, else: Jason.encode!(body)

    conn = conn("POST", path, raw)

    conn =
      case content_type do
        nil -> conn
        ct -> Plug.Conn.put_req_header(conn, "content-type", ct)
      end

    conn =
      Enum.reduce(headers, conn, fn {k, v}, acc ->
        Plug.Conn.put_req_header(acc, k, v)
      end)

    Router.call(conn, opts)
  end

  defp get_shape(opts, query_params, headers \\ []) do
    conn =
      Enum.reduce(headers, conn("GET", "/v1/shape", query_params), fn {k, v}, acc ->
        Plug.Conn.put_req_header(acc, k, v)
      end)

    Router.call(conn, opts)
  end

  describe "GET and POST parity" do
    @tag with_sql: [
           """
           CREATE TABLE employees (
             id BIGINT PRIMARY KEY,
             firm_id BIGINT NOT NULL,
             division_id BIGINT NOT NULL,
             name TEXT NOT NULL,
             role TEXT NOT NULL,
             title_en TEXT GENERATED ALWAYS AS (name || ':en') STORED
           )
           """,
           "INSERT INTO employees (id, firm_id, division_id, name, role) VALUES (1, 10, 100, 'Alice', 'eng')",
           "INSERT INTO employees (id, firm_id, division_id, name, role) VALUES (2, 10, 101, 'Bob', 'ops')",
           "INSERT INTO employees (id, firm_id, division_id, name, role) VALUES (3, 20, 200, 'Cara', 'eng')"
         ]
    test "deduplicates shape handles across POST and GET",
         %{opts_on: opts, opts_off: opts_off} do
      # Flag OFF rejects body-only shape requests cleanly.
      off_conn =
        post_shape(opts_off, %{
          "table" => "employees",
          "where" => "firm_id = $1 AND division_id IN (100, 101)",
          "params" => %{"1" => "10"},
          "columns" => "id,name",
          "replica" => "full",
          "offset" => "-1"
        })

      assert off_conn.status == 400

      # Create shape via POST with comma-separated columns string.
      post_conn =
        post_shape(opts, %{
          "table" => "employees",
          "where" => "firm_id = $1 AND division_id IN (100, 101)",
          "params" => %{"1" => "10"},
          "columns" => "id,name",
          "replica" => "full",
          "experimental_compaction" => false,
          "offset" => "-1"
        })

      assert post_conn.status == 200
      assert [post_handle] = Plug.Conn.get_resp_header(post_conn, "electric-handle")
      assert Plug.Conn.get_resp_header(post_conn, "cache-control") == ["no-store"]
      assert Plug.Conn.get_resp_header(post_conn, "surrogate-control") == ["no-store"]

      post_rows =
        post_conn.resp_body
        |> Jason.decode!()
        |> Enum.filter(&Map.has_key?(&1, "value"))
        |> Enum.map(& &1["value"])
        |> Enum.sort_by(& &1["id"])

      assert post_rows == [
               %{"id" => "1", "name" => "Alice"},
               %{"id" => "2", "name" => "Bob"}
             ]

      # Equivalent POST using a JSON array for `columns` gets the identical handle.
      post_array_conn =
        post_shape(opts, %{
          "table" => "employees",
          "where" => "firm_id = $1 AND division_id IN (100, 101)",
          "params" => %{"1" => "10"},
          "columns" => ["id", "name"],
          "replica" => "full",
          "experimental_compaction" => "false",
          "offset" => "-1"
        })

      assert post_array_conn.status == 200
      assert Plug.Conn.get_resp_header(post_array_conn, "electric-handle") == [post_handle]

      # Equivalent GET request gets the exact same shape handle.
      get_conn =
        get_shape(opts, %{
          "table" => "employees",
          "where" => "firm_id = $1 AND division_id IN (100, 101)",
          "params" => %{"1" => "10"},
          "columns" => "id,name",
          "replica" => "full",
          "experimental_compaction" => "false",
          "offset" => "-1"
        })

      assert get_conn.status == 200
      assert Plug.Conn.get_resp_header(get_conn, "electric-handle") == [post_handle]

      # Reverse direction: GET-created shape with locale projection is deduplicated by POST.
      get_locale =
        get_shape(opts, %{
          "table" => "employees",
          "where" => "firm_id = 10",
          "columns" => "id,name",
          "locale" => "en",
          "localized_columns" => "name",
          "offset" => "-1"
        })

      assert get_locale.status == 200
      assert [locale_handle] = Plug.Conn.get_resp_header(get_locale, "electric-handle")

      post_locale =
        post_shape(opts, %{
          "table" => "employees",
          "where" => "firm_id = 10",
          "columns" => ["id", "name"],
          "locale" => "en",
          "localized_columns" => ["name"],
          "offset" => "-1"
        })

      assert post_locale.status == 200
      assert Plug.Conn.get_resp_header(post_locale, "electric-handle") == [locale_handle]
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'initial-1')"
         ]
    test "supports snapshot, catch-up, live, SSE, subset, 409, and delete",
         %{opts_on: opts, db_conn: db_conn} do
      # 1. Initial snapshot via POST
      snap =
        post_shape(opts, %{
          "table" => "items",
          "where" => "value LIKE 'initial-%' OR value LIKE 'live-%'",
          "offset" => "-1"
        })

      assert snap.status == 200
      assert [handle] = Plug.Conn.get_resp_header(snap, "electric-handle")
      assert [snap_offset] = Plug.Conn.get_resp_header(snap, "electric-offset")
      assert Plug.Conn.get_resp_header(snap, "cache-control") == ["no-store"]
      assert Plug.Conn.get_resp_header(snap, "surrogate-control") == ["no-store"]

      assert [
               %{"value" => %{"value" => "initial-1"}},
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = Jason.decode!(snap.resp_body)

      # Advance to up-to-date before live polling
      up_to_date =
        post_shape(opts, %{
          "table" => "items",
          "where" => "value LIKE 'initial-%' OR value LIKE 'live-%'",
          "handle" => handle,
          "offset" => snap_offset
        })

      assert up_to_date.status == 200
      assert [offset] = Plug.Conn.get_resp_header(up_to_date, "electric-offset")
      assert [%{"headers" => %{"control" => "up-to-date"}}] = Jason.decode!(up_to_date.resp_body)

      # 2. Live long-poll via POST receives a real-time INSERT
      live_task =
        Task.async(fn ->
          post_shape(opts, %{
            "table" => "items",
            "where" => "value LIKE 'initial-%' OR value LIKE 'live-%'",
            "handle" => handle,
            "offset" => offset,
            "live" => true,
            "cursor" => "1"
          })
        end)

      # Insert a non-matching row and a matching row
      Postgrex.query!(db_conn, "INSERT INTO items VALUES (gen_random_uuid(), 'other')", [])
      Postgrex.query!(db_conn, "INSERT INTO items VALUES (gen_random_uuid(), 'live-1')", [])

      live_conn = Task.await(live_task, ExUnit.configuration()[:assert_receive_timeout])
      assert live_conn.status == 200
      assert [live_offset] = Plug.Conn.get_resp_header(live_conn, "electric-offset")
      assert [cursor] = Plug.Conn.get_resp_header(live_conn, "electric-cursor")
      assert String.to_integer(cursor) > 1
      assert Plug.Conn.get_resp_header(live_conn, "cache-control") == ["no-store"]
      assert Plug.Conn.get_resp_header(live_conn, "surrogate-control") == ["no-store"]

      assert [
               %{"headers" => %{"operation" => "insert"}, "value" => %{"value" => "live-1"}},
               %{"headers" => %{"control" => "up-to-date"}}
             ] = Jason.decode!(live_conn.resp_body)

      # 3. Catch-up via POST after another INSERT
      Postgrex.query!(db_conn, "INSERT INTO items VALUES (gen_random_uuid(), 'live-2')", [])

      # Wait for the insert to reach the shape via live poll, then read catch-up from live_offset
      wait_live =
        post_shape(opts, %{
          "table" => "items",
          "where" => "value LIKE 'initial-%' OR value LIKE 'live-%'",
          "handle" => handle,
          "offset" => live_offset,
          "live" => true
        })

      assert wait_live.status == 200

      catchup =
        post_shape(opts, %{
          "table" => "items",
          "where" => "value LIKE 'initial-%' OR value LIKE 'live-%'",
          "handle" => handle,
          "offset" => live_offset
        })

      assert catchup.status == 200
      assert [catchup_offset] = Plug.Conn.get_resp_header(catchup, "electric-offset")

      assert [
               %{"headers" => %{"operation" => "insert"}, "value" => %{"value" => "live-2"}},
               %{"headers" => %{"control" => "up-to-date"}}
             ] = Jason.decode!(catchup.resp_body)

      # 3b. wait_for_lsn parity (both integer and decimal string) and source_positions gate (426)
      for wait_val <- [0, "0"] do
        lsn_conn =
          post_shape(opts, %{
            "table" => "items",
            "where" => "value LIKE 'initial-%' OR value LIKE 'live-%'",
            "handle" => handle,
            "offset" => catchup_offset,
            "wait_for_lsn" => wait_val
          })

        assert lsn_conn.status == 200

        assert [%{"headers" => %{"control" => "up-to-date", "covered_lsn" => covered_lsn}}] =
                 Jason.decode!(lsn_conn.resp_body)

        assert is_binary(covered_lsn)
      end

      xid_conn =
        post_shape(opts, %{
          "table" => "items",
          "offset" => "-1",
          "source_positions" => "full_xid"
        })

      assert xid_conn.status == 426
      assert Plug.Conn.get_resp_header(xid_conn, "cache-control") == ["no-store"]
      assert Plug.Conn.get_resp_header(xid_conn, "surrogate-control") == ["no-store"]

      # 4. Live SSE via POST
      sse_task =
        Task.async(fn ->
          post_shape(opts, %{
            "table" => "items",
            "where" => "value LIKE 'initial-%' OR value LIKE 'live-%'",
            "handle" => handle,
            "offset" => catchup_offset,
            "live" => true,
            "live_sse" => true
          })
        end)

      Postgrex.query!(db_conn, "INSERT INTO items VALUES (gen_random_uuid(), 'live-3')", [])
      sse_conn = Task.await(sse_task, ExUnit.configuration()[:assert_receive_timeout])
      assert sse_conn.status == 200
      assert Plug.Conn.get_resp_header(sse_conn, "content-type") == ["text/event-stream"]
      assert Plug.Conn.get_resp_header(sse_conn, "cache-control") == ["no-store"]
      assert Plug.Conn.get_resp_header(sse_conn, "surrogate-control") == ["no-store"]
      assert sse_conn.resp_body =~ "live-3"

      # 5. Nested subset snapshot via POST body-shape request
      subset_conn =
        post_shape(opts, %{
          "table" => "items",
          "where" => "value LIKE 'initial-%' OR value LIKE 'live-%'",
          "offset" => "-1",
          "subset" => %{
            "where" => "value = $1",
            "params" => %{"1" => "live-2"},
            "limit" => 1,
            "order_by" => "value ASC"
          }
        })

      assert subset_conn.status == 200
      assert Plug.Conn.get_resp_header(subset_conn, "electric-snapshot") == ["true"]
      assert Plug.Conn.get_resp_header(subset_conn, "cache-control") == ["no-store"]
      assert Plug.Conn.get_resp_header(subset_conn, "surrogate-control") == ["no-store"]

      assert %{"data" => [%{"value" => %{"value" => "live-2"}}]} =
               Jason.decode!(subset_conn.resp_body)

      # 6. DELETE shape by handle and verify POST returns 409 must-refetch with no-store
      delete_conn = Router.call(conn("DELETE", "/v1/shape?handle=#{handle}"), opts)
      assert delete_conn.status == 202

      stale_conn =
        post_shape(opts, %{
          "table" => "items",
          "where" => "value LIKE 'initial-%' OR value LIKE 'live-%'",
          "handle" => handle,
          "offset" => catchup_offset
        })

      assert stale_conn.status == 409

      assert [%{"headers" => %{"control" => "must-refetch"}}] =
               Jason.decode!(stale_conn.resp_body)

      assert Plug.Conn.get_resp_header(stale_conn, "cache-control") == ["no-store"]
      assert Plug.Conn.get_resp_header(stale_conn, "surrogate-control") == ["no-store"]
    end
  end

  describe "authentication and origin parity with GET" do
    @tag with_sql: ["INSERT INTO items VALUES (gen_random_uuid(), 'secret-row')"]
    test "enforces ELECTRIC_SECRET and CORS/Origin headers identically to GET", ctx do
      opts =
        Router.init(
          build_router_opts(ctx,
            feature_flags: ["post_shape_requests"],
            secret: @secret
          )
        )

      body = %{"table" => "items", "offset" => "-1"}

      # Unauthenticated POST rejected 401
      assert post_shape(opts, body).status == 401

      # Wrong bearer rejected 401
      assert post_shape(opts, body, headers: [{"authorization", "Bearer wrong"}]).status == 401

      # Secret in JSON body alone is NOT accepted
      assert post_shape(opts, Map.put(body, "secret", @secret)).status == 401

      # Valid Bearer header succeeds and preserves Origin/Vary parity with GET
      bearer_conn =
        post_shape(opts, body,
          headers: [
            {"authorization", "Bearer #{@secret}"},
            {"origin", "https://app.example.test"}
          ]
        )

      assert bearer_conn.status == 200

      assert Plug.Conn.get_resp_header(bearer_conn, "access-control-allow-origin") == [
               "https://app.example.test"
             ]

      assert [vary] = Plug.Conn.get_resp_header(bearer_conn, "vary")
      assert vary =~ "authorization"
      assert vary =~ "origin"

      # Valid query secret also works (auth-only query param does not conflict with body shape)
      query_secret_conn = post_shape(opts, body, path: "/v1/shape?secret=#{@secret}")
      assert query_secret_conn.status == 200
    end

    @tag with_sql: [
           """
           CREATE TABLE mixed_employees (
             id BIGINT PRIMARY KEY,
             "MixedName" TEXT NOT NULL,
             division_id BIGINT NOT NULL
           )
           """,
           ~s|INSERT INTO mixed_employees (id, "MixedName", division_id) VALUES (1, 'Alice', 10)|,
           ~s|INSERT INTO mixed_employees (id, "MixedName", division_id) VALUES (2, 'Bob', 20)|
         ]
    test "matches GET handles across quoted cols, queryable cols, changes_only, compaction, full_xid, and legacy subset POST",
         ctx do
      Electric.StackConfig.put(ctx.stack_id, :full_xid_source_positions_ready, true)
      Electric.StackConfig.put(ctx.stack_id, :full_xid_source_generation, "gen-post-parity")

      opts =
        Router.init(
          build_router_opts(ctx,
            allow_shape_deletion: true,
            feature_flags: ["post_shape_requests", "full_xid_source_positions"],
            long_poll_timeout: 5_000,
            sse_timeout: 1_000
          )
        )

      # 1. Mixed-case column: POST literal array ["id", "MixedName"] == POST "\"MixedName\"" == GET columns="id","MixedName"
      get_quoted =
        get_shape(opts, %{
          "table" => "mixed_employees",
          "columns" => ~s("id","MixedName"),
          "offset" => "-1"
        })

      assert get_quoted.status == 200
      [quoted_handle] = Plug.Conn.get_resp_header(get_quoted, "electric-handle")

      post_array =
        post_shape(opts, %{
          "table" => "mixed_employees",
          "columns" => ["id", "MixedName"],
          "offset" => "-1"
        })

      assert post_array.status == 200
      assert Plug.Conn.get_resp_header(post_array, "electric-handle") == [quoted_handle]
      assert Plug.Conn.get_resp_header(post_array, "etag") == []

      post_quoted_str =
        post_shape(opts, %{
          "table" => "mixed_employees",
          "columns" => ~s("id","MixedName"),
          "offset" => "-1"
        })

      assert post_quoted_str.status == 200
      assert Plug.Conn.get_resp_header(post_quoted_str, "electric-handle") == [quoted_handle]

      # Unquoted identifier string folds to lowercase ("mixedname"), matching GET's 400.
      get_unquoted =
        get_shape(opts, %{
          "table" => "mixed_employees",
          "columns" => "id,MixedName",
          "offset" => "-1"
        })

      post_unquoted =
        post_shape(opts, %{
          "table" => "mixed_employees",
          "columns" => "id,MixedName",
          "offset" => "-1"
        })

      assert get_unquoted.status == 400
      assert post_unquoted.status == 400

      # 2. Paired GET vs POST handles for queryable_columns, log=changes_only, experimental_compaction=true, source_positions=full_xid
      for extra <- [
            %{"queryable_columns" => "id,division_id"},
            %{"log" => "changes_only"},
            %{"experimental_compaction" => "true"},
            %{"source_positions" => "full_xid"}
          ] do
        get_base = Map.merge(%{"table" => "mixed_employees", "offset" => "-1"}, extra)
        post_base = Map.merge(%{"table" => "mixed_employees", "offset" => "-1"}, extra)

        g = get_shape(opts, get_base)
        p = post_shape(opts, post_base)

        assert g.status == 200
        assert p.status == 200

        assert Plug.Conn.get_resp_header(p, "electric-handle") ==
                 Plug.Conn.get_resp_header(g, "electric-handle")

        if extra["source_positions"] == "full_xid" do
          assert Plug.Conn.get_resp_header(p, "electric-source-positions") ==
                   Plug.Conn.get_resp_header(g, "electric-source-positions")

          assert Plug.Conn.get_resp_header(p, "electric-source-generation") ==
                   Plug.Conn.get_resp_header(g, "electric-source-generation")
        end
      end

      # 3. experimental_live_sse alias + wait_for_lsn parity
      [offset] = Plug.Conn.get_resp_header(post_array, "electric-offset")

      wait_conn =
        post_shape(opts, %{
          "table" => "mixed_employees",
          "columns" => ["id", "MixedName"],
          "offset" => offset,
          "handle" => quoted_handle,
          "wait_for_lsn" => "0"
        })

      assert wait_conn.status == 200

      sse_conn =
        post_shape(opts, %{
          "table" => "mixed_employees",
          "columns" => ["id", "MixedName"],
          "offset" => offset,
          "handle" => quoted_handle,
          "live" => true,
          "experimental_live_sse" => true
        })

      assert sse_conn.status == 200
      assert ["text/event-stream" <> _] = Plug.Conn.get_resp_header(sse_conn, "content-type")
      assert Plug.Conn.get_resp_header(sse_conn, "cache-control") == ["no-store"]

      # 4. Flag ON legacy URL-pinned subset POST succeeds end-to-end.
      legacy_subset_conn =
        post_shape(
          opts,
          %{"where" => "division_id = 10", "order_by" => "id", "limit" => 10},
          path: "/v1/shape?table=mixed_employees&offset=-1"
        )

      assert legacy_subset_conn.status == 200
      assert Plug.Conn.get_resp_header(legacy_subset_conn, "electric-snapshot") == ["true"]

      assert %{"data" => [%{"value" => %{"id" => "1", "MixedName" => "Alice"}}]} =
               Jason.decode!(legacy_subset_conn.resp_body)
    end
  end

  describe "Bandit wire test" do
    @tag with_sql: [
           """
           CREATE TABLE employees (
             id BIGINT PRIMARY KEY,
             firm_id BIGINT NOT NULL,
             division_id BIGINT NOT NULL,
             c01 TEXT, c02 TEXT, c03 TEXT, c04 TEXT, c05 TEXT,
             c06 TEXT, c07 TEXT, c08 TEXT, c09 TEXT, c10 TEXT,
             c11 TEXT, c12 TEXT, c13 TEXT, c14 TEXT, c15 TEXT,
             c16 TEXT, c17 TEXT, c18 TEXT, c19 TEXT, c20 TEXT
           )
           """,
           "INSERT INTO employees (id, firm_id, division_id, c01) VALUES (1, 7, 1, 'matched')",
           "INSERT INTO employees (id, firm_id, division_id, c01) VALUES (2, 7, 999999, 'excluded')"
         ]
    test "serves >32 KiB POST while GET fails 414 and oversized body fails 413",
         ctx do
      router_opts =
        build_router_opts(ctx,
          feature_flags: ["post_shape_requests"],
          secret: @secret,
          max_shape_request_body_bytes: 65_536
        )

      # Start Bandit with its default 10,000-byte max_request_line_length (NOT raised).
      bandit_id = {__MODULE__, :bandit, make_ref()}

      bandit_pid =
        start_supervised!(
          {Bandit,
           plug: {Router, router_opts},
           port: 0,
           ip: :loopback,
           startup_log: false,
           thousand_island_options: []},
          id: bandit_id
        )

      {:ok, {_ip, port}} = ThousandIsland.listener_info(bandit_pid)

      # Build a >36 KiB WHERE predicate + explicit column list that easily exceeds 32 KiB.
      division_ids = Enum.map_join(1..4_000, ",", &Integer.to_string/1)
      padding = String.duplicate(" ", 16_000)
      large_where = "firm_id = 7 AND division_id IN (#{division_ids})#{padding}"
      assert byte_size(large_where) > 32_768

      columns =
        (["id", "firm_id", "division_id"] ++
           Enum.map(1..20, &"c#{String.pad_leading(Integer.to_string(&1), 2, "0")}"))
        |> Enum.join(",")

      # 1. GET with the >36 KiB payload fails with Bandit 414 URI Too Long.
      get_query =
        URI.encode_query(%{
          "table" => "employees",
          "where" => large_where,
          "columns" => columns,
          "offset" => "-1"
        })

      {get_status, _get_headers, _get_body} =
        raw_http_request(
          port,
          "GET /v1/shape?#{get_query} HTTP/1.1\r\n" <>
            "Host: localhost\r\n" <>
            "Authorization: Bearer #{@secret}\r\n" <>
            "Connection: close\r\n\r\n"
        )

      assert get_status == 414

      # 2. Exact same >36 KiB payload over POST /v1/shape succeeds with HTTP 200.
      post_payload =
        Jason.encode!(%{
          "table" => "employees",
          "where" => large_where,
          "columns" => columns,
          "offset" => "-1"
        })

      assert byte_size(post_payload) > 32_768

      {post_status, post_headers, post_body} =
        raw_http_request(
          port,
          "POST /v1/shape HTTP/1.1\r\n" <>
            "Host: localhost\r\n" <>
            "Authorization: Bearer #{@secret}\r\n" <>
            "Content-Type: application/json\r\n" <>
            "Content-Length: #{byte_size(post_payload)}\r\n" <>
            "Connection: close\r\n\r\n" <>
            post_payload
        )

      assert post_status == 200
      assert post_headers["cache-control"] == "no-store"
      assert post_headers["surrogate-control"] == "no-store"
      assert is_binary(post_headers["electric-handle"])

      decoded = Jason.decode!(post_body)
      rows = Enum.filter(decoded, &Map.has_key?(&1, "value"))
      assert [%{"value" => %{"id" => "1", "c01" => "matched"}}] = rows

      # 3. Body exceeding max_shape_request_body_bytes (65_536) fails with HTTP 413.
      too_large_payload =
        Jason.encode!(%{
          "table" => "employees",
          "where" => "firm_id = 7" <> String.duplicate(" ", 70_000),
          "offset" => "-1"
        })

      {large_status, large_headers, large_body} =
        raw_http_request(
          port,
          "POST /v1/shape HTTP/1.1\r\n" <>
            "Host: localhost\r\n" <>
            "Authorization: Bearer #{@secret}\r\n" <>
            "Content-Type: application/json\r\n" <>
            "Content-Length: #{byte_size(too_large_payload)}\r\n" <>
            "Connection: close\r\n\r\n" <>
            too_large_payload
        )

      assert large_status == 413
      assert large_headers["cache-control"] == "no-store"
      assert large_headers["connection"] == "close"
      assert %{"error" => "Request body too large"} = Jason.decode!(large_body)

      :ok = stop_supervised(bandit_id)
    end

    @tag with_sql: ["INSERT INTO items VALUES (gen_random_uuid(), 'framing-row')"]
    test "enforces exact limit-1, limit, limit+1 across Content-Length, chunked, and keep-alive",
         ctx do
      limit = 4_096

      router_opts =
        build_router_opts(ctx,
          feature_flags: ["post_shape_requests"],
          secret: @secret,
          max_shape_request_body_bytes: limit
        )

      bandit_id = {__MODULE__, :bandit_framing, make_ref()}

      bandit_pid =
        start_supervised!(
          {Bandit,
           plug: {Router, router_opts},
           port: 0,
           ip: :loopback,
           startup_log: false,
           thousand_island_options: []},
          id: bandit_id
        )

      {:ok, {_ip, port}} = ThousandIsland.listener_info(bandit_pid)

      exact_payload = fn target_bytes ->
        prefix = ~s({"table":"items","offset":"-1","where":"true)
        suffix = ~s("})
        pad_len = target_bytes - byte_size(prefix) - byte_size(suffix)
        payload = prefix <> String.duplicate(" ", pad_len) <> suffix
        assert byte_size(payload) == target_bytes
        payload
      end

      # 1. Fixed-length Content-Length: limit - 1 (200), limit (200), limit + 1 (413 + close)
      for {size, expected_status} <- [{limit - 1, 200}, {limit, 200}, {limit + 1, 413}] do
        payload = exact_payload.(size)

        {status, headers, _body} =
          raw_http_request(
            port,
            "POST /v1/shape HTTP/1.1\r\n" <>
              "Host: localhost\r\n" <>
              "Authorization: Bearer #{@secret}\r\n" <>
              "Content-Type: application/json\r\n" <>
              "Content-Length: #{byte_size(payload)}\r\n" <>
              "Connection: close\r\n\r\n" <>
              payload
          )

        assert status == expected_status
        assert headers["cache-control"] == "no-store"
        assert headers["surrogate-control"] == "no-store"

        if expected_status == 413 do
          assert headers["connection"] == "close"
        end
      end

      # 2. Chunked Transfer-Encoding: limit - 1 (200), limit (200), limit + 1 (413 + close)
      for {size, expected_status} <- [{limit - 1, 200}, {limit, 200}, {limit + 1, 413}] do
        payload = exact_payload.(size)
        chunked = encode_chunked_body(payload, 64)

        {status, headers, _body} =
          raw_http_request(
            port,
            "POST /v1/shape HTTP/1.1\r\n" <>
              "Host: localhost\r\n" <>
              "Authorization: Bearer #{@secret}\r\n" <>
              "Content-Type: application/json\r\n" <>
              "Transfer-Encoding: chunked\r\n" <>
              "Connection: close\r\n\r\n" <>
              chunked
          )

        assert status == expected_status
        assert headers["cache-control"] == "no-store"
        assert headers["surrogate-control"] == "no-store"

        if expected_status == 413 do
          assert headers["connection"] == "close"
        end
      end

      # 3. Keep-alive socket: two valid body POSTs succeed back-to-back, then 415 closes cleanly.
      {:ok, socket} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false], 5_000)

      try do
        small = Jason.encode!(%{"table" => "items", "offset" => "-1"})

        keep_alive_req =
          "POST /v1/shape HTTP/1.1\r\n" <>
            "Host: localhost\r\n" <>
            "Authorization: Bearer #{@secret}\r\n" <>
            "Content-Type: application/json\r\n" <>
            "Content-Length: #{byte_size(small)}\r\n\r\n" <>
            small

        :ok = :gen_tcp.send(socket, keep_alive_req)
        {status1, headers1, _body1, rest1} = recv_http_response(socket, "")
        assert status1 == 200
        assert headers1["cache-control"] == "no-store"

        :ok = :gen_tcp.send(socket, keep_alive_req)
        {status2, headers2, _body2, rest2} = recv_http_response(socket, rest1)
        assert status2 == 200
        assert headers2["electric-handle"] == headers1["electric-handle"]

        bad_ct_req =
          "POST /v1/shape HTTP/1.1\r\n" <>
            "Host: localhost\r\n" <>
            "Authorization: Bearer #{@secret}\r\n" <>
            "Content-Type: text/plain\r\n" <>
            "Content-Length: #{byte_size(small)}\r\n\r\n" <>
            small

        :ok = :gen_tcp.send(socket, bad_ct_req)
        {status3, headers3, _body3, _rest3} = recv_http_response(socket, rest2)
        assert status3 == 415
        assert headers3["connection"] == "close"
        assert {:error, :closed} == :gen_tcp.recv(socket, 0, 1_000)
      after
        :gen_tcp.close(socket)
      end

      # 4. Real Bandit HTTP/1 body read timeout returns 408 JSON with no-store and Connection: close.
      Application.put_env(:electric, :shape_request_body_read_timeout_ms, 150)
      on_exit(fn -> Application.delete_env(:electric, :shape_request_body_read_timeout_ms) end)

      {:ok, slow_socket} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false], 5_000)

      try do
        partial = ~s({"table":"items")

        :ok =
          :gen_tcp.send(
            slow_socket,
            "POST /v1/shape HTTP/1.1\r\n" <>
              "Host: localhost\r\n" <>
              "Authorization: Bearer #{@secret}\r\n" <>
              "Content-Type: application/json\r\n" <>
              "Content-Length: 64\r\n\r\n" <>
              partial
          )

        {timeout_status, timeout_headers, timeout_body, _rest} =
          recv_http_response(slow_socket, "")

        assert timeout_status == 408
        assert timeout_headers["cache-control"] == "no-store"
        assert timeout_headers["surrogate-control"] == "no-store"
        assert timeout_headers["connection"] == "close"
        assert %{"error" => "Request body read timed out"} = Jason.decode!(timeout_body)
      after
        :gen_tcp.close(slow_socket)
      end

      # 5. Adversarial HTTP/1 chunked trickle is cut off by the absolute deadline watchdog
      #    (surviving a ServeWatchdog restart) and emits body-read reap telemetry without
      #    incrementing response-write reap telemetry, reclaiming its permit BEFORE client close.
      reclaim_handler_id = {__MODULE__, :reclaim_watchdog, make_ref()}
      body_reap_handler_id = {__MODULE__, :body_reap_watchdog, make_ref()}
      write_reap_handler_id = {__MODULE__, :write_reap_watchdog, make_ref()}
      test_pid = self()
      stack_id = ctx.stack_id

      :ok =
        :telemetry.attach(
          reclaim_handler_id,
          [:electric, :admission_control, :reclaim],
          fn _event, measurements, metadata, _config ->
            if metadata.stack_id == stack_id do
              send(test_pid, {:admission_reclaim, measurements})
            end
          end,
          nil
        )

      :ok =
        :telemetry.attach(
          body_reap_handler_id,
          [:electric, :plug, :body_shape_request, :reaped],
          fn _event, measurements, metadata, _config ->
            if metadata.stack_id == stack_id do
              send(test_pid, {:body_read_reaped, measurements})
            end
          end,
          nil
        )

      :ok =
        :telemetry.attach(
          write_reap_handler_id,
          [:electric, :plug, :serve_shape, :reaped],
          fn _event, measurements, metadata, _config ->
            if metadata.stack_id == stack_id do
              send(test_pid, {:serve_write_reaped, measurements})
            end
          end,
          nil
        )

      on_exit(fn ->
        :telemetry.detach(reclaim_handler_id)
        :telemetry.detach(body_reap_handler_id)
        :telemetry.detach(write_reap_handler_id)
      end)

      {:ok, trickle_socket} =
        :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false], 5_000)

      try do
        watchdog_pid = Electric.Shapes.Api.ServeWatchdog.resolve(stack_id)
        assert is_pid(watchdog_pid)
        watchdog_monitor = Process.monitor(watchdog_pid)

        :ok =
          :gen_tcp.send(
            trickle_socket,
            "POST /v1/shape HTTP/1.1\r\n" <>
              "Host: localhost\r\n" <>
              "Authorization: Bearer #{@secret}\r\n" <>
              "Content-Type: application/json\r\n" <>
              "Transfer-Encoding: chunked\r\n\r\n"
          )

        started_at = System.monotonic_time(:millisecond)

        result =
          Enum.reduce_while(1..40, :still_open, fn step, _acc ->
            # Kill ServeWatchdog mid-read on step 2 and observe it exit to prove
            # the body-read deadline survives a ServeWatchdog restart.
            if step == 2 do
              Process.exit(watchdog_pid, :kill)
              assert_receive {:DOWN, ^watchdog_monitor, :process, ^watchdog_pid, :killed}, 500
            end

            case :gen_tcp.send(trickle_socket, "1\r\n \r\n") do
              :ok ->
                case :gen_tcp.recv(trickle_socket, 0, 25) do
                  {:error, :timeout} -> {:cont, :still_open}
                  {:error, :closed} -> {:halt, :closed}
                  {:ok, data} -> {:halt, {:response, data}}
                end

              {:error, _reason} ->
                {:halt, :closed}
            end
          end)

        elapsed_ms = System.monotonic_time(:millisecond) - started_at
        assert result == :closed
        assert elapsed_ms < 1_000
        # Reclaim & body-read reap must fire while the client still holds the socket open.
        assert_receive {:admission_reclaim, %{existing: 1}}, 1_000
        assert_receive {:body_read_reaped, %{count: 1}}, 1_000
        refute_receive {:serve_write_reaped, _}, 50
        wait_for_zero_permits!(ctx.stack_id)
      after
        :gen_tcp.close(trickle_socket)
      end

      # 6. HTTP/2 (h2c) sub-MinRate trickle hits Bandit HTTP/2's read_timeout cleanly -> 408
      #    with no-store and NO forbidden `connection: close` header.
      {:ok, h2_408_conn} = Mint.HTTP2.connect(:http, "127.0.0.1", port)
      h2_408_socket = Mint.HTTP2.get_socket(h2_408_conn)

      try do
        {:ok, h2_408_conn, req_ref} =
          Mint.HTTP2.request(
            h2_408_conn,
            "POST",
            "/v1/shape",
            [
              {"authorization", "Bearer #{@secret}"},
              {"content-type", "application/json"}
            ],
            :stream
          )

        {h2_408_conn, h2_408_status, h2_408_headers} =
          Enum.reduce_while(1..40, {h2_408_conn, nil, []}, fn _,
                                                              {conn_acc, status_acc, hdrs_acc} ->
            case Mint.HTTP2.stream_request_body(conn_acc, req_ref, " ") do
              {:ok, conn_acc} ->
                receive do
                  msg
                  when elem(msg, 0) in [:tcp, :tcp_closed, :tcp_error] and
                         elem(msg, 1) == h2_408_socket ->
                    {:ok, conn_acc, responses} = Mint.HTTP2.stream(conn_acc, msg)

                    next_status =
                      Enum.find_value(responses, status_acc, fn
                        {:status, ^req_ref, s} -> s
                        _ -> nil
                      end)

                    next_hdrs =
                      Enum.find_value(responses, hdrs_acc, fn
                        {:headers, ^req_ref, h} -> h
                        _ -> nil
                      end)

                    if Enum.any?(responses, &match?({:done, ^req_ref}, &1)) do
                      {:halt, {conn_acc, next_status, next_hdrs}}
                    else
                      {:cont, {conn_acc, next_status, next_hdrs}}
                    end
                after
                  25 -> {:cont, {conn_acc, status_acc, hdrs_acc}}
                end

              {:error, conn_acc, _reason} ->
                {:halt, {conn_acc, status_acc, hdrs_acc}}
            end
          end)

        h2_hdr_map = Map.new(h2_408_headers)
        assert h2_408_status == 408
        assert h2_hdr_map["cache-control"] == "no-store"
        assert h2_hdr_map["surrogate-control"] == "no-store"
        refute Map.has_key?(h2_hdr_map, "connection")
        wait_for_zero_permits!(ctx.stack_id)
        {:ok, _} = Mint.HTTP2.close(h2_408_conn)
      rescue
        e ->
          _ = Mint.HTTP2.close(h2_408_conn)
          reraise e, __STACKTRACE__
      end

      # 7. Adversarial HTTP/2 (h2c) >= MinRate DATA-frame trickle (32 B / 25 ms = 1,280 B/s,
      #    which continuously extends Bandit HTTP/2's internal deadline) is cut off by
      #    ServeWatchdog (RST_STREAM) and reclaims its admission permit BEFORE client close.
      {:ok, h2_conn} = Mint.HTTP2.connect(:http, "127.0.0.1", port)
      h2_socket = Mint.HTTP2.get_socket(h2_conn)
      # A frame from step 6's closed connection can arrive late. Mint answers `:unknown` for a
      # message from another socket, so the loop below only takes its own socket's messages.
      send(self(), {:tcp, h2_408_socket, <<>>})

      try do
        {:ok, h2_conn, req_ref} =
          Mint.HTTP2.request(
            h2_conn,
            "POST",
            "/v1/shape",
            [
              {"authorization", "Bearer #{@secret}"},
              {"content-type", "application/json"}
            ],
            :stream
          )

        h2_started_at = System.monotonic_time(:millisecond)

        {h2_conn, h2_outcome} =
          Enum.reduce_while(1..40, {h2_conn, :still_open}, fn _, {conn_acc, _} ->
            case Mint.HTTP2.stream_request_body(conn_acc, req_ref, String.duplicate(" ", 32)) do
              {:ok, conn_acc} ->
                receive do
                  msg
                  when elem(msg, 0) in [:tcp, :tcp_closed, :tcp_error] and
                         elem(msg, 1) == h2_socket ->
                    case Mint.HTTP2.stream(conn_acc, msg) do
                      {:ok, conn_acc, responses} ->
                        case Enum.find(responses, &match?({:error, ^req_ref, _}, &1)) do
                          {:error, ^req_ref, reason} -> {:halt, {conn_acc, {:rst_stream, reason}}}
                          nil -> {:cont, {conn_acc, :still_open}}
                        end

                      {:error, conn_acc, reason, _responses} ->
                        {:halt, {conn_acc, {:conn_error, reason}}}
                    end
                after
                  25 -> {:cont, {conn_acc, :still_open}}
                end

              {:error, conn_acc, reason} ->
                {:halt, {conn_acc, {:send_error, reason}}}
            end
          end)

        h2_elapsed_ms = System.monotonic_time(:millisecond) - h2_started_at

        assert {:rst_stream, %Mint.HTTPError{reason: {:server_closed_request, :internal_error}}} =
                 h2_outcome

        assert h2_elapsed_ms < 1_000
        # Reclaim & body-read reap must occur before Mint closes the HTTP/2 connection.
        assert_receive {:admission_reclaim, %{existing: 1}}, 1_000
        assert_receive {:body_read_reaped, %{count: 1}}, 1_000
        refute_receive {:serve_write_reaped, _}, 50
        wait_for_zero_permits!(ctx.stack_id)
        {:ok, _} = Mint.HTTP2.close(h2_conn)
      rescue
        e ->
          _ = Mint.HTTP2.close(h2_conn)
          reraise e, __STACKTRACE__
      end

      :ok = stop_supervised(bandit_id)
    end
  end

  describe "telemetry redaction on POST body shape requests" do
    @tag :request_value_redaction
    @tag with_sql: ["INSERT INTO items VALUES (gen_random_uuid(), 'redacted-row')"]
    test "redacts body where, params, and nested subset fields when redaction is enabled", %{
      opts_on: opts
    } do
      Application.put_env(:electric, :telemetry_redact_request_values?, true)
      on_exit(fn -> Application.delete_env(:electric, :telemetry_redact_request_values?) end)

      test_pid = self()

      Repatch.patch(OpenTelemetry, :add_span_attributes, [mode: :shared], fn attrs ->
        if is_map(attrs) and attrs["shape_req.is_error"] == false do
          send(test_pid, {:body_request_attrs, attrs})
        end

        true
      end)

      conn =
        post_shape(opts, %{
          "table" => "items",
          "where" => "value != $1",
          "params" => %{"1" => "top-secret-shape-marker"},
          "offset" => "-1",
          "subset" => %{
            "where" => "value = $1",
            "params" => %{"1" => "top-secret-subset-marker"}
          }
        })

      assert conn.status == 200
      assert_receive {:body_request_attrs, attrs}

      assert attrs["http.body_param.where.present"] == true
      assert attrs["http.body_param.where.bytes"] == byte_size("value != $1")
      assert attrs["http.body_param.params.present"] == true
      assert attrs["http.body_param.subset.where.present"] == true
      assert attrs["http.body_param.subset.params.present"] == true
      assert attrs["shape_req.where.present"] == true
      assert attrs["shape_req.offset"] == "-1"
      assert attrs["shape.root_table"] == "items"

      refute Map.has_key?(attrs, "http.body_param.where")
      refute Map.has_key?(attrs, "http.body_param.params")
      refute Map.has_key?(attrs, "shape.where")
      refute inspect(attrs) =~ "top-secret-shape-marker"
      refute inspect(attrs) =~ "top-secret-subset-marker"
    end

    @tag :request_value_redaction
    @tag with_sql: [
           "CREATE TABLE wide_telemetry_items (id BIGINT PRIMARY KEY, " <>
             Enum.map_join(1..90, ", ", fn i ->
               "wide_telemetry_column_name_padding_for_byte_cap_#{String.pad_leading(Integer.to_string(i), 3, "0")} TEXT"
             end) <> ")",
           "INSERT INTO wide_telemetry_items (id) VALUES (1)"
         ]
    test "caps emitted shape.where and shape.columns and excludes body secret when redaction is disabled",
         %{
           opts_on: opts
         } do
      Application.put_env(:electric, :telemetry_redact_request_values?, false)
      on_exit(fn -> Application.delete_env(:electric, :telemetry_redact_request_values?) end)

      test_pid = self()

      Repatch.patch(OpenTelemetry, :add_span_attributes, [mode: :shared], fn attrs ->
        if is_map(attrs) and attrs["shape_req.is_error"] == false do
          send(test_pid, {:body_request_raw_attrs, attrs})
        end

        true
      end)

      wide_columns =
        ["id"] ++
          Enum.map(1..90, fn i ->
            "wide_telemetry_column_name_padding_for_byte_cap_#{String.pad_leading(Integer.to_string(i), 3, "0")}"
          end)

      raw_columns_csv = Enum.join(wide_columns, ",")
      assert byte_size(raw_columns_csv) > 4_096

      long_where = "id = 1" <> String.duplicate(" ", 6_000)

      conn =
        post_shape(opts, %{
          "table" => "wide_telemetry_items",
          "where" => long_where,
          "columns" => wide_columns,
          "secret" => "must-not-export",
          "offset" => "-1"
        })

      assert conn.status == 200
      assert_receive {:body_request_raw_attrs, attrs}

      assert String.starts_with?(attrs["http.body_param.where"], "id = 1")
      assert String.starts_with?(attrs["shape.where"], "id = 1")
      assert byte_size(attrs["http.body_param.where"]) <= 4_096
      assert byte_size(attrs["shape.where"]) <= 4_096
      assert byte_size(attrs["http.body_param.columns"]) <= 4_096
      assert byte_size(attrs["shape.columns"]) <= 4_096
      assert byte_size(attrs["shape.columns"]) < byte_size(raw_columns_csv)
      assert String.valid?(attrs["shape.columns"])
      refute Map.has_key?(attrs, "http.body_param.secret")
      refute inspect(attrs) =~ "must-not-export"
    end
  end

  defp wait_for_zero_permits!(stack_id, attempts \\ 40) do
    current = Electric.AdmissionControl.get_current(stack_id)

    cond do
      current == %{initial: 0, existing: 0} ->
        :ok

      attempts > 0 ->
        Process.sleep(10)
        wait_for_zero_permits!(stack_id, attempts - 1)

      true ->
        flunk("expected zero admission permits for #{stack_id}, got #{inspect(current)}")
    end
  end

  defp encode_chunked_body(payload, chunk_size) do
    encode_chunks(payload, chunk_size, [])
  end

  defp encode_chunks(<<>>, _chunk_size, acc) do
    acc
    |> Enum.reverse()
    |> Kernel.++(["0\r\n\r\n"])
    |> IO.iodata_to_binary()
  end

  defp encode_chunks(data, chunk_size, acc) when byte_size(data) > chunk_size do
    <<chunk::binary-size(^chunk_size), rest::binary>> = data
    part = [Integer.to_string(chunk_size, 16), "\r\n", chunk, "\r\n"]
    encode_chunks(rest, chunk_size, [part | acc])
  end

  defp encode_chunks(data, _chunk_size, acc) do
    part = [Integer.to_string(byte_size(data), 16), "\r\n", data, "\r\n"]
    encode_chunks(<<>>, 0, [part | acc])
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
        size = size_hex |> String.trim() |> String.to_integer(16)

        if size == 0 do
          {trailing_crlf, trailing} = recv_exact_bytes(socket, rest, 2)
          "\r\n" = trailing_crlf
          {acc |> Enum.reverse() |> IO.iodata_to_binary(), trailing}
        else
          {chunk_and_crlf, next_rest} = recv_exact_bytes(socket, rest, size + 2)
          <<chunk::binary-size(^size), "\r\n">> = chunk_and_crlf
          recv_chunked_body(socket, next_rest, [chunk | acc])
        end

      [_] ->
        {:ok, more} = :gen_tcp.recv(socket, 0, 5_000)
        recv_chunked_body(socket, buffer <> more, acc)
    end
  end

  defp raw_http_request(port, request_bytes) do
    {:ok, socket} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false], 5_000)

    try do
      :ok = :gen_tcp.send(socket, request_bytes)
      raw = recv_all(socket, [])
      parse_http_response(raw)
    after
      :gen_tcp.close(socket)
    end
  end

  defp recv_all(socket, acc) do
    case :gen_tcp.recv(socket, 0, 5_000) do
      {:ok, chunk} -> recv_all(socket, [chunk | acc])
      {:error, :closed} -> acc |> Enum.reverse() |> IO.iodata_to_binary()
    end
  end

  defp parse_http_response(raw) do
    [head, body] = String.split(raw, "\r\n\r\n", parts: 2)
    [status_line | header_lines] = String.split(head, "\r\n")
    [_, status_str | _] = String.split(status_line, " ")

    headers =
      Map.new(header_lines, fn line ->
        [name, value] = String.split(line, ":", parts: 2)
        {String.downcase(String.trim(name)), String.trim(value)}
      end)

    decoded_body =
      if headers["transfer-encoding"] == "chunked" do
        decode_chunked_body(body, [])
      else
        body
      end

    {String.to_integer(status_str), headers, decoded_body}
  end

  defp decode_chunked_body(data, acc) do
    case String.split(data, "\r\n", parts: 2) do
      [size_hex, rest] ->
        size = size_hex |> String.trim() |> String.to_integer(16)

        if size == 0 do
          acc |> Enum.reverse() |> IO.iodata_to_binary()
        else
          <<chunk::binary-size(^size), "\r\n", tail::binary>> = rest
          decode_chunked_body(tail, [chunk | acc])
        end

      _ ->
        acc |> Enum.reverse() |> IO.iodata_to_binary()
    end
  end
end
