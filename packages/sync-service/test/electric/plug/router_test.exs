defmodule Electric.Plug.RouterTest do
  @moduledoc """
  Integration router tests that set up entire stack with unique DB.

  Unit tests should be preferred wherever possible because they will run faster.
  """
  use ExUnit.Case, async: false

  import Support.ComponentSetup
  import Support.DbSetup
  import Support.DbStructureSetup
  import Plug.Test

  alias Electric.Plug.Router
  alias Electric.Replication.Changes
  alias Electric.Replication.LogOffset

  @moduletag :tmp_dir

  @first_offset to_string(LogOffset.first())
  @up_to_date %{"headers" => %{"control" => "up-to-date"}}

  defmacrop up_to_date_ctl() do
    quote do
      %{"headers" => %{"control" => "up-to-date"}}
    end
  end

  describe "/" do
    test "returns 200" do
      assert %{status: 200, resp_body: ""} = Router.call(conn("GET", "/"), [])
    end

    test "takes the client address from a forwarding header" do
      conn = Plug.Conn.put_req_header(conn("GET", "/"), "x-forwarded-for", "203.0.113.7")

      assert %{status: 200, remote_ip: {203, 0, 113, 7}} = Router.call(conn, [])
    end

    test "keeps the peer address when the forwarding headers are too large to read" do
      padded = [{"x-forwarded-for", String.duplicate(" ", 2_000) <> "203.0.113.7"}]
      repeated = List.duplicate({"x-forwarded-for", "203.0.113.7"}, 9)

      for req_headers <- [padded, repeated] do
        conn = %{conn("GET", "/") | req_headers: req_headers}

        assert %{status: 200, remote_ip: {127, 0, 0, 1}} = Router.call(conn, [])
      end
    end
  end

  describe "/nonexistent" do
    test "returns 404" do
      assert %{status: 404, resp_body: "Not found"} = Router.call(conn("GET", "/nonexistent"), [])
    end
  end

  describe "/v1/health" do
    setup [:with_unique_db]

    setup do
      %{publication_name: "electric_test_publication", slot_name: "electric_test_slot"}
    end

    setup :with_complete_stack

    setup(ctx) do
      :ok =
        Electric.StatusMonitor.wait_until_active(ctx.stack_id,
          timeout: ExUnit.configuration()[:assert_receive_timeout]
        )

      %{opts: Router.init(build_router_opts(ctx))}
    end

    test "GET returns health status of service", %{opts: opts} do
      conn =
        conn("GET", "/v1/health")
        |> Router.call(opts)

      assert %{status: 200} = conn
      assert Jason.decode!(conn.resp_body) == %{"status" => "active"}
    end
  end

  describe "/v1/shapes" do
    setup [:with_unique_db, :with_basic_tables, :with_sql_execute]

    setup :with_complete_stack

    setup(ctx) do
      :ok =
        Electric.StatusMonitor.wait_until_active(ctx.stack_id,
          timeout: ExUnit.configuration()[:assert_receive_timeout]
        )

      %{opts: Router.init(build_router_opts(ctx))}
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "GET returns a snapshot of initial data", %{opts: opts} do
      conn =
        conn("GET", "/v1/shape?table=items&offset=-1")
        |> Router.call(opts)

      assert %{status: 200} = conn

      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => _,
                 "value" => %{
                   "id" => _,
                   "value" => "test value 1"
                 }
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "GET on path-normalization variants still routes to the shape handler", %{opts: opts} do
      # In insecure mode (no secret) these variants must still be dispatched to
      # the shape handler and served — gating auth on `plug_route` must not
      # over-block or break routing for paths that normalize to "/v1/shape".
      for path <- ["/v1/shape/", "/v1//shape", "/v1/shape//", "/v1/%73hape"] do
        conn =
          conn("GET", path <> "?table=items&offset=-1")
          |> Router.call(opts)

        assert %{status: 200} = conn, "expected 200 (routed to shape handler) for GET #{path}"

        assert [
                 %{
                   "headers" => %{"operation" => "insert"},
                   "value" => %{"value" => "test value 1"}
                 },
                 %{"headers" => %{"control" => "snapshot-end"}}
               ] = Jason.decode!(conn.resp_body)
      end
    end

    test "GET returns an error when table is not found", %{opts: opts} do
      conn =
        conn("GET", "/v1/shape?table=nonexistent&offset=-1")
        |> Router.call(opts)

      assert %{status: 400} = conn

      assert %{
               "errors" => %{
                 "table" => [
                   ~s|Table "public"."nonexistent" does not exist. If the table name contains capitals or special characters you must quote it.|
                 ]
               }
             } = Jason.decode!(conn.resp_body)
    end

    @tag additional_fields: "num INTEGER NOT NULL"
    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1', 1)"
         ]
    test "GET returns values in the snapshot and the rest of the log in the same format (as strings)",
         %{opts: opts, db_conn: db_conn} do
      conn = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{"headers" => %{"operation" => "insert"}, "key" => _, "value" => %{"num" => "1"}},
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      Postgrex.query!(
        db_conn,
        "INSERT INTO items VALUES (gen_random_uuid(), 'test value 2', 2)",
        []
      )

      shape_handle = get_resp_shape_handle(conn)

      conn =
        conn("GET", "/v1/shape?table=items&handle=#{shape_handle}&offset=0_0&live")
        |> Router.call(opts)

      assert [%{"value" => %{"num" => "2"}}, _] = Jason.decode!(conn.resp_body)
    end

    @tag chunk_size: 10
    @tag with_sql: [
           "INSERT INTO items VALUES ('00000000-0000-0000-0000-000000000001', 'test value 0')"
         ]
    test "GET after a compaction proceeds correctly",
         %{opts: opts, db_conn: db_conn, storage: storage} do
      conn = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
      assert [_] = Jason.decode!(conn.resp_body)

      for x <- 1..10 do
        Postgrex.query!(
          db_conn,
          "UPDATE items SET value = 'test value #{x}' WHERE id = '00000000-0000-0000-0000-000000000001'",
          []
        )
      end

      shape_handle = get_resp_shape_handle(conn)

      values_up_to_date = fn ->
        "0_0"
        |> Stream.unfold(fn
          nil ->
            nil

          offset ->
            conn =
              conn("GET", "/v1/shape?table=items&handle=#{shape_handle}&offset=#{offset}")
              |> Router.call(opts)

            body = Jason.decode!(conn.resp_body)

            next_offset =
              if Enum.any?(body, &match?(@up_to_date, &1)),
                do: nil,
                else: get_resp_header(conn, "electric-offset")

            {body, next_offset}
        end)
        |> Enum.flat_map(&for %{"value" => %{"value" => value}} <- &1, do: value)
      end

      assert Support.TestUtils.wait_until(fn -> "test value 10" in values_up_to_date.() end)

      # Here, we should have exactly 10 chunks with data (and 1 chunk with snapshot control messages)

      final_offset =
        for x <- 0..10, reduce: "0_0" do
          offset ->
            conn =
              conn("GET", "/v1/shape?table=items&handle=#{shape_handle}&offset=#{offset}&live")
              |> Router.call(opts)

            expected_value = "test value #{x}"

            response = Jason.decode!(conn.resp_body)

            case x do
              0 -> assert [%{"headers" => %{"control" => "snapshot-end"}}] = response
              10 -> assert [%{"value" => %{"value" => ^expected_value}}, @up_to_date] = response
              _ -> assert [%{"value" => %{"value" => ^expected_value}}] = response
            end

            {:ok, offset} = LogOffset.from_string(get_resp_header(conn, "electric-offset"))

            offset
        end

      # Force compaction, but it's done in chunks, so we're using small chunks
      Electric.Shapes.Consumer.whereis(opts[:stack_id], shape_handle)
      |> Electric.ShapeCache.Storage.trigger_compaction(storage, 0)

      read_from_start = fn ->
        conn("GET", "/v1/shape?table=items&handle=#{shape_handle}&offset=0_inf")
        |> Router.call(opts)
      end

      # Until compaction lands, the first chunk still starts at "test value 1".
      assert Support.TestUtils.wait_until(fn ->
               match?(
                 [%{"value" => %{"value" => "test value 10"}}, _],
                 Jason.decode!(read_from_start.().resp_body)
               )
             end)

      conn = read_from_start.()
      assert [%{"value" => %{"value" => "test value 10"}}, _] = Jason.decode!(conn.resp_body)

      assert LogOffset.from_string(get_resp_header(conn, "electric-offset")) ==
               {:ok, final_offset}
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'terrible')"
         ]
    test "GET with parameters avoids SQL-injection-like behaviour", %{opts: opts} do
      # Given this sql injection "request"
      value = ~S|'nonexistent' OR TRUE|

      # Requesting without escaping leads to all rows shown despie
      conn =
        conn("GET", "/v1/shape?table=items&offset=-1", %{where: "value = #{value}"})
        |> Router.call(opts)

      assert %{status: 200} = conn
      # Unfortunately, returns rows
      refute Jason.decode!(conn.resp_body) == []

      # Requesting with param makes it work
      conn =
        conn("GET", "/v1/shape?table=items&offset=-1", %{
          where: "value = $1",
          params: %{1 => value}
        })
        |> Router.call(opts)

      assert %{status: 200} = conn
      response = Jason.decode!(conn.resp_body)

      # Should contain only the snapshot-end control message (no data records)
      assert length(response) == 1

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(response, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "DELETE forces the shape handle to be different on reconnect and new snapshot to be created",
         %{opts: opts, db_conn: db_conn} do
      conn =
        conn("GET", "/v1/shape?table=items&offset=-1")
        |> Router.call(opts)

      assert %{status: 200} = conn
      shape1_handle = get_resp_shape_handle(conn)

      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => _,
                 "value" => %{"value" => "test value 1"}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      assert %{status: 202} =
               conn("DELETE", "/v1/shape?table=items&handle=#{shape1_handle}")
               |> Router.call(opts)

      Postgrex.query!(db_conn, "DELETE FROM items", [])
      Postgrex.query!(db_conn, "INSERT INTO items VALUES (gen_random_uuid(), 'test value 2')", [])

      conn =
        conn("GET", "/v1/shape?table=items&offset=-1")
        |> Router.call(opts)

      assert %{status: 200} = conn
      shape2_handle = get_resp_shape_handle(conn)
      assert shape1_handle != shape2_handle

      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => _,
                 "value" => %{"value" => "test value 2"}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "DELETE deletes a shape that was defined with a where clause", %{opts: opts} do
      where = "value = 'test value 1'"

      conn =
        conn("GET", "/v1/shape?table=items&offset=-1", %{where: where})
        |> Router.call(opts)

      assert %{status: 200} = conn
      shape1_handle = get_resp_shape_handle(conn)

      # The shape must be resolvable by its definition, not just by its handle.
      assert %{status: 202} =
               conn("DELETE", "/v1/shape?" <> URI.encode_query(table: "items", where: where))
               |> Router.call(opts)

      conn =
        conn("GET", "/v1/shape?table=items&offset=-1", %{where: where})
        |> Router.call(opts)

      assert %{status: 200} = conn
      assert get_resp_shape_handle(conn) != shape1_handle
    end

    @tag with_sql: ["INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"]
    test "follows a table and returns last-seen lsn", %{
      opts: opts,
      db_conn: db_conn
    } do
      # Request a snapshot
      conn =
        conn("GET", "/v1/shape?table=items&offset=-1")
        |> Router.call(opts)

      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)

      task =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=items&offset=#{@first_offset}&handle=#{shape_handle}&live")
          |> Router.call(opts)
        end)

      # insert a new thing
      Postgrex.query!(
        db_conn,
        "INSERT INTO items VALUES (gen_random_uuid(), 'test value 2')",
        []
      )

      conn = Task.await(task)

      assert %{status: 200} = conn

      assert [
               %{
                 "headers" => %{"operation" => "insert", "lsn" => lsn},
                 "value" => %{
                   "value" => "test value 2"
                 }
               },
               %{"headers" => %{"control" => "up-to-date", "global_last_seen_lsn" => lsn}}
             ] = Jason.decode!(conn.resp_body)
    end

    @tag with_sql: ["INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"]
    test "non-live responses return last-seen lsn", %{
      opts: opts,
      db_conn: db_conn
    } do
      # Request a snapshot
      conn = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
      conn2 = conn("GET", "/v1/shape?table=serial_ids&offset=-1") |> Router.call(opts)

      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)
      shape_handle2 = get_resp_shape_handle(conn2)
      # Wait to see the insert
      task =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=items&offset=#{@first_offset}&handle=#{shape_handle}&live")
          |> Router.call(opts)
        end)

      Postgrex.query!(db_conn, "INSERT INTO items VALUES (gen_random_uuid(), 'test value 2')", [])
      assert %{status: 200} = Task.await(task)

      conn =
        conn("GET", "/v1/shape?table=items&offset=#{@first_offset}&handle=#{shape_handle}")
        |> Router.call(opts)

      assert [
               %{"headers" => %{"operation" => "insert", "lsn" => lsn}},
               %{"headers" => %{"control" => "up-to-date", "global_last_seen_lsn" => lsn}}
             ] = Jason.decode!(conn.resp_body)

      # Make another insert unrelated to observed shape and wait for that to be propagated
      task =
        Task.async(fn ->
          conn(
            "GET",
            "/v1/shape?table=serial_ids&offset=#{@first_offset}&handle=#{shape_handle2}&live"
          )
          |> Router.call(opts)
        end)

      Postgrex.query!(db_conn, "INSERT INTO serial_ids (id) VALUES (2)", [])
      assert %{status: 200} = conn = Task.await(task)

      assert [%{"headers" => %{"operation" => "insert", "lsn" => lsn}}, _] =
               Jason.decode!(conn.resp_body)

      # Now the "tail" on the original shape should have a different lsn
      conn =
        conn("GET", "/v1/shape?table=items&offset=#{@first_offset}&handle=#{shape_handle}")
        |> Router.call(opts)

      assert [
               %{"headers" => %{"operation" => "insert", "lsn" => lsn1}},
               %{"headers" => %{"control" => "up-to-date", "global_last_seen_lsn" => lsn2}}
             ] = Jason.decode!(conn.resp_body)

      assert lsn2 > lsn1
      assert lsn2 == lsn
    end

    @tag with_sql: [
           "CREATE TABLE foo (second TEXT NOT NULL, first TEXT NOT NULL, fourth TEXT, third TEXT NOT NULL, PRIMARY KEY (first, second, third))",
           "INSERT INTO foo (first, second, third, fourth) VALUES ('a', 'b', 'c', 'd')"
         ]
    test "correctly snapshots and follows a table with a composite PK", %{
      opts: opts,
      db_conn: db_conn
    } do
      # Request a snapshot
      conn =
        conn("GET", "/v1/shape?table=foo&offset=-1")
        |> Router.call(opts)

      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)

      key =
        Changes.build_key({"public", "foo"}, %{"first" => "a", "second" => "b", "third" => "c"}, [
          "first",
          "second",
          "third"
        ])

      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => ^key,
                 "value" => %{
                   "first" => "a",
                   "second" => "b",
                   "third" => "c",
                   "fourth" => "d"
                 }
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      task =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=foo&offset=#{@first_offset}&handle=#{shape_handle}&live")
          |> Router.call(opts)
        end)

      # insert a new thing
      Postgrex.query!(
        db_conn,
        "INSERT INTO foo (first, second, third, fourth) VALUES ('e', 'f', 'g', 'h')",
        []
      )

      conn = Task.await(task)

      assert %{status: 200} = conn

      key2 =
        Changes.build_key({"public", "foo"}, %{"first" => "e", "second" => "f", "third" => "g"}, [
          "first",
          "second",
          "third"
        ])

      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => ^key2,
                 "value" => %{
                   "first" => "e",
                   "second" => "f",
                   "third" => "g",
                   "fourth" => "h"
                 }
               },
               @up_to_date
             ] = Jason.decode!(conn.resp_body)
    end

    @all_types_table_name "all_types_table"
    @tag with_sql: [
           "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
           "CREATE TYPE complex AS (r double precision, i double precision)",
           "CREATE DOMAIN posint AS integer CHECK (VALUE > 0)",
           "CREATE TABLE #{@all_types_table_name} (
              txt VARCHAR,
              i2 INT2 PRIMARY KEY,
              i4 INT4,
              i8 INT8,
              f8 FLOAT8,
              b  BOOLEAN,
              json JSON,
              jsonb JSONB,
              blob BYTEA,
              ints INT8[],
              ints2 INT8[][],
              int4s INT4[],
              doubles FLOAT8[],
              bools BOOLEAN[],
              moods mood[],
              moods2 mood[][],
              complexes complex[],
              posints posint[],
              jsons JSONB[],
              txts TEXT[]
            )"
         ]
    test "can sync all data types", %{opts: opts, db_conn: db_conn} do
      Postgrex.query!(db_conn, "
        INSERT INTO #{@all_types_table_name} (txt, i2, i4, i8, f8, b, json, jsonb, blob, ints, ints2, int4s, doubles, bools, moods, moods2, complexes, posints, jsons, txts)
        VALUES ( $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20 )
        ", [
        "test",
        1,
        2_147_483_647,
        9_223_372_036_854_775_807,
        4.5,
        true,
        %{foo: "bar"},
        %{foo: "bar"},
        <<0, 1, 255, 254>>,
        [1, 2, 3],
        [
          [1, 2, 3],
          [4, 5, 6]
        ],
        [1, 2, 3],
        [1.2, -3.2, :inf, :"-inf", :NaN],
        [true, false, true],
        ["sad", "ok", "happy"],
        [
          ["sad", "ok"],
          ["ok", "happy"]
        ],
        [{1.1, 2.2}, {3.3, 4.4}],
        [5, 9, 2],
        [%{foo: "bar"}, %{bar: "baz"}],
        ["foo", "bar", "baz"]
      ])

      conn =
        conn("GET", "/v1/shape?table=#{@all_types_table_name}&offset=-1") |> Router.call(opts)

      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)
      latest_offset = get_resp_last_offset(conn)

      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => key,
                 "value" => %{
                   "txt" => "test",
                   "i2" => "1",
                   "i4" => "2147483647",
                   "i8" => "9223372036854775807",
                   "f8" => "4.5",
                   "b" => "true",
                   "json" => "{\"foo\":\"bar\"}",
                   "jsonb" => "{\"foo\": \"bar\"}",
                   "blob" => "\\x0001fffe",
                   "ints" => "{1,2,3}",
                   "ints2" => "{{1,2,3},{4,5,6}}",
                   "int4s" => "{1,2,3}",
                   "doubles" => "{1.2,-3.2,Infinity,-Infinity,NaN}",
                   "bools" => "{t,f,t}",
                   "moods" => "{sad,ok,happy}",
                   "moods2" => "{{sad,ok},{ok,happy}}",
                   "posints" => "{5,9,2}",
                   "complexes" => "{\"(1.1,2.2)\",\"(3.3,4.4)\"}",
                   "jsons" => "{\"{\\\"foo\\\": \\\"bar\\\"}\",\"{\\\"bar\\\": \\\"baz\\\"}\"}",
                   "txts" => "{foo,bar,baz}"
                 }
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      task =
        Task.async(fn ->
          conn(
            "GET",
            "/v1/shape?table=#{@all_types_table_name}&offset=#{latest_offset}&handle=#{shape_handle}&live"
          )
          |> Router.call(opts)
        end)

      Postgrex.query!(db_conn, "UPDATE #{@all_types_table_name} SET
        txt = $1, i4 = $2, i8 = $3, f8 = $4, b = $5, json = $6,
        jsonb = $7, blob = $8, ints = $9, ints2 = $10, int4s = $11,
        doubles = $12, bools = $13, moods = $14, moods2 = $15,
        complexes = $16, posints = $17, jsons = $18, txts = $19
        WHERE i2 = 1
      ", [
        "changed",
        20,
        30,
        40.5,
        false,
        %{bar: "foo"},
        %{bar: "foo"},
        <<255, 254, 0, 1>>,
        [4, 5, 6],
        [
          [4, 5, 6],
          [7, 8, 9]
        ],
        [4, 5, 6],
        [-100.2, :"-inf", :NaN, 3.2],
        [false, true, false],
        ["sad", "happy"],
        [
          ["sad", "happy"],
          ["happy", "ok"]
        ],
        [{2.2, 3.3}, {4.4, 5.5}],
        [6, 10, 3],
        [%{bar: "baz"}],
        ["new", "values"]
      ])

      assert %{status: 200} = conn = Task.await(task)

      assert [
               %{
                 "key" => ^key,
                 "value" => %{
                   "txt" => "changed",
                   "i2" => "1",
                   "i4" => "20",
                   "i8" => "30",
                   "f8" => "40.5",
                   "b" => "false",
                   "json" => "{\"bar\":\"foo\"}",
                   "jsonb" => "{\"bar\": \"foo\"}",
                   "blob" => "\\xfffe0001",
                   "ints" => "{4,5,6}",
                   "ints2" => "{{4,5,6},{7,8,9}}",
                   "int4s" => "{4,5,6}",
                   "doubles" => "{-100.2,-Infinity,NaN,3.2}",
                   "bools" => "{f,t,f}",
                   "moods" => "{sad,happy}",
                   "moods2" => "{{sad,happy},{happy,ok}}",
                   "posints" => "{6,10,3}",
                   "complexes" => "{\"(2.2,3.3)\",\"(4.4,5.5)\"}",
                   "jsons" => "{\"{\\\"bar\\\": \\\"baz\\\"}\"}",
                   "txts" => "{new,values}"
                 }
               },
               @up_to_date
             ] = Jason.decode!(conn.resp_body)
    end

    @tag slow: true
    @large_binary_table "large_binary_table"
    @tag with_sql: ["CREATE TABLE #{@large_binary_table} (id INT PRIMARY KEY, blob BYTEA)"]
    test "can sync large binaries", %{opts: opts, db_conn: db_conn} do
      # 10 MB
      blob_size = 10_000_000

      # ensure initial sync works
      blob = :rand.bytes(blob_size)
      hex_blob = "\\x" <> Base.encode16(blob, case: :lower)

      Postgrex.query!(db_conn, "INSERT INTO #{@large_binary_table} (id, blob) VALUES (1, $1)", [
        blob
      ])

      req = make_shape_req(@large_binary_table, [])

      assert {req, 200, [%{"value" => %{"id" => "1", "blob" => ^hex_blob}}]} =
               shape_req(req, opts)

      assert {req, 200, [%{"headers" => %{"control" => "snapshot-end"}}]} =
               shape_req(req, opts)

      task = live_shape_req(req, opts)

      # ensure that updates also work
      blob = :rand.bytes(blob_size)
      hex_blob = "\\x" <> Base.encode16(blob, case: :lower)

      Postgrex.query!(db_conn, "UPDATE #{@large_binary_table} SET blob = $1 WHERE id = 1", [
        blob
      ])

      # The default 5s await is too tight for a 20MB hex payload when journal mode
      # fsyncs it before the ack; the bound only needs to prove liveness, not speed.
      assert {_req, 200, body} = Task.await(task, 30_000)

      assert [%{"value" => %{"id" => "1", "blob" => ^hex_blob}}, @up_to_date] = body
    end

    @bool_pk_table "bool_pk_table"
    @tag with_sql: [
           "CREATE TABLE #{@bool_pk_table} (flag BOOLEAN PRIMARY KEY, done BOOLEAN NOT NULL)",
           "INSERT INTO #{@bool_pk_table} VALUES (true, false)"
         ]
    test "GET writes a boolean the same way in the snapshot and in later changes",
         %{opts: opts, db_conn: db_conn} do
      req = make_shape_req(@bool_pk_table, [])

      assert {req, 200,
              [
                %{"key" => key, "value" => %{"flag" => "true", "done" => "false"}},
                %{"headers" => %{"control" => "snapshot-end"}}
              ]} = shape_req(req, opts)

      task = live_shape_req(req, opts)

      Postgrex.query!(db_conn, "UPDATE #{@bool_pk_table} SET done = true WHERE flag", [])

      # the update must land on the row the snapshot sent: same key
      assert {_req, 200,
              [
                %{
                  "key" => ^key,
                  "headers" => %{"operation" => "update"},
                  "value" => %{"flag" => "true", "done" => "true"}
                },
                @up_to_date
              ]} = Task.await(task)
    end

    @tag with_sql: [
           "CREATE DOMAIN flag AS boolean",
           "CREATE DOMAIN code AS char(4)",
           "CREATE TABLE hosts (ip inet, flagged flag, site code, note text, PRIMARY KEY (ip, flagged, site))",
           "INSERT INTO hosts VALUES ('10.0.0.1', true, 'ab', 'v4'), ('::1', false, 'cd', 'v6')"
         ]
    test "GET keys inet and domain primary keys the same way in the snapshot and in later changes",
         %{opts: opts, db_conn: db_conn} do
      req = make_shape_req("hosts", [])

      assert {req, 200,
              [
                %{
                  "key" => v4_key,
                  "value" => %{"ip" => "10.0.0.1", "flagged" => "t", "site" => "ab  "}
                },
                %{
                  "key" => v6_key,
                  "value" => %{"ip" => "::1", "flagged" => "f", "site" => "cd  "}
                },
                %{"headers" => %{"control" => "snapshot-end"}}
              ]} = shape_req(req, opts)

      task = live_shape_req(req, opts)

      Postgrex.transaction(db_conn, fn conn ->
        Postgrex.query!(conn, "DELETE FROM hosts WHERE note = 'v4'", [])
        Postgrex.query!(conn, "UPDATE hosts SET note = 'v6b' WHERE note = 'v6'", [])
      end)

      assert {_req, 200,
              [
                %{"key" => ^v4_key, "headers" => %{"operation" => "delete"}},
                %{"key" => ^v6_key, "headers" => %{"operation" => "update"}},
                @up_to_date
              ]} = Task.await(task)
    end

    @tag with_sql: [
           "CREATE DOMAIN flag AS boolean",
           "CREATE TABLE pkless_hosts (ip inet, flagged flag)",
           "INSERT INTO pkless_hosts VALUES ('10.0.0.1', true)"
         ]
    test "GET keys a table without a primary key the same way in the snapshot and in later changes",
         %{opts: opts, db_conn: db_conn} do
      req = make_shape_req("pkless_hosts", [])

      assert {req, 200, [%{"key" => key}, %{"headers" => %{"control" => "snapshot-end"}}]} =
               shape_req(req, opts)

      task = live_shape_req(req, opts)
      Postgrex.query!(db_conn, "DELETE FROM pkless_hosts", [])

      assert {_req, 200, [%{"key" => ^key, "headers" => %{"operation" => "delete"}}, @up_to_date]} =
               Task.await(task)
    end

    @generated_pk_table "generated_pk_table"
    @tag with_sql: [
           "CREATE TABLE #{@generated_pk_table} (val JSONB NOT NULL, id uuid PRIMARY KEY GENERATED ALWAYS AS ((val->>'id')::uuid) STORED)"
         ]
    test "returns an error when trying to select a generated column in unsupported dbs",
         %{opts: opts} = ctx do
      %{supports_generated_column_replication: supports_generated_column_replication} =
        Support.TestUtils.fetch_supported_features(ctx.pool)

      if not supports_generated_column_replication do
        # When selecting all columns
        conn =
          conn("GET", "/v1/shape?table=#{@generated_pk_table}&offset=-1") |> Router.call(opts)

        assert %{status: 400} = conn

        assert Jason.decode!(conn.resp_body) ==
                 %{
                   "errors" => %{
                     "columns" => [
                       "The following columns are generated and cannot be included in the shape: id. " <>
                         "You can exclude them from the shape by explicitly listing which columns to fetch in the 'columns' query param"
                     ]
                   },
                   "message" => "Invalid request"
                 }

        # When selecting a single column but PK is generated
        conn =
          conn("GET", "/v1/shape?table=#{@generated_pk_table}&offset=-1&columns=val")
          |> Router.call(opts)

        assert %{status: 400} = conn

        assert Jason.decode!(conn.resp_body) ==
                 %{
                   "errors" => %{
                     "columns" => [
                       "The list of columns must include all primary key columns, missing: id"
                     ]
                   },
                   "message" => "Invalid request"
                 }

        # When selecting a generated column explicitly
        conn =
          conn("GET", "/v1/shape?table=#{@generated_pk_table}&offset=-1&columns=id,val")
          |> Router.call(opts)

        assert %{status: 400} = conn

        assert Jason.decode!(conn.resp_body) ==
                 %{
                   "errors" => %{
                     "columns" => [
                       "The following columns are generated and cannot be included in the shape: id"
                     ]
                   },
                   "message" => "Invalid request"
                 }
      end
    end

    @tag with_sql: [
           "CREATE TABLE #{@generated_pk_table} (val JSONB NOT NULL, id uuid PRIMARY KEY GENERATED ALWAYS AS ((val->>'id')::uuid) STORED)"
         ]
    test "returns an error when trying to select a generated column if not configured",
         %{opts: opts} = ctx do
      %{supports_generated_column_replication: supports_generated_column_replication} =
        Support.TestUtils.fetch_supported_features(ctx.pool)

      if supports_generated_column_replication do
        # disable generated column replication
        Postgrex.query!(
          ctx.pool,
          "ALTER PUBLICATION #{ctx.publication_name} SET (publish_generated_columns = 'none')",
          []
        )

        conn =
          conn("GET", "/v1/shape?table=#{@generated_pk_table}&offset=-1") |> Router.call(opts)

        assert %{status: 503} = conn

        assert Jason.decode!(conn.resp_body) ==
                 %{
                   "message" =>
                     "Publication \"#{ctx.publication_name}\" does not publish generated columns." <>
                       " This is a feature introduced in PostgreSQL 18 and requires setting the publication" <>
                       " parameter 'publish_generated_columns' to 'stored'. Alternatively, you can exclude them" <>
                       " from the shape by explicitly listing which columns to fetch in the 'columns' query param."
                 }
      end
    end

    @generated_uuid "00000000-0000-0000-0000-000000000001"
    @tag with_sql: [
           "CREATE TABLE #{@generated_pk_table} (val JSONB NOT NULL, id uuid PRIMARY KEY GENERATED ALWAYS AS ((val->>'id')::uuid) STORED)",
           "INSERT INTO #{@generated_pk_table} (val) VALUES ('{\"id\": \"#{@generated_uuid}\", \"other\": \"data\"}')"
         ]
    test "can sync generated columns when supported and enabled",
         %{opts: opts} = ctx do
      %{supports_generated_column_replication: supports_generated_column_replication} =
        Support.TestUtils.fetch_supported_features(ctx.pool)

      if supports_generated_column_replication do
        # When selecting all columns
        conn =
          conn("GET", "/v1/shape?table=#{@generated_pk_table}&offset=-1") |> Router.call(opts)

        assert %{status: 200} = conn
        shape_handle = get_resp_shape_handle(conn)

        assert [
                 %{
                   "headers" => %{"operation" => "insert"},
                   "key" => "\"public\".\"generated_pk_table\"/\"#{@generated_uuid}\"" = key,
                   "value" => %{
                     "id" => "#{@generated_uuid}",
                     "val" => "{\"id\": \"#{@generated_uuid}\", \"other\": \"data\"}"
                   }
                 },
                 %{"headers" => %{"control" => "snapshot-end"}}
               ] = Jason.decode!(conn.resp_body)

        task =
          Task.async(fn ->
            conn(
              "GET",
              "/v1/shape?table=#{@generated_pk_table}&offset=0_0&handle=#{shape_handle}&live"
            )
            |> Router.call(opts)
          end)

        Postgrex.query!(
          ctx.pool,
          "UPDATE #{@generated_pk_table} SET val = '{\"id\": \"#{@generated_uuid}\", \"other\": \"different\"}'::jsonb WHERE id = '#{@generated_uuid}'",
          []
        )

        assert %{status: 200} = conn = Task.await(task)

        assert [
                 %{
                   "headers" => %{"operation" => "update"},
                   "key" => ^key,
                   "value" => %{
                     "id" => "#{@generated_uuid}",
                     "val" => "{\"id\": \"#{@generated_uuid}\", \"other\": \"different\"}"
                   }
                 },
                 @up_to_date
               ] = Jason.decode!(conn.resp_body)
      end
    end

    @tag with_sql: [
           "CREATE TABLE wide_table (id BIGINT PRIMARY KEY, value1 TEXT NOT NULL, value2 TEXT NOT NULL, value3 TEXT NOT NULL)",
           "INSERT INTO wide_table VALUES (1, 'test value 1', 'test value 1', 'test value 1')"
         ]
    test "GET received only a diff when receiving updates", %{opts: opts, db_conn: db_conn} do
      conn = conn("GET", "/v1/shape?table=wide_table&offset=-1") |> Router.call(opts)
      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)

      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => key,
                 "value" => %{"id" => _, "value1" => _, "value2" => _, "value3" => _}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      task =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=wide_table&offset=0_0&handle=#{shape_handle}&live")
          |> Router.call(opts)
        end)

      Postgrex.query!(db_conn, "UPDATE wide_table SET value2 = 'test value 2' WHERE id = 1", [])

      assert %{status: 200} = conn = Task.await(task)

      # No extra keys should be present, so this is a pin
      value = %{"id" => "1", "value2" => "test value 2"}
      assert [%{"key" => ^key, "value" => ^value}, @up_to_date] = Jason.decode!(conn.resp_body)
    end

    @tag with_sql: [
           "CREATE TABLE wide_table (id BIGINT PRIMARY KEY, value1 TEXT NOT NULL, value2 TEXT NOT NULL, value3 TEXT NOT NULL)",
           "INSERT INTO wide_table VALUES (1, 'test value 1', 'test value 1', 'test value 1')"
         ]
    test "GET splits up updates into 2 operations if PK was changed", %{
      opts: opts,
      db_conn: db_conn
    } do
      conn = conn("GET", "/v1/shape?table=wide_table&offset=-1") |> Router.call(opts)
      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)

      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => key,
                 "value" => %{"id" => _, "value1" => _, "value2" => _, "value3" => _}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      task =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=wide_table&offset=0_0&handle=#{shape_handle}&live")
          |> Router.call(opts)
        end)

      Postgrex.transaction(db_conn, fn tx_conn ->
        Postgrex.query!(
          tx_conn,
          "INSERT INTO wide_table VALUES (3, 'other', 'other', 'other')",
          []
        )

        Postgrex.query!(
          tx_conn,
          "UPDATE wide_table SET id = 2, value2 = 'test value 2' WHERE id = 1",
          []
        )
      end)

      assert %{status: 200} = conn = Task.await(task)

      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "value" => %{"id" => "3", "value1" => _, "value2" => _, "value3" => _},
                 "key" => key3
               },
               %{
                 "headers" => %{"operation" => "delete"},
                 "value" => %{"id" => "1"},
                 "key" => ^key
               },
               %{
                 "headers" => %{"operation" => "insert"},
                 "value" => %{"id" => "2", "value1" => _, "value2" => _, "value3" => _},
                 "key" => key2
               },
               @up_to_date
             ] = Jason.decode!(conn.resp_body)

      assert key2 != key
      assert key3 != key2
      assert key3 != key
    end

    @tag with_sql: [
           "CREATE TABLE test_table (col1 TEXT NOT NULL, col2 TEXT NOT NULL)",
           "INSERT INTO test_table VALUES ('test1', 'test2')"
         ]
    test "GET works correctly when table has no PK",
         %{opts: opts, db_conn: db_conn} do
      conn = conn("GET", "/v1/shape?table=test_table&offset=-1") |> Router.call(opts)
      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)

      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => key,
                 "value" => %{"col1" => "test1", "col2" => "test2"}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      task =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=test_table&offset=0_0&handle=#{shape_handle}&live")
          |> Router.call(opts)
        end)

      # We're doing multiple operations here to check if splitting an operation breaks offsets in some manner
      Postgrex.transaction(db_conn, fn tx_conn ->
        Postgrex.query!(tx_conn, "UPDATE test_table SET col1 = 'test3'", [])
        Postgrex.query!(tx_conn, "INSERT INTO test_table VALUES ('test4', 'test5')", [])
      end)

      assert %{status: 200} = conn = Task.await(task)

      assert [
               %{
                 "headers" => %{"operation" => "delete"},
                 "value" => %{"col1" => "test1", "col2" => "test2"},
                 "key" => ^key
               },
               %{
                 "headers" => %{"operation" => "insert"},
                 "value" => %{"col1" => "test3", "col2" => "test2"},
                 "key" => key2
               },
               %{
                 "headers" => %{"operation" => "insert"},
                 "value" => %{"col1" => "test4", "col2" => "test5"},
                 "key" => key3
               },
               @up_to_date
             ] = Jason.decode!(conn.resp_body)

      assert key2 != key
      assert key3 != key2
      assert key3 != key
    end

    @tag with_sql: [
           "CREATE TABLE wide_table (id BIGINT PRIMARY KEY, value1 TEXT NOT NULL, value2 TEXT NOT NULL, value3 TEXT NOT NULL)",
           "INSERT INTO wide_table VALUES (1, 'test value 1', 'test value 1', 'test value 1')"
         ]
    test "GET receives only specified columns out of wide table", %{opts: opts, db_conn: db_conn} do
      conn =
        conn("GET", "/v1/shape?table=wide_table&offset=-1&columns=id,value1") |> Router.call(opts)

      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)
      next_offset = get_resp_last_offset(conn)

      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => key,
                 "value" => %{"id" => "1", "value1" => "test value 1"}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      test_pid = self()

      task =
        Task.async(fn ->
          conn(
            "GET",
            "/v1/shape?table=wide_table&offset=#{next_offset}&columns=id,value1&handle=#{shape_handle}&live"
          )
          |> Router.call(opts)
          |> then(fn conn ->
            send(test_pid, :got_response)
            conn
          end)
        end)

      # Ensure updates to not-selected columns do not trigger responses
      Postgrex.query!(db_conn, "UPDATE wide_table SET value2 = 'test value 2' WHERE id = 1", [])
      refute_receive :got_response, 1000

      Postgrex.query!(db_conn, "UPDATE wide_table SET value1 = 'test value 3' WHERE id = 1", [])

      assert_receive :got_response
      assert %{status: 200} = conn = Task.await(task)

      value = %{"id" => "1", "value1" => "test value 3"}
      assert [%{"key" => ^key, "value" => ^value}, _] = Jason.decode!(conn.resp_body)
    end

    @localized_table_sql [
      ~S|CREATE TABLE "Assessment" (id TEXT PRIMARY KEY, "resultLabel" JSONB NOT NULL, "resultLabel_FR" TEXT GENERATED ALWAYS AS ("resultLabel" ->> 'FR') STORED, "resultLabel_NL" TEXT GENERATED ALWAYS AS (coalesce("resultLabel" ->> 'NL', "resultLabel" ->> 'FR')) STORED)|,
      ~S|INSERT INTO "Assessment" (id, "resultLabel") VALUES ('a', '{"FR": "Conforme", "NL": "Conform"}')|
    ]

    @tag with_sql: @localized_table_sql
    test "GET projects a localized column to the requested locale", %{opts: opts} do
      conn = conn("GET", "/v1/shape", localized_shape_params(%{})) |> Router.call(opts)

      assert %{status: 200} = conn

      assert [
               %{"value" => %{"id" => "a", "resultLabel" => "Conform"}},
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = Jason.decode!(conn.resp_body)

      assert %{"resultLabel" => %{"type" => "text"}} = get_resp_schema(conn)
    end

    @tag with_sql: @localized_table_sql
    test "GET serves the locale as a shape of its own", %{opts: opts} do
      localized = conn("GET", "/v1/shape", localized_shape_params(%{})) |> Router.call(opts)

      unlocalized =
        conn(
          "GET",
          "/v1/shape",
          Map.drop(localized_shape_params(%{}), [:locale, :localized_columns])
        )
        |> Router.call(opts)

      assert get_resp_shape_handle(localized) != get_resp_shape_handle(unlocalized)

      assert [%{"value" => %{"resultLabel" => stored}}, _] = Jason.decode!(unlocalized.resp_body)
      assert %{"FR" => "Conforme", "NL" => "Conform"} = Jason.decode!(stored)
      assert %{"resultLabel" => %{"type" => "jsonb"}} = get_resp_schema(unlocalized)
    end

    @tag with_sql: @localized_table_sql
    test "GET projects a live change to the requested locale", %{opts: opts, db_conn: db_conn} do
      conn = conn("GET", "/v1/shape", localized_shape_params(%{})) |> Router.call(opts)
      shape_handle = get_resp_shape_handle(conn)
      next_offset = get_resp_last_offset(conn)

      task =
        Task.async(fn ->
          conn(
            "GET",
            "/v1/shape",
            localized_shape_params(%{offset: next_offset, handle: shape_handle, live: "true"})
          )
          |> Router.call(opts)
        end)

      Postgrex.query!(
        db_conn,
        ~S|UPDATE "Assessment" SET "resultLabel" = '{"FR": "Correct", "NL": "Goed"}' WHERE id = 'a'|,
        []
      )

      assert %{status: 200} = conn = Task.await(task)
      assert [%{"value" => %{"resultLabel" => "Goed"} = value}, _] = Jason.decode!(conn.resp_body)
      refute Map.has_key?(value, "resultLabel_NL")
    end

    @tag with_sql: @localized_table_sql
    test "GET hides the backing columns of a localized column when every column is selected",
         %{opts: opts} do
      conn =
        conn("GET", "/v1/shape", Map.delete(localized_shape_params(%{}), :columns))
        |> Router.call(opts)

      assert %{status: 200} = conn

      assert [%{"value" => value}, _] = Jason.decode!(conn.resp_body)
      assert value == %{"id" => "a", "resultLabel" => "Conform"}

      schema = get_resp_schema(conn)
      assert Enum.sort(Map.keys(schema)) == ["id", "resultLabel"]
      assert %{"type" => "text"} = schema["resultLabel"]
      assert %{"pk_index" => 0} = schema["id"]
    end

    @tag with_sql: @localized_table_sql
    test "GET rejects a locale that is not a language tag", %{opts: opts} do
      conn =
        conn("GET", "/v1/shape", localized_shape_params(%{locale: "NL'; DROP TABLE x; --"}))
        |> Router.call(opts)

      assert %{status: 400} = conn
      assert %{"errors" => %{"locale" => [_ | _]}} = Jason.decode!(conn.resp_body)
    end

    @queryable_localized_sql [
      ~S|CREATE TABLE employees (id TEXT PRIMARY KEY, "firmId" TEXT NOT NULL, title JSONB NOT NULL, salary INTEGER NOT NULL, "title_EN" TEXT GENERATED ALWAYS AS (title ->> 'EN') STORED, title_pay TEXT GENERATED ALWAYS AS (salary::text) STORED)|,
      ~S|INSERT INTO employees VALUES ('e1', 'f1', '{"EN": "Engineer"}', 4200)|
    ]

    # The locale comes from the request, so it can name any generated column that starts with a
    # queryable column's name. One left out of queryable_columns must not be served under that name.
    @tag with_sql: @queryable_localized_sql
    test "GET serves a localized column as stored when its backing column is not queryable",
         %{opts: opts} do
      conn =
        conn("GET", "/v1/shape", %{
          table: "employees",
          offset: "-1",
          queryable_columns: "id,title",
          columns: "id,title",
          locale: "pay",
          localized_columns: "title"
        })
        |> Router.call(opts)

      assert %{status: 200} = conn
      assert [%{"value" => %{"id" => "e1", "title" => stored}}, _] = Jason.decode!(conn.resp_body)
      assert %{"EN" => "Engineer"} = Jason.decode!(stored)
      assert %{"title" => %{"type" => "jsonb"}} = get_resp_schema(conn)
    end

    @tag with_sql: @queryable_localized_sql
    test "GET projects a localized column only from a backing column generated from it",
         %{opts: opts} do
      request = fn locale ->
        conn("GET", "/v1/shape", %{
          table: "employees",
          offset: "-1",
          columns: "id,title",
          locale: locale,
          localized_columns: "title"
        })
        |> Router.call(opts)
      end

      conn = request.("pay")
      assert %{status: 200} = conn
      assert [%{"value" => %{"id" => "e1", "title" => stored}}, _] = Jason.decode!(conn.resp_body)
      assert %{"EN" => "Engineer"} = Jason.decode!(stored)
      assert %{"title" => %{"type" => "jsonb"}} = get_resp_schema(conn)

      conn = request.("EN")
      assert %{status: 200} = conn

      assert [%{"value" => %{"id" => "e1", "title" => "Engineer"}}, _] =
               Jason.decode!(conn.resp_body)
    end

    @tag with_sql: @queryable_localized_sql
    test "GET projects a localized column whose backing column is queryable", %{opts: opts} do
      conn =
        conn("GET", "/v1/shape", %{
          table: "employees",
          offset: "-1",
          queryable_columns: ~S|id,title,"title_EN"|,
          columns: "id,title",
          locale: "EN",
          localized_columns: "title"
        })
        |> Router.call(opts)

      assert %{status: 200} = conn

      assert [%{"value" => %{"id" => "e1", "title" => "Engineer"}}, _] =
               Jason.decode!(conn.resp_body)
    end

    @tag with_sql: [
           "CREATE TABLE queryable_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, secret_token TEXT NOT NULL)",
           "INSERT INTO queryable_users VALUES (1, 'Alice', 'supersecret123')"
         ]
    test "GET allows main where clauses outside queryable_columns", %{opts: opts} do
      conn =
        conn("GET", "/v1/shape", %{
          table: "queryable_users",
          offset: "-1",
          queryable_columns: "id,name",
          columns: "id,name",
          where: "secret_token LIKE 'super%'"
        })
        |> Router.call(opts)

      assert %{status: 200} = conn

      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "value" => %{"id" => "1", "name" => "Alice"}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = Jason.decode!(conn.resp_body)
    end

    @tag with_sql: [
           "CREATE TABLE employees (firm_id INT, id INT, PRIMARY KEY (firm_id, id))",
           "INSERT INTO employees VALUES (1, 1), (1, 2), (1, 3), (2, 1)"
         ]
    test "GET a where clause that compares rows selects the same in the snapshot and the log",
         %{opts: opts, db_conn: db_conn} do
      req = make_shape_req("employees", where: "(firm_id, id) > (1, 2)")
      keys = &for(%{"value" => %{"firm_id" => firm, "id" => id}} <- &1, do: {firm, id})

      assert {req, 200, snapshot} = shape_req(req, opts)
      assert Enum.sort(keys.(snapshot)) == [{"1", "3"}, {"2", "1"}]

      task = live_shape_req(req, opts)
      Postgrex.query!(db_conn, "INSERT INTO employees VALUES (1, 0), (0, 9), (2, 0), (1, 4)", [])

      assert {_req, 200, log} = Task.await(task)
      assert Enum.sort(keys.(log)) == [{"1", "4"}, {"2", "0"}]
    end

    test "GET rejects a row with nothing to compare it with", %{opts: opts} do
      assert {_, 400, %{"errors" => %{"where" => [message]}}} =
               make_shape_req("items", where: "(value, 'a') = 'a'") |> shape_req(opts)

      assert message =~ "a row can only be compared with a row"
    end

    test "GET rejects a where clause with a numeric literal above the precision limit", %{
      opts: opts
    } do
      conn =
        conn("GET", "/v1/shape", %{
          table: "items",
          offset: "-1",
          where: "0.1234567890123456 > 0"
        })
        |> Router.call(opts)

      assert %{status: 400} = conn
      assert %{"errors" => %{"where" => [message]}} = Jason.decode!(conn.resp_body)
      assert message =~ "numeric literal exceeds the 15 significant digits"
    end

    @tag with_sql: [
           ~s|CREATE TABLE employees (id INT PRIMARY KEY, "firmId" INT NOT NULL, amount NUMERIC, ref INT8)|,
           "INSERT INTO employees VALUES (1, 1, 123456789012345000, 123456789012345000)"
         ]
    test "GET refuses an int8 constant past the exact float64 range in every form", %{opts: opts} do
      for where <- [
            ~s|"firmId" = 1 AND amount <> 123456789012345000 + 0|,
            ~s|"firmId" = 1 AND amount < 123456789012345000 * 1|,
            ~s|amount = '123456789012345000'::int8::float8|,
            ~s|amount = CAST(123456789012345000 AS float8)|,
            ~s|amount = ANY(ARRAY[123456789012345000])|
          ] do
        assert {_, 400, %{"errors" => %{"where" => [message]}}} =
                 shape_req(make_shape_req("employees", where: where), opts)

        assert message =~ "exceeds the exact float64 integer range"
      end

      assert {_, 400, %{"errors" => %{"where" => [_]}}} =
               shape_req(make_shape_req("employees", where: "amount < 2 ^ 4194000"), opts)

      for where <- [
            "ref = 123456789012345000 + 0",
            "amount <> 9007199254740991 + 1",
            "amount < 2 ^ 60"
          ] do
        assert {_, 200, response} = shape_req(make_shape_req("employees", where: where), opts)
        assert for(%{"value" => %{"id" => id}} <- response, do: id) == ["1"]
      end
    end

    test "GET rejects a where clause whose error text looks like an error placeholder", %{
      opts: opts
    } do
      # A quoted identifier survives the parser intact, so the rejection message carries whatever
      # the request put in it — including the `%{name}` shape the error formatter substitutes.
      conn =
        conn("GET", "/v1/shape", %{
          table: "items",
          offset: "-1",
          where: ~s|"%{no_such_atom_in_this_vm}" = 1|
        })
        |> Router.call(opts)

      assert %{status: 400} = conn
      assert %{"errors" => %{"where" => [message]}} = Jason.decode!(conn.resp_body)
      assert message =~ "unknown reference"
    end

    @tag with_sql: [
           ~s|CREATE TABLE employees (id text COLLATE "en-US-x-icu" PRIMARY KEY, code text COLLATE "C", score numeric, tags text[])|,
           "INSERT INTO employees VALUES ('b', 'n', 1, '{a}'), ('z', 'a', 2, '{b,c}')"
         ]
    test "GET rejects text ordering under a locale collation and accepts byte order", %{
      opts: opts
    } do
      request = %{"table" => "employees", "offset" => "-1"}

      conn =
        conn("GET", "/v1/shape", Map.put(request, "where", "id > 'm'")) |> Router.call(opts)

      assert %{status: 400} = conn
      assert %{"errors" => %{"where" => [message]}} = Jason.decode!(conn.resp_body)
      assert message =~ ~s|add COLLATE "C" to the column|

      for where <- [
            "code > 'm'",
            ~s|"id" COLLATE "C" >= 'a' AND "id" COLLATE "C" < 'n'|,
            ~s|"tags" <@ '{a,b}'|,
            ~s|"tags" && '{a}'|
          ] do
        assert {_, 200, response} = shape_req(make_shape_req("employees", where: where), opts)
        assert for(%{"value" => %{"id" => id}} <- response, do: id) == ["b"]
      end

      req = make_shape_req("employees", log: "changes_only")

      assert {_, 200, _} =
               shape_req(req, opts, subset: %{where: "id > 'm' AND score > 0.1234567890123456"})
    end

    for {label, where, column, type} <- [
          {"an unpinned text range", "id > 'a'", "id", "text"},
          {"a long numeric literal", "score > 0.1234567890123456", "score", "numeric"}
        ] do
      @tag replication_opts_overrides: [slot_temporary?: false]
      @tag with_sql: [
             ~s|CREATE TABLE employees (id text COLLATE "en-US-x-icu" PRIMARY KEY, score numeric)|,
             "INSERT INTO employees VALUES ('b', 1)"
           ]
      test "GET resumes a stored shape with #{label}", ctx do
        alias Electric.Postgres.Inspector.DirectInspector
        alias Electric.Shapes.Api
        alias Electric.Shapes.Shape

        %{opts: opts, db_conn: db_conn, stack_id: stack_id} = ctx
        where = unquote(where)
        shape = Shape.new!("employees", inspector: {DirectInspector, db_conn})
        {other_handle, _} = Electric.Shapes.get_or_create_shape_handle(stack_id, shape)

        stored =
          shape
          |> Shape.to_json_safe()
          |> Map.put(:where, %{
            version: 1,
            query: where,
            used_refs: [[[unquote(column)], unquote(type)]]
          })
          |> Jason.encode!()
          |> Jason.decode!()

        assert {:ok, shape} = Shape.from_json_safe(stored)
        {handle, _} = Electric.Shapes.get_or_create_shape_handle(stack_id, shape)
        req = make_shape_req("employees", where: where)

        assert {_, 400, _} = shape_req(req, opts)
        assert {_, 400, _} = shape_req(req, opts, handle: "missing-handle", offset: "0_0")
        assert {_, 400, _} = shape_req(req, opts, handle: other_handle, offset: "0_0")

        assert {%{handle: ^handle} = resumed, 200, _} =
                 shape_req(req, opts, handle: handle, offset: "0_0")

        # Resuming at offset "0_0" only waits for snapshot start, not completion; wait for both
        # the snapshotter to finish and the catalog to record completion before restarting.
        assert Support.TestUtils.wait_until(fn ->
                 case Electric.Shapes.Consumer.whereis(stack_id, handle) do
                   pid when is_pid(pid) ->
                     is_nil(:sys.get_state(pid).snapshotter) and
                       Electric.ShapeCache.ShapeStatus.ShapeDb.snapshot_complete?(
                         stack_id,
                         handle
                       ) ==
                         true

                   nil ->
                     false
                 end
               end)

        ctx = Map.merge(ctx, restart_complete_stack(ctx))
        opts = Router.init(build_router_opts(ctx))
        assert {:ok, %Shape{}} = Electric.Shapes.fetch_shape_by_handle(stack_id, handle)
        assert {%{handle: ^handle} = resumed, 200, _} = shape_req(resumed, opts)

        task = live_shape_req(resumed, opts)
        Postgrex.query!(db_conn, "INSERT INTO employees VALUES ('c', 2)", [])
        assert {%{handle: ^handle}, 200, response} = Task.await(task)
        assert "c" in for(%{"value" => %{"id" => id}} <- response, do: id)

        assert {:ok, validated} =
                 Api.validate_params(opts[:api], Map.merge(req, %{handle: handle, offset: "0_0"}))

        :ok = Electric.Shapes.clean_shape(stack_id, handle)
        assert {:error, %{status: 409}} = Api.load_shape_info(validated)
        assert :error = Electric.Shapes.fetch_handle_by_shape(stack_id, shape)
      end
    end

    @tag with_sql: [
           "CREATE TABLE queryable_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, secret_token TEXT NOT NULL)",
           "INSERT INTO queryable_users VALUES (1, 'Alice', 'supersecret123')"
         ]
    test "GET rejects selected columns outside queryable_columns", %{opts: opts} do
      conn =
        conn("GET", "/v1/shape", %{
          table: "queryable_users",
          offset: "-1",
          queryable_columns: "id,name",
          columns: "id,name,secret_token"
        })
        |> Router.call(opts)

      assert %{status: 400} = conn

      assert %{
               "errors" => %{
                 "columns" => ["The following columns are not found on the table: secret_token"]
               }
             } = Jason.decode!(conn.resp_body)
    end

    @tag with_sql: [
           "CREATE TABLE queryable_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, secret_token TEXT NOT NULL)",
           "INSERT INTO queryable_users VALUES (1, 'Alice', 'supersecret123')"
         ]
    test "GET defaults selected columns to queryable_columns when columns are omitted", %{
      opts: opts
    } do
      conn =
        conn("GET", "/v1/shape", %{
          table: "queryable_users",
          offset: "-1",
          queryable_columns: "id,name"
        })
        |> Router.call(opts)

      assert %{status: 200} = conn

      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "value" => %{"id" => "1", "name" => "Alice"}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = Jason.decode!(conn.resp_body)
    end

    test "GET works when there are changes not related to the shape in the same txn", %{
      opts: opts,
      db_conn: db_conn
    } do
      where = "value ILIKE 'yes%'"

      conn =
        conn("GET", "/v1/shape?table=items", %{offset: "-1", where: where})
        |> Router.call(opts)

      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)

      response = Jason.decode!(conn.resp_body)

      # Should contain only the snapshot-end control message (no data records)
      assert length(response) == 1

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(response, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))

      task =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=items", %{
            offset: "0_0",
            handle: shape_handle,
            where: where,
            live: true
          })
          |> Router.call(opts)
        end)

      Postgrex.query!(
        db_conn,
        "INSERT INTO items (id, value) VALUES (gen_random_uuid(), $1), (gen_random_uuid(), $2)",
        ["yes!", "no :("]
      )

      assert %{status: 200} = conn = Task.await(task)

      assert [%{"value" => %{"value" => "yes!"}}, _] = Jason.decode!(conn.resp_body)
      new_offset = get_resp_last_offset(conn)

      assert %{status: 200} =
               conn =
               conn("GET", "/v1/shape?table=items", %{
                 offset: new_offset,
                 handle: shape_handle,
                 where: where
               })
               |> Router.call(opts)

      assert [_] = Jason.decode!(conn.resp_body)
    end

    @tag with_sql: [
           "CREATE TABLE wide_table (id BIGINT PRIMARY KEY, value1 TEXT NOT NULL, value2 TEXT NOT NULL, value3 TEXT NOT NULL)",
           "INSERT INTO wide_table VALUES (1, 'test value 1', 'test value 1', 'test value 1')"
         ]
    test "GET receives old rows in updates when replica=full", %{opts: opts, db_conn: db_conn} do
      conn =
        conn("GET", "/v1/shape?table=wide_table&offset=-1&replica=full") |> Router.call(opts)

      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)
      json_body = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert length(json_body) == 2

      assert %{
               "value" => %{"id" => _, "value1" => _, "value2" => _, "value3" => _},
               "key" => key
             } = Enum.find(json_body, &Map.has_key?(&1, "key"))

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(json_body, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))

      # Old value cannot be present on the data records in the snapshot
      data_records = Enum.filter(json_body, &Map.has_key?(&1, "key"))
      refute Enum.any?(data_records, &Map.has_key?(&1, "old_value"))

      task =
        Task.async(fn ->
          conn(
            "GET",
            "/v1/shape?table=wide_table&offset=0_0&handle=#{shape_handle}&live&replica=full"
          )
          |> Router.call(opts)
        end)

      Postgrex.query!(db_conn, "UPDATE wide_table SET value2 = 'test value 2' WHERE id = 1", [])

      assert %{status: 200} = conn = Task.await(task)

      # No extra keys should be present, so this is a pin
      value = %{
        "id" => "1",
        "value2" => "test value 2",
        "value1" => "test value 1",
        "value3" => "test value 1"
      }

      old_value = %{
        "value2" => "test value 1"
      }

      assert [%{"key" => ^key, "value" => ^value, "old_value" => ^old_value}, @up_to_date] =
               Jason.decode!(conn.resp_body)
    end

    @tag additional_fields: "num INTEGER NOT NULL"
    @tag with_sql: [
           "INSERT INTO serial_ids (id, num) VALUES (1, 1), (2, 10)"
         ]
    test "GET returns correct INSERT and DELETE operations that have been converted from UPDATEs",
         %{opts: opts, db_conn: db_conn} do
      where = "num > 5"

      # Verify that a single row is in-shape initially.
      conn =
        conn("GET", "/v1/shape?table=serial_ids", %{offset: "-1", where: where})
        |> Router.call(opts)

      assert %{status: 200} = conn

      shape_handle = get_resp_shape_handle(conn)
      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               op = %{
                 "headers" => %{"operation" => "insert", "relation" => ["public", "serial_ids"]},
                 "key" => ~s|"public"."serial_ids"/"2"|,
                 "value" => %{"id" => "2", "num" => "10"}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      assert op == %{
               "headers" => %{"operation" => "insert", "relation" => ["public", "serial_ids"]},
               "key" => ~s|"public"."serial_ids"/"2"|,
               "value" => %{"id" => "2", "num" => "10"}
             }

      # Insert more rows and verify their delivery to a live shape subscriber.
      Postgrex.query!(db_conn, "INSERT INTO serial_ids(id, num) VALUES (3, 8), (4, 9)", [])

      task =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=serial_ids", %{
            offset: "0_0",
            handle: shape_handle,
            where: where,
            live: true
          })
          |> Router.call(opts)
        end)

      assert %{status: 200} = conn = Task.await(task)
      new_offset = get_resp_last_offset(conn)
      assert [op1, op2, @up_to_date] = Jason.decode!(conn.resp_body)

      assert [
               %{
                 "headers" => %{"operation" => "insert", "relation" => ["public", "serial_ids"]},
                 "key" => ~s|"public"."serial_ids"/"3"|,
                 "value" => %{"id" => "3", "num" => "8"}
               },
               %{
                 "headers" => %{"operation" => "insert", "relation" => ["public", "serial_ids"]},
                 "key" => ~s|"public"."serial_ids"/"4"|,
                 "value" => %{"id" => "4", "num" => "9"}
               }
             ] = [op1, op2]

      # Simulate a move-in and a move-out and verify their correct delivery as INSERT and
      # DELETE operations, respectively.
      task =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=serial_ids", %{
            offset: new_offset,
            handle: shape_handle,
            where: where,
            live: true
          })
          |> Router.call(opts)
        end)

      Postgrex.transaction(db_conn, fn conn ->
        Postgrex.query!(conn, "UPDATE serial_ids SET num = 6 WHERE id = 1", [])
        Postgrex.query!(conn, "UPDATE serial_ids SET num = 5 WHERE id = 3", [])
      end)

      assert %{status: 200} = conn = Task.await(task)
      assert [op1, op2, @up_to_date] = Jason.decode!(conn.resp_body)

      assert [
               %{
                 "headers" => %{
                   "operation" => "insert",
                   "relation" => ["public", "serial_ids"],
                   "lsn" => op1_lsn,
                   "op_position" => op1_op_position
                 },
                 "key" => ~s|"public"."serial_ids"/"1"|,
                 "value" => %{"id" => "1", "num" => "6"}
               },
               %{
                 "headers" => %{
                   "operation" => "delete",
                   "relation" => ["public", "serial_ids"],
                   "lsn" => op2_lsn,
                   "op_position" => op2_op_position,
                   "last" => true
                 },
                 "key" => ~s|"public"."serial_ids"/"3"|,
                 "value" => %{"id" => "3"}
               }
             ] = [op1, op2]

      {:ok, last_log_offset} = LogOffset.from_string(get_resp_last_offset(conn))

      # Verify that both ops share the same tx offset and differ in their op offset by a known
      # amount.
      op1_log_offset = LogOffset.new(String.to_integer(op1_lsn), op1_op_position)
      op2_log_offset = LogOffset.new(String.to_integer(op2_lsn), op2_op_position)

      assert op2_log_offset == last_log_offset

      # An UPDATE op always increments the log offset by two to accommodate a possible split
      # into two operations when the PK changes. Hence the distance of 2 between op1 and op2.
      assert op2_log_offset == LogOffset.increment(op1_log_offset, 2)
    end

    @tag additional_fields: "num INTEGER NOT NULL"
    @tag with_sql: [
           "INSERT INTO serial_ids (id, num) VALUES (1, 1), (2, 2), (10, 10), (20, 20)"
         ]
    test "GET returns correct INSERT and DELETE operations that have been converted from UPDATEs of PK columns",
         %{opts: opts, db_conn: db_conn} do
      where = "id < 10"

      # Verify that a two rows are in-shape initially.
      conn =
        conn("GET", "/v1/shape?table=serial_ids", %{offset: "-1", where: where})
        |> Router.call(opts)

      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)
      response = Jason.decode!(conn.resp_body)

      # Should contain 2 data records and the snapshot-end control message
      assert length(response) == 3

      # Filter out control messages to get just the data records
      data_records = Enum.filter(response, &Map.has_key?(&1, "key"))
      assert length(data_records) == 2

      assert [op1, op2] = data_records

      assert [op1, op2] == [
               %{
                 "headers" => %{"operation" => "insert", "relation" => ["public", "serial_ids"]},
                 "key" => ~s|"public"."serial_ids"/"1"|,
                 "value" => %{"id" => "1", "num" => "1"}
               },
               %{
                 "headers" => %{"operation" => "insert", "relation" => ["public", "serial_ids"]},
                 "key" => ~s|"public"."serial_ids"/"2"|,
                 "value" => %{"id" => "2", "num" => "2"}
               }
             ]

      # Simulate a move-in and a move-out by changing the PK of some rows.
      task =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=serial_ids", %{
            offset: "0_0",
            handle: shape_handle,
            where: where,
            live: true
          })
          |> Router.call(opts)
        end)

      Postgrex.transaction(db_conn, fn conn ->
        Postgrex.query!(conn, "UPDATE serial_ids SET id = 3 WHERE id = 20", [])
        Postgrex.query!(conn, "UPDATE serial_ids SET id = 11 WHERE id = 2", [])
      end)

      assert %{status: 200} = conn = Task.await(task)
      assert [op1, op2, @up_to_date] = Jason.decode!(conn.resp_body)

      assert [
               %{
                 "headers" => %{
                   "operation" => "insert",
                   "relation" => ["public", "serial_ids"],
                   "lsn" => op1_lsn,
                   "op_position" => op1_op_position
                 },
                 "key" => ~s|"public"."serial_ids"/"3"|,
                 "value" => %{"id" => "3", "num" => "20"}
               },
               %{
                 "headers" => %{
                   "operation" => "delete",
                   "relation" => ["public", "serial_ids"],
                   "lsn" => op2_lsn,
                   "op_position" => op2_op_position
                 },
                 "key" => ~s|"public"."serial_ids"/"2"|,
                 "value" => %{"id" => "2"}
               }
             ] = [op1, op2]

      {:ok, last_log_offset} = LogOffset.from_string(get_resp_last_offset(conn))

      # Verify that both ops share the same tx offset and differ in their op offset by a known
      # amount.
      op1_log_offset = LogOffset.new(String.to_integer(op1_lsn), op1_op_position)
      op2_log_offset = LogOffset.new(String.to_integer(op2_lsn), op2_op_position)

      assert op2_log_offset == last_log_offset

      # An UPDATE op always increments the log offset by two to accommodate a possible split
      # into two operations when the PK changes. Hence the distance of 2 between op1 and op2.
      assert op2_log_offset == LogOffset.increment(op1_log_offset, 2)
    end

    @tag with_sql: [
           "CREATE TABLE large_rows_table (id BIGINT PRIMARY KEY, value TEXT NOT NULL)"
         ]
    test "GET receives chunked results based on size", %{
      opts: opts,
      db_conn: db_conn
    } do
      threshold = Electric.ShapeCache.LogChunker.default_chunk_size_threshold()

      first_val = String.duplicate("a", round(threshold * 0.6))
      second_val = String.duplicate("b", round(threshold * 0.7))
      third_val = String.duplicate("c", round(threshold * 0.4))

      conn = conn("GET", "/v1/shape?table=large_rows_table&offset=-1") |> Router.call(opts)
      assert %{status: 200} = conn
      [shape_handle] = Plug.Conn.get_resp_header(conn, "electric-handle")
      [next_offset] = Plug.Conn.get_resp_header(conn, "electric-offset")

      response = Jason.decode!(conn.resp_body)

      # Should contain only the snapshot-end control message (no data records)
      assert length(response) == 1

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(response, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))

      # Use a live request to ensure data has been ingested
      task =
        Task.async(fn ->
          conn(
            "GET",
            "/v1/shape?table=large_rows_table&offset=#{next_offset}&handle=#{shape_handle}&live"
          )
          |> Router.call(opts)
        end)

      Postgrex.query!(db_conn, "INSERT INTO large_rows_table VALUES (1, $1), (2, $2), (3, $3)", [
        first_val,
        second_val,
        third_val
      ])

      assert %{status: 200} = Task.await(task)

      conn =
        conn(
          "GET",
          "/v1/shape?table=large_rows_table&offset=#{next_offset}&handle=#{shape_handle}"
        )
        |> Router.call(opts)

      assert %{status: 200} = conn

      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "value" => %{"id" => "1", "value" => ^first_val},
                 "key" => _
               },
               %{
                 "headers" => %{"operation" => "insert"},
                 "value" => %{"id" => "2", "value" => ^second_val},
                 "key" => _
               }
             ] = Jason.decode!(conn.resp_body)

      [next_offset] = Plug.Conn.get_resp_header(conn, "electric-offset")

      conn =
        conn(
          "GET",
          "/v1/shape?table=large_rows_table&offset=#{next_offset}&handle=#{shape_handle}"
        )
        |> Router.call(opts)

      assert %{status: 200} = conn

      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "value" => %{"id" => "3", "value" => ^third_val},
                 "key" => _
               },
               %{
                 "headers" => %{"control" => "up-to-date"}
               }
             ] = Jason.decode!(conn.resp_body)
    end

    test "GET receives 409 when shape handle does not match shape definition", %{
      opts: opts
    } do
      where = "value ILIKE 'yes%'"

      # Initial shape request
      # forces the shape to be created
      conn =
        conn("GET", "/v1/shape?table=items", %{offset: "-1", where: where})
        |> Router.call(opts)

      assert %{status: 200} = conn
      assert conn.resp_body != ""

      shape_handle = get_resp_shape_handle(conn)
      [next_offset] = Plug.Conn.get_resp_header(conn, "electric-offset")

      # Make the next request but forget to include the where clause
      conn =
        conn("GET", "/v1/shape?table=items", %{offset: next_offset, handle: shape_handle})
        |> Router.call(opts)

      assert %{status: 409} = conn

      assert Jason.decode!(conn.resp_body) == [
               %{"headers" => %{"control" => "must-refetch"}}
             ]

      new_shape_handle = get_resp_header(conn, "electric-handle")
      assert new_shape_handle != shape_handle
    end

    test "GET receives 409 to a newly created shape when shape handle is not found and no shape matches the shape definition",
         %{
           opts: opts
         } do
      # Make the next request but forget to include the where clause
      conn =
        conn("GET", "/v1/shape?table=items&unrelated=foo", %{offset: "0_0", handle: "nonexistent"})
        |> Router.call(opts)

      assert %{status: 409} = conn
      assert conn.resp_body == Jason.encode!([%{headers: %{control: "must-refetch"}}])
      assert new_shape_handle = get_resp_header(conn, "electric-handle")
      assert is_binary(new_shape_handle)
    end

    test "GET receives 409 when shape handle is not found but there is another shape matching the definition",
         %{
           opts: opts
         } do
      where = "value ILIKE 'yes%'"

      # Initial shape request
      # forces the shape to be created
      conn =
        conn("GET", "/v1/shape?table=items", %{offset: "-1", where: where})
        |> Router.call(opts)

      assert %{status: 200} = conn
      assert conn.resp_body != ""

      shape_handle = get_resp_shape_handle(conn)

      # Request the same shape definition but with invalid shape_handle
      conn =
        conn("GET", "/v1/shape?table=items", %{
          offset: "0_0",
          handle: "nonexistent",
          where: where
        })
        |> Router.call(opts)

      assert %{status: 409} = conn
      [^shape_handle] = Plug.Conn.get_resp_header(conn, "electric-handle")
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "GET returns a 409 on a truncate and can follow a new shape afterwards", %{
      opts: opts,
      db_conn: db_conn
    } do
      conn = Router.call(conn("GET", "/v1/shape?table=items&offset=-1"), opts)

      assert %{status: 200} = conn
      handle = get_resp_shape_handle(conn)
      offset = get_resp_last_offset(conn)
      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => _,
                 "value" => %{"value" => "test value 1"}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      task =
        Task.async(fn ->
          Router.call(
            conn("GET", "/v1/shape?table=items&offset=#{offset}&handle=#{handle}&live"),
            opts
          )
        end)

      Postgrex.query!(db_conn, "INSERT INTO items VALUES (gen_random_uuid(), 'test value 2')", [])

      conn = Task.await(task)

      assert %{status: 200} = conn
      assert ^handle = get_resp_shape_handle(conn)
      offset = get_resp_last_offset(conn)
      assert [%{"value" => %{"value" => "test value 2"}}, _] = Jason.decode!(conn.resp_body)

      task =
        Task.async(fn ->
          Router.call(
            conn("GET", "/v1/shape?table=items&offset=#{offset}&handle=#{handle}&live"),
            opts
          )
        end)

      Postgrex.query!(db_conn, "TRUNCATE TABLE items", [])
      assert %{status: 409} = conn = Task.await(task)
      assert [%{"headers" => %{"control" => "must-refetch"}}] = Jason.decode!(conn.resp_body)

      conn =
        Router.call(conn("GET", "/v1/shape?table=items&offset=-1"), opts)

      assert %{status: 200} = conn
      new_handle = get_resp_shape_handle(conn)
      refute new_handle == handle
      offset = get_resp_last_offset(conn)
      response = Jason.decode!(conn.resp_body)

      # Should contain only the snapshot-end control message (no data records)
      assert length(response) == 1

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(response, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))

      task =
        Task.async(fn ->
          Router.call(
            conn("GET", "/v1/shape?table=items&offset=#{offset}&handle=#{new_handle}&live"),
            opts
          )
        end)

      Postgrex.query!(db_conn, "INSERT INTO items VALUES (gen_random_uuid(), 'test value 3')", [])

      conn = Task.await(task)

      assert %{status: 200} = conn
      assert ^new_handle = get_resp_shape_handle(conn)

      assert [%{"value" => %{"value" => "test value 3"}}, @up_to_date] =
               Jason.decode!(conn.resp_body)
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "HEAD receives all headers", %{opts: opts} do
      conn_res =
        conn("GET", "/v1/shape?table=items&offset=-1")
        |> Router.call(opts)

      assert %{status: 200} = conn_res
      assert conn_res.resp_body != ""

      get_response_headers =
        conn_res.resp_headers
        |> Enum.filter(&(Kernel.elem(&1, 0) != "x-request-id"))

      conn =
        conn("HEAD", "/v1/shape?table=items&offset=-1")
        |> Router.call(opts)

      assert %{status: 200} = conn

      head_response_headers =
        conn.resp_headers
        |> Enum.filter(&(Kernel.elem(&1, 0) != "x-request-id"))

      assert get_response_headers == head_response_headers
      assert conn.resp_body == ""
    end

    @tag with_sql: [
           "INSERT INTO items SELECT gen_random_uuid(), repeat('snapshot payload ', 32) FROM generate_series(1, 5000)"
         ]
    test "full-provenance HEAD does not materialize a populated shape", %{
      opts: opts,
      stack_id: stack_id
    } do
      Electric.StackConfig.put(stack_id, :full_xid_source_positions_ready, true)
      Electric.StackConfig.put(stack_id, :full_xid_source_generation, "probe-generation")
      opts = Keyword.update!(opts, :api, &%{&1 | feature_flags: ["full_xid_source_positions"]})

      assert Electric.ShapeCache.ShapeStatus.list_shapes(stack_id) == []

      response =
        conn("HEAD", "/v1/shape?table=items&offset=-1&source_positions=full_xid")
        |> Router.call(opts)

      assert %{status: 200, resp_body: ""} = response

      assert Plug.Conn.get_resp_header(response, "electric-source-generation") == [
               "probe-generation"
             ]

      assert Electric.ShapeCache.ShapeStatus.list_shapes(stack_id) == []
    end

    test "OPTIONS receives supported methods", %{opts: opts} do
      conn =
        conn("OPTIONS", "/v1/shape?table=items")
        |> Router.call(opts)

      assert %{status: 204} = conn

      allowed_methods =
        conn
        |> Plug.Conn.get_resp_header("access-control-allow-methods")
        |> List.first("")
        |> String.split(",")
        |> Enum.map(&String.trim/1)
        |> MapSet.new()

      assert allowed_methods == MapSet.new(["GET", "POST", "HEAD", "OPTIONS", "DELETE"])
    end

    test "OPTIONS on a percent-encoded shape path still receives shape methods", %{opts: opts} do
      # `%73` decodes to `s`, so `match/2` dispatches this to the shape handler.
      # CORS headers must follow the route the router resolved (plug_route), not
      # the never-decoded path_info — otherwise this falls back to the default
      # GET/HEAD method list.
      conn =
        conn("OPTIONS", "/v1/%73hape?table=items")
        |> Router.call(opts)

      assert %{status: 204} = conn

      allowed_methods =
        conn
        |> Plug.Conn.get_resp_header("access-control-allow-methods")
        |> List.first("")
        |> String.split(",")
        |> Enum.map(&String.trim/1)
        |> MapSet.new()

      assert allowed_methods == MapSet.new(["GET", "POST", "HEAD", "OPTIONS", "DELETE"])
    end

    @tag slow: true
    test "GET with a concurrent transaction doesn't crash irrecoverably", %{
      opts: opts,
      db_conn: db_conn
    } do
      # Start a transaction that has a lock on `items`.
      child =
        start_supervised!(
          Supervisor.child_spec(
            {
              Task,
              fn ->
                Postgrex.transaction(
                  db_conn,
                  fn tx_conn ->
                    Postgrex.query!(
                      tx_conn,
                      "INSERT INTO items VALUES (gen_random_uuid(), 'test value')",
                      []
                    )

                    receive(do: (:continue -> :ok))
                  end,
                  timeout: :infinity
                )
              end
            },
            restart: :temporary
          )
        )

      # This can't alter the publication, so crashes
      assert %{status: 503, resp_body: body} =
               conn("GET", "/v1/shape?table=items&offset=-1")
               |> Router.call(opts)

      assert %{"message" => "Snapshot timed out while waiting for a table lock"} =
               Jason.decode!(body)

      # Now we can continue
      ref = Process.monitor(child)
      send(child, :continue)
      assert_receive {:DOWN, ^ref, :process, _pid, _reason}

      # TODO: fix issue with shape crashing before it is initialised
      Process.sleep(100)

      # This should work now
      assert %{status: 200, resp_body: body} =
               conn("GET", "/v1/shape?table=items&offset=-1")
               |> Router.call(opts)

      assert [_, %{"headers" => %{"control" => "snapshot-end"}}] = Jason.decode!(body)

      # And the identity should be correctly set too
      assert %{rows: [["f"]]} =
               Postgrex.query!(
                 db_conn,
                 """
                 SELECT relreplident
                 FROM pg_class
                 JOIN pg_namespace ON relnamespace = pg_namespace.oid
                 WHERE relname = $2 AND nspname = $1
                 """,
                 ["public", "items"]
               )
    end

    @tag with_sql: [
           "CREATE TABLE nullability_test (id INT PRIMARY KEY, value TEXT NOT NULL)"
         ]
    test "GET never claims not_null for a column a migration can relax", %{
      opts: opts,
      db_conn: db_conn
    } do
      conn =
        conn("GET", "/v1/shape?table=nullability_test&offset=-1")
        |> Router.call(opts)

      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)
      offset = get_resp_last_offset(conn)
      initial_schema = get_resp_schema(conn)

      # The key column cannot be relaxed without dropping the key, so its claim survives; `value`
      # is NOT NULL in the catalog right now and is deliberately not advertised as such, because a
      # client latches this schema at subscribe time and only ever sees it once.
      assert initial_schema["id"]["not_null"]
      refute initial_schema["value"]["not_null"]

      task =
        Task.async(fn ->
          conn(
            "GET",
            "/v1/shape?table=nullability_test&offset=#{offset}&handle=#{shape_handle}&live"
          )
          |> Router.call(opts)
        end)

      Postgrex.query!(
        db_conn,
        "ALTER TABLE nullability_test ALTER COLUMN value DROP NOT NULL",
        []
      )

      Postgrex.query!(db_conn, "INSERT INTO nullability_test (id, value) VALUES (1, NULL)", [])
      assert %{status: 200} = Task.await(task)

      # The row that used to contradict the schema is served on the same shape, and the schema it
      # was subscribed under still describes it.
      assert %{status: 200} =
               conn =
               conn(
                 "GET",
                 "/v1/shape?table=nullability_test&offset=#{offset}&handle=#{shape_handle}"
               )
               |> Router.call(opts)

      refute get_resp_schema(conn)["value"]["not_null"]
      assert get_resp_schema(conn)["id"]["not_null"]
    end

    # Nothing is written before the change, so the first thing the stream says of the table already
    # has the new type.
    for {reads, params} <- [
          {"sends", [columns: "id,rank"]},
          {"only filters on", [columns: "id,name", where: "rank > 5"]}
        ],
        {kind, tables} <- [
          {"plain", ["CREATE TABLE employees (id INT PRIMARY KEY, name TEXT, rank INT)"]},
          {"partitioned",
           [
             "CREATE TABLE employees (id INT PRIMARY KEY, name TEXT, rank INT) PARTITION BY RANGE (id)",
             "CREATE TABLE employees_all PARTITION OF employees DEFAULT"
           ]},
          {"twice partitioned",
           [
             "CREATE TABLE employees (id INT PRIMARY KEY, name TEXT, rank INT) PARTITION BY RANGE (id)",
             "CREATE TABLE employees_all PARTITION OF employees DEFAULT PARTITION BY RANGE (id)",
             "CREATE TABLE employees_all_all PARTITION OF employees_all DEFAULT"
           ]}
        ] do
      @tag with_sql: tables
      test "GET starts a shape on a #{kind} table over when a column it #{reads} changes type",
           %{opts: opts, db_conn: db_conn} do
        request = make_shape_req("employees", unquote(params))
        assert {req, 200, _} = shape_req(request, opts)

        Postgrex.query!(db_conn, "ALTER TABLE employees ALTER rank TYPE BIGINT", [])
        Postgrex.query!(db_conn, "INSERT INTO employees VALUES (1, 'a', 30000000000)", [])

        assert Support.TestUtils.wait_until(fn -> match?({_, 409, _}, shape_req(req, opts)) end)
        assert {_, 200, [%{"value" => %{"id" => "1"}} | _]} = shape_req(request, opts)
      end
    end

    # The type stays text, so the relation message does not show the change. Postgres now finds rows
    # the shape does not, and the clause is one the service refuses for such a column.
    for {kind, tables} <- [
          {"plain", ["CREATE TABLE employees (id INT PRIMARY KEY, name TEXT)"]},
          {"twice partitioned",
           [
             "CREATE TABLE employees (id INT PRIMARY KEY, name TEXT) PARTITION BY RANGE (id)",
             "CREATE TABLE employees_all PARTITION OF employees DEFAULT PARTITION BY RANGE (id)",
             "CREATE TABLE employees_all_all PARTITION OF employees_all DEFAULT"
           ]}
        ] do
      @tag with_sql: [
             "CREATE COLLATION caseless (provider = icu, locale = 'und-u-ks-level2', deterministic = false)"
             | tables
           ]
      test "GET refuses a shape it served on a #{kind} table once its filter compares under a nondeterministic collation",
           %{opts: opts, db_conn: db_conn} do
        request = make_shape_req("employees", columns: "id", where: "name = 'north'")
        assert {req, 200, _} = shape_req(request, opts)

        Postgrex.query!(
          db_conn,
          "ALTER TABLE employees ALTER name TYPE TEXT COLLATE caseless",
          []
        )

        Postgrex.query!(db_conn, "INSERT INTO employees VALUES (1, 'North')", [])

        assert Support.TestUtils.wait_until(fn -> match?({_, 400, _}, shape_req(req, opts)) end)
        assert {_, 400, _} = shape_req(request, opts)
      end
    end

    @tag with_sql: [
           "CREATE TABLE employees (id INT, division_id INT, PRIMARY KEY (id, division_id)) PARTITION BY RANGE (id)",
           "CREATE TABLE employees_1 PARTITION OF employees FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (division_id)",
           "CREATE TABLE employees_1_1 PARTITION OF employees_1 FOR VALUES FROM (0) TO (10)"
         ]
    test "GET sends the changes of a partition of a partition to a shape on the root",
         %{opts: opts, db_conn: db_conn} do
      assert {req, 200, _} = shape_req(make_shape_req("employees"), opts)

      for {statement, id, operation} <- [
            {"INSERT INTO employees VALUES (1, 1), (2, 1)", "2", "insert"},
            {"DELETE FROM employees WHERE id = 1", "1", "delete"}
          ] do
        Postgrex.query!(db_conn, statement, [])

        assert Support.TestUtils.wait_until(fn ->
                 assert {_, 200, rows} = shape_req(req, opts)

                 Enum.any?(
                   rows,
                   &match?(
                     %{"headers" => %{"operation" => ^operation}, "value" => %{"id" => ^id}},
                     &1
                   )
                 )
               end)
      end
    end

    @tag with_sql: [
           "CREATE TABLE employees (id INT PRIMARY KEY, rank INT, double INT GENERATED ALWAYS AS (rank * 2) STORED) PARTITION BY RANGE (id)",
           "CREATE TABLE employees_1 PARTITION OF employees FOR VALUES FROM (0) TO (10)",
           "CREATE TABLE employees_2 PARTITION OF employees FOR VALUES FROM (10) TO (20)"
         ]
    test "GET starts a shape on a partitioned table over once, whichever partition is written first",
         %{opts: opts, db_conn: db_conn} do
      request = make_shape_req("employees", columns: "id,rank")
      assert {req, 200, _} = shape_req(request, opts)

      insert = fn id ->
        Postgrex.query!(db_conn, "INSERT INTO employees (id, rank) VALUES ($1, 1)", [id])
      end

      receives = fn req, id ->
        Support.TestUtils.wait_until(fn ->
          assert {_, 200, rows} = shape_req(req, opts)
          Enum.any?(rows, &match?(%{"value" => %{"id" => ^id}}, &1))
        end)
      end

      # Every partition has been described with the old type
      insert.(1)
      insert.(11)
      assert receives.(req, "11")

      Postgrex.query!(db_conn, "ALTER TABLE employees DROP double, ALTER rank TYPE BIGINT", [])
      insert.(2)
      assert Support.TestUtils.wait_until(fn -> match?({_, 409, _}, shape_req(req, opts)) end)

      assert {req, 200, _} = shape_req(request, opts)
      insert.(12)
      assert receives.(req, "12")
    end

    @tag with_sql: [
           "CREATE TABLE droppability_test (id INT PRIMARY KEY, value TEXT NOT NULL)",
           "INSERT INTO droppability_test (id, value) VALUES (1, 'test')"
         ]
    test "Recreating the table causes a 409", %{
      opts: opts,
      db_conn: db_conn,
      publication_name: publication_name
    } do
      assert %{status: 200} =
               conn =
               conn("GET", "/v1/shape", %{table: "droppability_test", offset: "-1"})
               |> Router.call(opts)

      shape_handle = get_resp_shape_handle(conn)

      task =
        Task.async(fn ->
          conn(
            "GET",
            "/v1/shape?table=droppability_test&offset=0_0&handle=#{shape_handle}&live"
          )
          |> Router.call(opts)
        end)

      Postgrex.query!(db_conn, "DROP TABLE droppability_test", [])

      Postgrex.query!(
        db_conn,
        "CREATE TABLE droppability_test (id INT PRIMARY KEY, value TEXT NOT NULL)",
        []
      )

      # The table will not be automatically added to the publication, however since we have
      # the table definition cached with old OID and column information, any further shape creation
      # with where clauses will cause us to run a `ALTER PUBLICATION SET ...` command effectively re-adding
      # the table. This emulates that behaviour.
      Postgrex.query!(
        db_conn,
        "ALTER PUBLICATION #{publication_name} ADD TABLE droppability_test",
        []
      )

      Postgrex.query!(db_conn, "INSERT INTO droppability_test (id, value) VALUES (1, 'test')", [])

      # The DDL can outlast the long poll on a busy database, and the request then answers
      # up-to-date with nothing new; a client polls again from the same offset.
      assert %{status: 409} =
               [Task.await(task)]
               |> Stream.concat(
                 Stream.repeatedly(fn ->
                   conn(
                     "GET",
                     "/v1/shape?table=droppability_test&offset=0_0&handle=#{shape_handle}&live"
                   )
                   |> Router.call(opts)
                 end)
               )
               |> Stream.take(6)
               |> Enum.find(&(&1.status != 200))

      assert %{status: 409} =
               conn("GET", "/v1/shape", %{
                 table: "droppability_test",
                 offset: "0_0",
                 handle: shape_handle
               })
               |> Router.call(opts)
    end

    @tag with_sql: [
           "CREATE TABLE droppability_test (id INT PRIMARY KEY, value TEXT NOT NULL)",
           "INSERT INTO droppability_test (id, value) VALUES (1, 'old')"
         ]
    test "recreating the table while its shape has no consumer serves the new table", %{
      opts: opts,
      db_conn: db_conn,
      stack_id: stack_id,
      publication_name: publication_name
    } do
      request = fn params ->
        conn("GET", "/v1/shape", Map.merge(%{table: "droppability_test"}, params))
        |> Router.call(opts)
      end

      assert %{status: 200} = conn = request.(%{offset: "-1"})
      shape_handle = get_resp_shape_handle(conn)

      # as a consumer nothing has asked for in a while does
      Electric.Shapes.ConsumerRegistry.enable_suspend(stack_id, 1, 1, 2)

      assert Support.TestUtils.wait_until(fn ->
               is_nil(Electric.Shapes.Consumer.whereis(stack_id, shape_handle))
             end)

      for sql <- [
            "DROP TABLE droppability_test",
            "CREATE TABLE droppability_test (id INT PRIMARY KEY, value TEXT NOT NULL)",
            "ALTER PUBLICATION #{publication_name} ADD TABLE droppability_test",
            "INSERT INTO droppability_test (id, value) VALUES (1, 'new')"
          ],
          do: Postgrex.query!(db_conn, sql, [])

      assert Support.TestUtils.wait_until(fn ->
               request.(%{offset: "0_0", handle: shape_handle}).status == 409
             end)

      assert %{status: 200} = conn = request.(%{offset: "-1"})
      assert get_resp_shape_handle(conn) != shape_handle
      assert [%{"value" => %{"value" => "new"}} | _] = Jason.decode!(conn.resp_body)
    end

    @tag with_sql: [
           "CREATE TABLE droppability_test (id INT PRIMARY KEY, value TEXT NOT NULL)",
           "INSERT INTO droppability_test (id, value) VALUES (1, 'test')"
         ]
    test "recreating the table with a different column set doesn't trigger a failure", %{
      opts: opts,
      db_conn: db_conn
    } do
      assert %{status: 200} =
               conn("GET", "/v1/shape", %{
                 table: "droppability_test",
                 offset: "-1"
               })
               |> Router.call(opts)

      Postgrex.query!(db_conn, "DROP TABLE droppability_test", [])

      Postgrex.query!(
        db_conn,
        "CREATE TABLE droppability_test (id INT PRIMARY KEY, column_other_than_value TEXT NOT NULL)",
        []
      )

      assert %{status: 409} =
               conn("GET", "/v1/shape", %{
                 table: "droppability_test",
                 offset: "-1",
                 where: "value = 'test' AND 2 = 2"
               })
               |> Router.call(opts)
    end

    @tag with_sql: [
           "CREATE TABLE droppability_test (id INT PRIMARY KEY, value INTEGER NOT NULL)",
           "INSERT INTO droppability_test (id, value) VALUES (1, 1)"
         ]
    test "dropping a table doesn't cause a 500", %{
      opts: opts,
      db_conn: db_conn
    } do
      assert %{status: 200} =
               conn("GET", "/v1/shape", %{
                 table: "droppability_test",
                 offset: "-1",
                 where: "id = 1"
               })
               |> Router.call(opts)

      Postgrex.query!(db_conn, "DROP TABLE droppability_test", [])

      assert %{status: 409} =
               conn("GET", "/v1/shape", %{
                 table: "droppability_test",
                 offset: "-1",
                 where: "value + 1 >= 2"
               })
               |> Router.call(opts)
    end

    @tag with_sql: [
           "CREATE TABLE droppability_test (id INT PRIMARY KEY, value INTEGER NOT NULL)",
           "CREATE TABLE droppability_test_2 (id INT PRIMARY KEY, value INTEGER NOT NULL)"
         ]

    test "dropping and creating the table (same structure) causes a 409 after poller had noticed it",
         %{
           opts: opts,
           db_conn: db_conn,
           stack_id: stack_id
         } do
      assert %{status: 200} =
               conn1 =
               conn("GET", "/v1/shape", %{table: "droppability_test", offset: "-1"})
               |> Router.call(opts)

      assert %{status: 200} =
               conn2 =
               conn("GET", "/v1/shape", %{table: "droppability_test_2", offset: "-1"})
               |> Router.call(opts)

      shape_handle1 = get_resp_shape_handle(conn1)
      shape_handle2 = get_resp_shape_handle(conn2)

      Postgrex.query!(db_conn, "DROP TABLE droppability_test", [])

      Postgrex.query!(
        db_conn,
        "CREATE TABLE droppability_test (id INT PRIMARY KEY, value INTEGER NOT NULL)",
        []
      )

      Postgrex.query!(
        db_conn,
        "ALTER TABLE droppability_test_2 DROP COLUMN value",
        []
      )

      ref1 = Process.monitor(Electric.Shapes.Consumer.whereis(stack_id, shape_handle1))
      ref2 = Process.monitor(Electric.Shapes.Consumer.whereis(stack_id, shape_handle2))

      # Trigger the reconciler to notice the dropped/created table (OID change)
      Electric.Replication.SchemaReconciler.name(stack_id)
      |> Electric.Replication.SchemaReconciler.reconcile_now()

      assert_receive {:DOWN, ^ref1, :process, _, _}
      assert_receive {:DOWN, ^ref2, :process, _, _}

      # Now we should get a 409 when trying to continue reading
      assert %{status: 409} =
               conn("GET", "/v1/shape", %{
                 table: "droppability_test",
                 offset: "0_0",
                 handle: shape_handle1
               })
               |> Router.call(opts)

      assert %{status: 409} =
               conn("GET", "/v1/shape", %{
                 table: "droppability_test_2",
                 offset: "0_0",
                 handle: shape_handle2
               })
               |> Router.call(opts)
    end

    @tag with_sql: [
           "CREATE TABLE nullability_test (id INT PRIMARY KEY, value INTEGER NOT NULL)"
         ]
    test "dropping a column's NOT NULL retires the shape once the reconciler notices", %{
      opts: opts,
      db_conn: db_conn,
      stack_id: stack_id
    } do
      assert %{status: 200} =
               conn =
               conn("GET", "/v1/shape", %{table: "nullability_test", offset: "-1"})
               |> Router.call(opts)

      shape_handle = get_resp_shape_handle(conn)
      ref = Process.monitor(Electric.Shapes.Consumer.whereis(stack_id, shape_handle))

      # replication stream can report this. The reconciler comparing column info is the only
      # thing that can.
      Postgrex.query!(
        db_conn,
        "ALTER TABLE nullability_test ALTER COLUMN value DROP NOT NULL",
        []
      )

      Electric.Replication.SchemaReconciler.name(stack_id)
      |> Electric.Replication.SchemaReconciler.reconcile_now()

      assert_receive {:DOWN, ^ref, :process, _, _}

      assert %{status: 409} =
               conn("GET", "/v1/shape", %{
                 table: "nullability_test",
                 offset: "0_0",
                 handle: shape_handle
               })
               |> Router.call(opts)
    end

    @tag with_sql: [
           "CREATE TABLE nullability_test_2 (id INT PRIMARY KEY, value INTEGER)"
         ]
    test "adding a column's NOT NULL retires the shape once the reconciler notices", %{
      opts: opts,
      db_conn: db_conn,
      stack_id: stack_id
    } do
      assert %{status: 200} =
               conn =
               conn("GET", "/v1/shape", %{table: "nullability_test_2", offset: "-1"})
               |> Router.call(opts)

      shape_handle = get_resp_shape_handle(conn)
      ref = Process.monitor(Electric.Shapes.Consumer.whereis(stack_id, shape_handle))

      Postgrex.query!(
        db_conn,
        "ALTER TABLE nullability_test_2 ALTER COLUMN value SET NOT NULL",
        []
      )

      Electric.Replication.SchemaReconciler.name(stack_id)
      |> Electric.Replication.SchemaReconciler.reconcile_now()

      assert_receive {:DOWN, ^ref, :process, _, _}

      assert %{status: 409} =
               conn("GET", "/v1/shape", %{
                 table: "nullability_test_2",
                 offset: "0_0",
                 handle: shape_handle
               })
               |> Router.call(opts)
    end

    test "an initial request can ask for the log head without changing its page or shape", %{
      opts: opts
    } do
      path = "/v1/shape?table=items&offset=-1"
      plain = conn("GET", path) |> Router.call(opts)
      assert Plug.Conn.get_resp_header(plain, "electric-log-head") == []

      with_head =
        conn("GET", path)
        |> Plug.Conn.put_req_header("electric-request-log-head", "true")
        |> Plug.Conn.put_req_header("if-none-match", get_resp_header(plain, "etag"))
        |> Router.call(opts)

      assert with_head.status == 200
      assert with_head.resp_body == plain.resp_body
      assert get_resp_shape_handle(with_head) == get_resp_shape_handle(plain)
      assert get_resp_last_offset(with_head) == get_resp_last_offset(plain)
      assert get_resp_header(with_head, "electric-log-head") == "0_inf"
      assert get_resp_header(with_head, "cache-control") == "no-store"
      assert get_resp_header(with_head, "surrogate-control") == "no-store"
      assert Plug.Conn.get_resp_header(with_head, "etag") == []

      now =
        conn("GET", "/v1/shape?table=items&offset=now")
        |> Plug.Conn.put_req_header("electric-request-log-head", "true")
        |> Router.call(opts)

      assert Plug.Conn.get_resp_header(now, "electric-log-head") == []
    end

    test "now offset returns an up-to-date response regardless of existing data", %{
      opts: opts,
      db_conn: db_conn
    } do
      req = make_shape_req("items")

      assert {req, 200, _} = shape_req(req, opts)

      task = live_shape_req(req, opts)

      Postgrex.query!(
        db_conn,
        "INSERT INTO items (id, value) VALUES (gen_random_uuid(), 'test')",
        []
      )

      assert {r1, 200, _} = Task.await(task)

      # If we do a direct request with now offset, we shouldn't get any data, but correct offset in the header
      assert {r2, 200, [%{"headers" => %{"control" => "up-to-date"}}]} =
               shape_req(req, opts, offset: "now")

      assert r1.offset == r2.offset
    end

    test "now offset returns an up-to-date response with 0_inf offset when shape is new", %{
      opts: opts
    } do
      req = make_shape_req("items", offset: "now")

      assert {req, 200, [%{"headers" => %{"control" => "up-to-date"}}]} = shape_req(req, opts)
      assert req.offset == "0_inf"
    end
  end

  describe "/v1/shapes - admission control" do
    setup [:with_unique_db, :with_basic_tables, :with_sql_execute]

    setup :with_complete_stack

    setup(ctx) do
      :ok =
        Electric.StatusMonitor.wait_until_active(ctx.stack_id,
          timeout: ExUnit.configuration()[:assert_receive_timeout]
        )

      # Build router opts with low max_concurrent limit for testing
      router_opts =
        ctx
        |> build_router_opts()
        |> Keyword.update!(:api, fn api ->
          %{api | max_concurrent_requests: %{initial: 2, existing: 2}}
        end)

      %{opts: Router.init(router_opts)}
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "rejects requests when at capacity with 503", %{
      opts: opts,
      db_conn: db_conn,
      stack_id: stack_id
    } do
      # Get initial snapshot to create the shape
      conn = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)
      offset = get_resp_last_offset(conn)

      # Start 2 live requests (which will hold permits)
      task1 =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=items&offset=#{offset}&handle=#{shape_handle}&live")
          |> Router.call(opts)
        end)

      task2 =
        Task.async(fn ->
          conn("GET", "/v1/shape?table=items&offset=#{offset}&handle=#{shape_handle}&live")
          |> Router.call(opts)
        end)

      assert Support.TestUtils.wait_until(fn ->
               match?(%{existing: 2}, Electric.AdmissionControl.get_current(stack_id))
             end)

      # Third request should be rejected with 503
      conn3 =
        conn("GET", "/v1/shape?table=items&offset=#{offset}&handle=#{shape_handle}&live")
        |> Router.call(opts)

      assert %{status: 503} = conn3

      # Content-Type must be set on rejection responses.
      assert ["application/json" <> _] = Plug.Conn.get_resp_header(conn3, "content-type")

      body = Jason.decode!(conn3.resp_body)
      assert body["code"] == "concurrent_request_limit_exceeded"
      assert body["message"] =~ "Concurrent existing request limit exceeded"

      # Should have Retry-After header
      assert [retry_after] = Plug.Conn.get_resp_header(conn3, "retry-after")
      assert String.to_integer(retry_after) >= 5
      assert String.to_integer(retry_after) <= 10

      # Complete the live requests by inserting data
      Postgrex.query!(db_conn, "INSERT INTO items VALUES (gen_random_uuid(), 'test value 2')", [])

      # Live requests should complete successfully
      assert %{status: 200} = Task.await(task1)
      assert %{status: 200} = Task.await(task2)
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "tracks initial and existing requests separately", %{
      opts: opts,
      db_conn: db_conn,
      stack_id: stack_id
    } do
      # Get initial snapshot to create the shape
      req = make_shape_req("items")
      assert {req, 200, _} = shape_req(req, opts)

      # Verify no permits are held initially
      assert %{initial: 0, existing: 0} = Electric.AdmissionControl.get_current(stack_id)

      # Start 2 live requests with existing offsets (these will wait for data, holding permits)
      task_existing1 = live_shape_req(req, opts)
      task_existing2 = live_shape_req(req, opts)

      assert Support.TestUtils.wait_until(fn ->
               match?(%{existing: 2}, Electric.AdmissionControl.get_current(stack_id))
             end)

      assert %{initial: 0, existing: 2} = Electric.AdmissionControl.get_current(stack_id)

      # Third existing request should be rejected (limit is 2)
      {_, status_existing, _} = shape_req(req, opts)
      assert status_existing == 503

      # But initial requests should still work since they're tracked separately
      # Use non-live requests which complete quickly
      conn_initial1 =
        conn("GET", "/v1/shape?table=items&offset=-1&where=value='test'") |> Router.call(opts)

      assert %{status: 200} = conn_initial1

      conn_initial2 =
        conn("GET", "/v1/shape?table=items&offset=-1&where=value='other'") |> Router.call(opts)

      assert %{status: 200} = conn_initial2

      # After they complete, permits should still be 0 for initial (released) and 2 for existing (still held)
      assert %{initial: 0, existing: 2} = Electric.AdmissionControl.get_current(stack_id)

      # Insert data to complete the existing live requests
      Postgrex.query!(db_conn, "INSERT INTO items VALUES (gen_random_uuid(), 'test value 2')", [])

      # Wait for live requests to complete
      assert {_, 200, _} = Task.await(task_existing1)
      assert {_, 200, _} = Task.await(task_existing2)

      # After completion, all permits should be released
      assert %{initial: 0, existing: 0} = Electric.AdmissionControl.get_current(stack_id)
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "does not create shapes when admission control rejects initial requests", %{
      opts: opts,
      stack_id: stack_id
    } do
      # Verify no shapes exist initially
      assert Electric.ShapeCache.count_shapes(stack_id) == 0

      # Pre-fill both initial admission slots (limit is 2) so the next request is rejected
      :ok = Electric.AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 2)
      :ok = Electric.AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 2)
      assert %{initial: 2, existing: 0} = Electric.AdmissionControl.get_current(stack_id)

      # Send an initial request for a new shape - should be rejected by admission control
      conn = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
      assert %{status: 503} = conn

      # Previously, shapes were created during validation, before admission control
      # ran, so a rejected request would still leave a shape in the cache.
      # This test asserts the fix: no shape is created when admission control rejects.
      assert Electric.ShapeCache.count_shapes(stack_id) == 0

      # Clean up manually acquired permits
      Electric.AdmissionControl.release(stack_id, :initial)
      Electric.AdmissionControl.release(stack_id, :initial)
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "classifies requests by handle presence, not shape existence or offset value", %{
      opts: opts,
      stack_id: stack_id
    } do
      # A request with no handle is always classified as :initial regardless of whether
      # the shape already exists. Pre-fill initial slots and verify rejection.
      :ok = Electric.AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 2)
      :ok = Electric.AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 2)
      assert %{initial: 2, existing: 0} = Electric.AdmissionControl.get_current(stack_id)

      # No handle → :initial → rejected because :initial is full
      conn = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
      assert %{status: 503} = conn

      # Clean up and create the shape
      Electric.AdmissionControl.release(stack_id, :initial)
      Electric.AdmissionControl.release(stack_id, :initial)

      conn = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)
      offset = get_resp_last_offset(conn)

      # Now re-fill initial slots and verify that a request WITH a valid handle
      # is classified as :existing (bypasses the full :initial bucket).
      :ok = Electric.AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 2)
      :ok = Electric.AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 2)
      assert %{initial: 2, existing: 0} = Electric.AdmissionControl.get_current(stack_id)

      # Known handle → :existing → succeeds even though :initial is at cap
      conn =
        conn("GET", "/v1/shape?table=items&offset=#{offset}&handle=#{shape_handle}")
        |> Router.call(opts)

      assert conn.status in [200, 204, 304]

      # Also confirm no-handle still uses :initial even though shape now exists
      conn2 = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
      assert %{status: 503} = conn2

      # Clean up manually acquired permits
      Electric.AdmissionControl.release(stack_id, :initial)
      Electric.AdmissionControl.release(stack_id, :initial)
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "classifies request with dead handle as initial", %{
      opts: opts,
      stack_id: stack_id
    } do
      # Create a shape and get its handle
      conn = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)

      # Delete the shape so the handle becomes dead
      Electric.ShapeCache.clean_shape(shape_handle, stack_id)

      assert Support.TestUtils.wait_until(fn ->
               not Electric.ShapeCache.ShapeStatus.has_shape_handle?(stack_id, shape_handle)
             end)

      # Pre-fill both initial admission slots
      :ok = Electric.AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 2)
      :ok = Electric.AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 2)

      # A request with a dead handle should be classified as :initial and rejected
      conn =
        conn("GET", "/v1/shape?table=items&offset=0_0&handle=#{shape_handle}")
        |> Router.call(opts)

      assert %{status: 503} = conn

      # Clean up
      Electric.AdmissionControl.release(stack_id, :initial)
      Electric.AdmissionControl.release(stack_id, :initial)
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "classifies request with valid handle for live shape as existing", %{
      opts: opts,
      stack_id: stack_id
    } do
      # Create a shape and get its handle + offset
      conn = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
      assert %{status: 200} = conn
      shape_handle = get_resp_shape_handle(conn)
      offset = get_resp_last_offset(conn)

      # Pre-fill both initial admission slots
      :ok = Electric.AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 2)
      :ok = Electric.AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 2)

      # A request with a valid handle for a live shape should be :existing
      conn =
        conn("GET", "/v1/shape?table=items&offset=#{offset}&handle=#{shape_handle}")
        |> Router.call(opts)

      assert conn.status in [200, 204, 304]

      # Clean up
      Electric.AdmissionControl.release(stack_id, :initial)
      Electric.AdmissionControl.release(stack_id, :initial)
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "reclassify_admission_kind swaps :initial permit to :existing after load_shape", %{
      opts: opts,
      stack_id: stack_id
    } do
      test_pid = self()
      ref = make_ref()
      handler_id = "test-admission-swap-#{inspect(ref)}"

      :telemetry.attach(
        handler_id,
        [:electric, :admission_control, :swap],
        fn _event, _measurements, metadata, _ ->
          send(test_pid, {:admission_swap, metadata})
        end,
        nil
      )

      try do
        # A new shape request (no handle) starts as :initial.
        # After load_shape completes, reclassify_admission_kind swaps to :existing.
        conn = conn("GET", "/v1/shape?table=items&offset=-1") |> Router.call(opts)
        assert %{status: 200} = conn

        assert_receive {:admission_swap, %{stack_id: ^stack_id, from: :initial, to: :existing}}

        assert %{initial: 0, existing: 0} = Electric.AdmissionControl.get_current(stack_id)
      after
        :telemetry.detach(handler_id)
      end
    end
  end

  describe "/v1/shapes - subqueries" do
    setup [:with_unique_db, :with_basic_tables, :with_sql_execute]

    setup :with_complete_stack

    setup(ctx) do
      :ok =
        Electric.StatusMonitor.wait_until_active(ctx.stack_id,
          timeout: ExUnit.configuration()[:assert_receive_timeout]
        )

      %{opts: Router.init(build_router_opts(ctx))}
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT, period INTERVAL)",
           "INSERT INTO parent VALUES (1)",
           "INSERT INTO child VALUES (1, 1, '29 days'), (2, 1, '31 days'), (3, 2, '29 days'), (4, 1, NULL)"
         ]
    test "admits a subquery shape with row-dependent greatest and least", %{
      opts: opts,
      db_conn: db_conn
    } do
      where = """
      parent_id IN (SELECT id FROM parent)
      AND greatest(period, interval '1 month') = interval '1 month'
      AND least(period, interval '1 month') = period
      """

      expected = Postgrex.query!(db_conn, "SELECT id::text FROM child WHERE #{where}", []).rows
      assert expected == [["1"]]

      assert {_, 200, response} = shape_req(make_shape_req("child", where: where), opts)
      assert for(%{"value" => %{"id" => id}} <- response, do: [id]) == expected
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY)",
           ~s|CREATE TABLE child (id INT PRIMARY KEY, parent_id INT, name TEXT COLLATE pg_catalog."und-x-icu")|,
           "INSERT INTO parent VALUES (1)",
           "INSERT INTO child VALUES (1, 1, 'B'), (2, 1, 'b')"
         ]
    test "subquery text extremes require an explicit byte collation", %{
      opts: opts,
      db_conn: db_conn
    } do
      subquery = " AND parent_id IN (SELECT id FROM parent)"

      for {func, rhs} <- [{"greatest", "name"}, {"least", "'a'"}] do
        where = "#{func}(name, 'a') = #{rhs}" <> subquery

        assert Postgrex.query!(db_conn, "SELECT id FROM child WHERE #{where} ORDER BY id", []).rows ==
                 [[1], [2]]

        assert {_, 400, %{"errors" => %{"where" => [message]}}} =
                 shape_req(make_shape_req("child", where: where), opts)

        assert message =~ "COLLATE"

        where = ~s|#{func}(name COLLATE pg_catalog."C", 'a') = #{rhs}| <> subquery
        assert Postgrex.query!(db_conn, "SELECT id FROM child WHERE #{where}", []).rows == [[2]]
        assert {_, 200, response} = shape_req(make_shape_req("child", where: where), opts)
        assert for(%{"value" => %{"id" => id}} <- response, do: id) == ["2"]
      end
    end

    for {function, predicate} <- [
          {"greatest", "greatest(name, 'a') = name"},
          {"least", "least(name, 'a') = 'a'"},
          {"coalesce", "coalesce(name, 'x') = 'b'"}
        ] do
      @tag with_sql: [
             "CREATE TABLE divisions (id INT PRIMARY KEY)",
             ~s|CREATE TABLE employees (id INT PRIMARY KEY, "divisionId" INT, name TEXT COLLATE "C")|,
             "INSERT INTO divisions VALUES (1)",
             "INSERT INTO employees VALUES (1, 1, 'b')"
           ]
      test "subquery accepts #{function} with an implicit byte collation", %{opts: opts} do
        where = unquote(predicate) <> ~s| AND "divisionId" IN (SELECT id FROM divisions)|

        assert {_, 200, response} = shape_req(make_shape_req("employees", where: where), opts)
        assert for(%{"value" => %{"id" => id}} <- response, do: id) == ["1"]
      end
    end

    @tag with_sql: [
           "CREATE TABLE child (id INT PRIMARY KEY, name TEXT)",
           "INSERT INTO child VALUES (1, 'z')"
         ]
    test "resumes a shape stored with an unqualified byte collation", %{
      opts: opts,
      db_conn: db_conn,
      stack_id: stack_id
    } do
      alias Electric.Postgres.Inspector.DirectInspector
      alias Electric.Shapes.Shape

      for collation <- ["C", "POSIX"] do
        where = ~s|name COLLATE "#{collation}" > 'a'|
        shape = Shape.new!("child", where: where, inspector: {DirectInspector, db_conn})
        legacy_shape = put_in(shape.where.query, where)
        {handle, _} = Electric.Shapes.get_or_create_shape_handle(stack_id, legacy_shape)

        assert [[1]] = Postgrex.query!(db_conn, "SELECT id FROM child WHERE #{where}", []).rows

        assert {%{handle: ^handle}, 200, _} =
                 shape_req(
                   make_shape_req("child", where: where, handle: handle, offset: "0_0"),
                   opts
                 )
      end
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT, a TEXT[], b TEXT[])",
           "INSERT INTO parent VALUES (1)",
           "INSERT INTO child VALUES (1, 1, ARRAY['a',NULL], ARRAY['a','b'])"
         ]
    test "rejects array extrema in a shape with a subquery", %{opts: opts, db_conn: db_conn} do
      for {func, result} <- [{"greatest", "a"}, {"least", "b"}] do
        where =
          ~s|parent_id IN (SELECT id FROM parent) AND #{func}(a COLLATE "C", b) = #{result}|

        assert [[1]] = Postgrex.query!(db_conn, "SELECT id FROM child WHERE #{where}", []).rows

        assert {_, 400, %{"errors" => %{"where" => [_]}}} =
                 shape_req(make_shape_req("child", where: where), opts)
      end
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, at TIMESTAMP)",
           "CREATE TABLE child (id INT PRIMARY KEY, at TIMESTAMP)",
           "INSERT INTO parent VALUES (1, '2024-01-02 03:04:05.6')",
           "INSERT INTO child VALUES (1, '2024-01-02 03:04:05.6'), (2, '2024-01-02 03:04:06')"
         ]
    test "rejects a cast with a type modifier", %{opts: opts, db_conn: db_conn} do
      # Postgres rounds the cast value to the modifier's precision before it compares.
      for {where, selected} <- [
            {"at::timestamp(0) IN (SELECT at FROM parent)", []},
            {"at::timestamp(0) = '2024-01-02 03:04:06'", [[1], [2]]}
          ] do
        assert Postgrex.query!(db_conn, "SELECT id FROM child WHERE #{where} ORDER BY id", []).rows ==
                 selected

        assert {_, 400, %{"errors" => %{"where" => [message]}}} =
                 shape_req(make_shape_req("child", where: where), opts)

        assert message =~ "type modifiers are not supported in a cast"
      end
    end

    @tag with_sql: [
           "CREATE COLLATION case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
           "CREATE TABLE divisions (id INT PRIMARY KEY, name TEXT COLLATE case_insensitive)",
           "CREATE TABLE employees (id INT PRIMARY KEY, division TEXT COLLATE case_insensitive, code TEXT)",
           "INSERT INTO divisions VALUES (1, 'north')",
           "INSERT INTO employees VALUES (1, 'North', 'North'), (2, 'south', 'south')"
         ]
    test "GET refuses a comparison under a nondeterministic collation and accepts byte order",
         %{opts: opts} do
      for where <- [
            "division NOT IN (SELECT name FROM divisions)",
            "division IN (SELECT name FROM divisions)",
            "code IN (SELECT name FROM divisions)",
            "division = 'north'",
            "division IN ('north', 'east')"
          ] do
        assert {_, 400, %{"errors" => %{"where" => [message]}}} =
                 shape_req(make_shape_req("employees", where: where), opts)

        assert message =~ "needs a deterministic collation"
      end

      for where <- [
            ~s|division COLLATE "C" NOT IN (SELECT name FROM divisions)|,
            ~s|code COLLATE "C" IN (SELECT name FROM divisions)|,
            ~s|division COLLATE "C" = 'north'|
          ] do
        assert {_, 200, _} = shape_req(make_shape_req("employees", where: where), opts)
      end
    end

    @tag with_sql: [
           "CREATE COLLATION case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
           "CREATE TABLE parent (id INT PRIMARY KEY)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT, name TEXT COLLATE case_insensitive)",
           "INSERT INTO parent VALUES (1)",
           "INSERT INTO child VALUES (1, 1, 'a')"
         ]
    test "subquery text coalesce requires an explicit byte collation", %{
      opts: opts,
      db_conn: db_conn
    } do
      where = "coalesce(name, 'x') = 'A' AND parent_id IN (SELECT id FROM parent)"
      assert [[1]] = Postgrex.query!(db_conn, "SELECT id FROM child WHERE #{where}", []).rows

      assert {_, 400, %{"errors" => %{"where" => [_]}}} =
               shape_req(make_shape_req("child", where: where), opts)
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, value INT NOT NULL)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES parent(id), value INT NOT NULL)",
           "INSERT INTO parent (id, value) VALUES (1, 1), (2, 2)",
           "INSERT INTO child (id, parent_id, value) VALUES (1, 1, 10), (2, 2, 20)"
         ]
    test "allows subquery in where clause", %{opts: opts, db_conn: db_conn} do
      where = "parent_id in (SELECT id FROM parent WHERE value = 1)"

      assert %{status: 200} =
               conn =
               conn("GET", "/v1/shape", %{
                 table: "child",
                 offset: "-1",
                 where: where
               })
               |> Router.call(opts)

      shape_handle = get_resp_shape_handle(conn)

      response = Jason.decode!(conn.resp_body)

      # Should contain the data record and the snapshot-end control message
      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => _,
                 "value" => %{"id" => "1", "parent_id" => "1", "value" => "10"}
               },
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = response

      task =
        Task.async(fn ->
          conn("GET", "/v1/shape", %{
            table: "child",
            offset: "0_0",
            handle: shape_handle,
            where: where,
            live: true
          })
          |> Router.call(opts)
        end)

      Postgrex.query!(db_conn, "INSERT INTO child (id, parent_id, value) VALUES (3, 1, 30)", [])

      assert %{status: 200} = conn = Task.await(task)

      assert [%{"value" => %{"value" => "30"}}, _] = Jason.decode!(conn.resp_body)
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, value INT NOT NULL)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES parent(id), tag TEXT NOT NULL)",
           "INSERT INTO parent (id, value) VALUES (1, 1), (2, 2)",
           "INSERT INTO child (id, parent_id, tag) VALUES (1, 1, 'a'), (2, 2, 'b')"
         ]
    test "allows an empty typed array beside a subquery in where clause", %{opts: opts} do
      where = "tag = ANY(ARRAY[]::text[]) OR parent_id IN (SELECT id FROM parent WHERE value = 1)"

      assert %{status: 200} =
               conn =
               conn("GET", "/v1/shape", %{table: "child", offset: "-1", where: where})
               |> Router.call(opts)

      assert [
               %{"value" => %{"id" => "1", "parent_id" => "1", "tag" => "a"}},
               %{"headers" => %{"control" => "snapshot-end"}}
             ] = Jason.decode!(conn.resp_body)
    end

    test "return 400 if subquery references unknown table", %{opts: opts} do
      assert %{status: 400} =
               conn("GET", "/v1/shape", %{
                 table: "items",
                 offset: "-1",
                 where: "id in (SELECT id FROM unknown_table WHERE value = 1)"
               })
               |> Router.call(opts)
    end

    @tag with_sql: [
           "CREATE TABLE inner_table (id INT PRIMARY KEY, value INT NOT NULL)",
           "CREATE TABLE outer_table (id INT PRIMARY KEY, inner_id INT NOT NULL REFERENCES inner_table(id), value INT NOT NULL)"
         ]
    test "return 400 if same subquery is used with both positive and negative polarity", %{
      opts: opts
    } do
      conn =
        conn("GET", "/v1/shape", %{
          table: "outer_table",
          offset: "-1",
          where:
            "inner_id IN (SELECT id FROM inner_table) OR NOT inner_id IN (SELECT id FROM inner_table)"
        })
        |> Router.call(opts)

      assert %{status: 400} = conn

      assert %{
               "errors" => %{
                 "where" => [
                   "a subquery dependency cannot be used with both positive and negative polarity in the same filter"
                 ]
               }
             } = Jason.decode!(conn.resp_body)
    end

    @tag with_sql: [
           "CREATE TABLE divisions (id INT PRIMARY KEY, code INT NOT NULL)",
           ~s|CREATE TABLE employees (id INT PRIMARY KEY, "divisionId" INT)|,
           "INSERT INTO divisions VALUES (1, 1), (2, 2)",
           "INSERT INTO employees VALUES (1, 1), (2, 2)"
         ]
    test "GET starts a shape over when a column its subquery does not read joins the primary key",
         %{opts: opts, db_conn: db_conn} do
      request =
        make_shape_req("employees", where: ~s|"divisionId" IN (SELECT id FROM divisions)|)

      assert {req, 200, [_, _, _snapshot_end]} = shape_req(request, opts)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          Postgrex.query!(
            db_conn,
            "ALTER TABLE divisions DROP CONSTRAINT divisions_pkey, ADD PRIMARY KEY (id, code)",
            []
          )

          Postgrex.query!(db_conn, "DELETE FROM divisions WHERE id = 1", [])

          assert Support.TestUtils.wait_until(fn -> match?({_, 409, _}, shape_req(req, opts)) end)
        end)

      refute log =~ "KeyError"
      assert {_, 200, [%{"value" => %{"id" => "2"}} | _]} = shape_req(request, opts)
    end

    @tag with_sql: [
           "CREATE TABLE inner_table (id INT PRIMARY KEY, value INT NOT NULL)",
           "CREATE TABLE outer_table (id INT PRIMARY KEY, inner_id INT NOT NULL REFERENCES inner_table(id), value INT NOT NULL)",
           "INSERT INTO inner_table (id, value) VALUES (1, 1), (2, 2)",
           "INSERT INTO outer_table (id, inner_id, value) VALUES (1, 1, 10), (2, 2, 20)"
         ]
    test "a move-out from the inner shape is propagated to the outer shape", %{
      opts: opts,
      db_conn: db_conn
    } do
      req =
        make_shape_req("outer_table",
          where: "inner_id in (SELECT id FROM inner_table WHERE value = 1)"
        )

      assert {req, 200, [data, snapshot_end]} = shape_req(req, opts)

      assert %{
               "value" => %{"id" => "1", "inner_id" => "1", "value" => "10"},
               "headers" => %{"operation" => "insert", "tags" => [tag]}
             } = data

      assert %{"headers" => %{"control" => "snapshot-end"}} = snapshot_end

      task = live_shape_req(req, opts)

      %Postgrex.Result{rows: [[xid]]} =
        Postgrex.query!(
          db_conn,
          "UPDATE inner_table SET value = 3 WHERE id = 1 RETURNING xmin::text::bigint",
          []
        )

      assert {_req, 200, [data, %{"headers" => %{"control" => "up-to-date"}}]} = Task.await(task)

      assert %{
               "headers" => %{
                 "event" => "move-out",
                 "patterns" => [%{"pos" => 0, "value" => ^tag}],
                 "txids" => [^xid]
               }
             } = data
    end

    @tag with_sql: [
           "CREATE TABLE inner_table (id INT PRIMARY KEY, value INT NOT NULL)",
           "CREATE TABLE outer_table (id INT PRIMARY KEY, inner_id INT NOT NULL REFERENCES inner_table(id), value INT NOT NULL)",
           "INSERT INTO inner_table (id, value) VALUES (1, 1), (2, 2)",
           "INSERT INTO outer_table (id, inner_id, value) VALUES (1, 1, 10), (2, 2, 20)"
         ]
    test "a move-in from the inner shape causes a query and new entries in the outer shape", %{
      opts: opts,
      db_conn: db_conn,
      stack_id: stack_id
    } do
      req =
        make_shape_req("outer_table",
          where: "inner_id in (SELECT id FROM inner_table WHERE value = 1)"
        )

      assert {req, 200, [data, snapshot_end]} = shape_req(req, opts)

      tag =
        value_tag(stack_id, req.handle, "v:1")

      assert %{"id" => "1", "inner_id" => "1", "value" => "10"} = data["value"]
      assert %{"operation" => "insert", "tags" => [^tag]} = data["headers"]
      assert %{"headers" => %{"control" => "snapshot-end"}} = snapshot_end

      task = live_move_in(req, opts)

      # Move in reflects in the new shape without invalidating it
      %Postgrex.Result{rows: [[xid]]} =
        Postgrex.query!(
          db_conn,
          "UPDATE inner_table SET value = 1 WHERE id = 2 RETURNING xmin::text::bigint",
          []
        )

      tag2 =
        value_tag(stack_id, req.handle, "v:2")

      assert {_, 200,
              [
                %{"headers" => %{"event" => "move-in", "txids" => [^xid]}},
                data,
                %{"headers" => %{"control" => "snapshot-end"}},
                up_to_date_ctl()
              ]} =
               Task.await(task)

      assert %{"id" => "2", "inner_id" => "2", "value" => "20"} = data["value"]

      assert %{"operation" => "insert", "is_move_in" => true, "tags" => [^tag2]} =
               data["headers"]
    end

    @tag with_sql: [
           "CREATE TABLE inner_table (id INT PRIMARY KEY, excluded BOOLEAN NOT NULL DEFAULT FALSE)",
           "CREATE TABLE outer_table (id INT PRIMARY KEY, inner_id INT NOT NULL REFERENCES inner_table(id), value INT NOT NULL)",
           "INSERT INTO inner_table (id, excluded) VALUES (1, false), (2, true)",
           "INSERT INTO outer_table (id, inner_id, value) VALUES (1, 1, 10), (2, 2, 20)"
         ]
    test "NOT IN subquery emits a move-out when a dependency value moves in", %{
      opts: opts,
      db_conn: db_conn,
      stack_id: stack_id
    } do
      # Outer rows where inner_id is NOT IN the set of excluded inner rows.
      # Initially: inner row 1 is not excluded, so outer row 1 is in the shape.
      # Inner row 2 is excluded, so outer row 2 is not in the shape.
      req =
        make_shape_req("outer_table",
          where: "inner_id NOT IN (SELECT id FROM inner_table WHERE excluded = true)"
        )

      assert {req, 200, [data, snapshot_end]} = shape_req(req, opts)

      # Only outer row 1 should be in the shape.
      assert %{
               "value" => %{"id" => "1", "inner_id" => "1", "value" => "10"},
               "headers" => %{"operation" => "insert"}
             } = data

      assert %{"headers" => %{"control" => "snapshot-end"}} = snapshot_end

      task = live_shape_req(req, opts)

      tag =
        value_tag(stack_id, req.handle, "v:1")

      # Now set inner row 1 to excluded = true.
      # This moves it into the subquery result and forces outer row 1 out.
      Postgrex.query!(db_conn, "UPDATE inner_table SET excluded = true WHERE id = 1", [])

      assert {_req, 200, [data, up_to_date_ctl()]} = Task.await(task)

      assert %{
               "headers" => %{
                 "event" => "move-out",
                 "patterns" => [%{"pos" => 0, "value" => ^tag}]
               }
             } = data
    end

    @tag with_sql: [
           "CREATE TABLE inner_table (id INT PRIMARY KEY, excluded BOOLEAN NOT NULL DEFAULT FALSE)",
           "CREATE TABLE outer_table (id INT PRIMARY KEY, inner_id INT NOT NULL REFERENCES inner_table(id), value INT NOT NULL)",
           "INSERT INTO inner_table (id, excluded) VALUES (1, true), (2, true)",
           "INSERT INTO outer_table (id, inner_id, value) VALUES (1, 1, 10), (2, 2, 20)"
         ]
    test "NOT IN subquery emits a move-in query when a dependency value moves out", %{
      opts: opts,
      db_conn: db_conn,
      stack_id: stack_id
    } do
      req =
        make_shape_req("outer_table",
          where: "inner_id NOT IN (SELECT id FROM inner_table WHERE excluded = true)"
        )

      assert {req, 200, [%{"headers" => %{"control" => "snapshot-end"}}]} = shape_req(req, opts)

      task = live_move_in(req, opts)

      Postgrex.query!(db_conn, "UPDATE inner_table SET excluded = false WHERE id = 1", [])

      tag =
        value_tag(stack_id, req.handle, "v:1")

      assert {_req, 200,
              [
                %{"headers" => %{"event" => "move-in"}},
                data,
                %{"headers" => %{"control" => "snapshot-end"}},
                up_to_date_ctl()
              ]} = Task.await(task)

      assert %{"id" => "1", "inner_id" => "1", "value" => "10"} = data["value"]
      assert %{"operation" => "insert", "is_move_in" => true, "tags" => [^tag]} = data["headers"]
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, value INT NOT NULL, other_value INT NOT NULL)",
           "CREATE TABLE child (id INT PRIMARY KEY, value INT NOT NULL, other_value INT NOT NULL)",
           "INSERT INTO parent (id, value, other_value) VALUES (1, 10, 10), (2, 20, 5)",
           "INSERT INTO child (id, value, other_value) VALUES (1, 10, 10)"
         ]
    test "allows subquery in where clauses that reference non-PK columns", %{
      opts: opts,
      db_conn: db_conn
    } do
      req =
        make_shape_req("child",
          where: "value in (SELECT value FROM parent WHERE other_value >= 10)"
        )

      assert {req, 200, response} = shape_req(req, opts)
      # Should contain the data record and the snapshot-end control message
      assert length(response) == 2

      assert %{"value" => %{"id" => "1", "value" => "10"}} =
               Enum.find(response, &Map.has_key?(&1, "key"))

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(response, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))

      # Updating the parent in a way that doesn't change the condition
      task = live_shape_req(req, opts)
      Postgrex.query!(db_conn, "UPDATE parent SET other_value = 13 WHERE id = 1")
      # This change should thus be visible
      Postgrex.query!(db_conn, "UPDATE child SET other_value = 2 WHERE id = 1")

      assert {req, 200, [%{"value" => %{"id" => "1", "other_value" => "2"}}, _]} =
               Task.await(task)

      # Adding another parent row in a way that's not changing the target value
      task = live_shape_req(req, opts)
      Postgrex.query!(db_conn, "INSERT INTO parent (id, value, other_value) VALUES (3, 10, 30)")
      # This change should thus be visible
      Postgrex.query!(db_conn, "UPDATE child SET other_value = 3 WHERE id = 1")

      assert {req, 200, [%{"value" => %{"id" => "1", "other_value" => "3"}}, _]} =
               Task.await(task)

      # But adding a new value to the target set does
      task = live_move_in(req, opts)
      Postgrex.query!(db_conn, "INSERT INTO child (id, value, other_value) VALUES (2, 20, 4)", [])
      Postgrex.query!(db_conn, "UPDATE parent SET other_value = 10 WHERE id = 2")

      assert {_, 200,
              [
                %{"headers" => %{"event" => "move-in"}},
                %{"value" => %{"id" => "2", "other_value" => "4"}},
                %{"headers" => %{"control" => "snapshot-end"}},
                up_to_date_ctl()
              ]} = Task.await(task)
    end

    @tag with_sql: [
           "CREATE TABLE grandparent (id INT PRIMARY KEY, value INT NOT NULL)",
           "CREATE TABLE parent (id INT PRIMARY KEY, value INT NOT NULL, grandparent_id INT NOT NULL REFERENCES grandparent(id))",
           "CREATE TABLE child (id INT PRIMARY KEY, value INT NOT NULL, parent_id INT NOT NULL REFERENCES parent(id))",
           "INSERT INTO grandparent (id, value) VALUES (1, 10), (2, 20)",
           "INSERT INTO parent (id, value, grandparent_id) VALUES (1, 10, 1), (2, 20, 2)",
           "INSERT INTO child (id, value, parent_id) VALUES (1, 10, 1), (2, 20, 2)"
         ]
    test "allows 3 level subquery in where clauses", %{
      opts: opts,
      db_conn: db_conn
    } do
      orig_req =
        make_shape_req("child",
          where:
            "parent_id in (SELECT id FROM parent WHERE grandparent_id in (SELECT id FROM grandparent WHERE value = 10))"
        )

      assert {req, 200, response} = shape_req(orig_req, opts)
      # Should contain the data record and the snapshot-end control message
      assert length(response) == 2

      assert %{"value" => %{"id" => "1", "value" => "10"}} =
               Enum.find(response, &Map.has_key?(&1, "key"))

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(response, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))

      # Basic update should be visible
      task = live_shape_req(req, opts)
      Postgrex.query!(db_conn, "UPDATE child SET value = 2 WHERE id = 1")

      assert {req, 200, [%{"value" => %{"id" => "1", "value" => "2"}}, _]} =
               Task.await(task)

      # Grandparent move should eventually result in a move-in
      task = live_move_in(req, opts)
      Postgrex.query!(db_conn, "UPDATE grandparent SET value = 10 WHERE id = 2")

      assert {req, 200,
              [
                %{"headers" => %{"event" => "move-in"}},
                %{
                  "value" => %{"id" => "2", "value" => "20"},
                  "headers" => %{"operation" => "insert", "is_move_in" => true, "tags" => [tag]}
                },
                %{"headers" => %{"control" => "snapshot-end"}},
                up_to_date_ctl()
              ]} =
               Task.await(task)

      # And move-out should be propagated
      task = live_shape_req(req, opts)
      Postgrex.query!(db_conn, "UPDATE grandparent SET value = 20 WHERE id = 2")

      assert {_, 200,
              [
                %{
                  "headers" => %{
                    "event" => "move-out",
                    "patterns" => [%{"pos" => 0, "value" => ^tag}]
                  }
                },
                _
              ]} = Task.await(task)
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, include_parent BOOLEAN NOT NULL DEFAULT FALSE)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES parent(id), include_child BOOLEAN NOT NULL DEFAULT FALSE)",
           "INSERT INTO parent (id, include_parent) VALUES (1, true)",
           "INSERT INTO child (id, parent_id, include_child) VALUES (1, 1, true)"
         ]
    test "subquery combined with OR handles move-out via DNF without invalidation", %{
      opts: opts,
      db_conn: db_conn
    } do
      orig_req =
        make_shape_req("child",
          where:
            "parent_id in (SELECT id FROM parent WHERE include_parent = true) OR include_child = true"
        )

      assert {req, 200, response} = shape_req(orig_req, opts)
      # Should contain the data record and the snapshot-end control message
      assert length(response) == 2

      tag =
        value_tag(opts[:stack_id], req.handle, "v:1")

      assert %{
               "value" => %{"id" => "1"},
               "headers" => %{
                 "tags" => [^tag <> "/", "/1"],
                 "active_conditions" => [true, true]
               }
             } =
               Enum.find(response, &Map.has_key?(&1, "key"))

      task = live_shape_req(req, opts)

      # Toggling the inner-side condition to false causes a move out on the
      # subquery position, but the row stays because the outer-side predicate
      # remains true on the second disjunct.
      # With DNF runtime, this is handled as a position flip, not invalidation.
      Postgrex.query!(db_conn, "UPDATE parent SET include_parent = false WHERE id = 1", [])

      assert {_req, 200, response} = Task.await(task)

      assert [%{"headers" => %{"event" => "move-out", "patterns" => [%{"pos" => 0}]}}] =
               Enum.filter(response, &match?(%{"headers" => %{"event" => _}}, &1))

      refute Enum.any?(response, &Map.has_key?(&1, "key"))
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, include_parent BOOLEAN NOT NULL DEFAULT FALSE)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES parent(id), include_child BOOLEAN NOT NULL DEFAULT FALSE)",
           "INSERT INTO parent (id, include_parent) VALUES (1, false)",
           "INSERT INTO child (id, parent_id, include_child) VALUES (1, 1, true)"
         ]
    test "subquery combined with OR handles move-in via DNF without invalidation", %{
      opts: opts,
      db_conn: db_conn
    } do
      orig_req =
        make_shape_req("child",
          where:
            "parent_id in (SELECT id FROM parent WHERE include_parent = true) OR include_child = true"
        )

      assert {req, 200, response} = shape_req(orig_req, opts)
      # Should contain the data record and the snapshot-end control message
      assert length(response) == 2

      tag =
        value_tag(opts[:stack_id], req.handle, "v:1")

      assert %{
               "value" => %{"id" => "1"},
               "headers" => %{
                 "tags" => [^tag <> "/", "/1"],
                 "active_conditions" => [false, true]
               }
             } =
               Enum.find(response, &Map.has_key?(&1, "key"))

      task = live_shape_req(req, opts)

      # Toggling the inner-side condition to true causes a move in on the
      # subquery position. The row is already present via the outer-side
      # predicate on the second disjunct.
      # With DNF runtime, the move-in is handled as a position flip, not invalidation.
      Postgrex.query!(db_conn, "UPDATE parent SET include_parent = true WHERE id = 1", [])

      assert {_req, 200, response} = Task.await(task)

      # Move-in control message with move-in query rows
      move_in_events =
        Enum.filter(response, &match?(%{"headers" => %{"event" => "move-in"}}, &1))

      assert length(move_in_events) >= 1
      refute Enum.any?(response, &Map.has_key?(&1, "key"))
    end

    @tag with_sql: [
           "CREATE TABLE grandparent (id INT PRIMARY KEY, include_grandparent BOOLEAN NOT NULL DEFAULT FALSE)",
           "CREATE TABLE parent (id INT PRIMARY KEY, grandparent_id INT NOT NULL REFERENCES grandparent(id), include_parent BOOLEAN NOT NULL DEFAULT FALSE)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES parent(id))",
           "INSERT INTO grandparent (id, include_grandparent) VALUES (1, false)",
           "INSERT INTO parent (id, grandparent_id, include_parent) VALUES (1, 1, true)",
           "INSERT INTO child (id, parent_id) VALUES (1, 1)"
         ]
    test "nested subquery combined with OR handles move-in via DNF without invalidation", %{
      opts: opts,
      db_conn: db_conn
    } do
      orig_req =
        make_shape_req("child",
          where:
            "parent_id in (SELECT id FROM parent WHERE include_parent = true OR grandparent_id in (SELECT id FROM grandparent WHERE include_grandparent = true))"
        )

      assert {req, 200, response} = shape_req(orig_req, opts)
      # Should contain the data record and the snapshot-end control message
      assert length(response) == 2

      assert %{"value" => %{"id" => "1"}} =
               Enum.find(response, &Map.has_key?(&1, "key"))

      task = live_shape_req(req, opts)

      # Toggling the innermost condition to true causes a move-in in the middle
      # shape's subquery, but middle row 1 is already present because its direct
      # predicate is still true. With DNF on the middle shape, this becomes a
      # position flip with no row-level change.
      # The outer shape sees no change and stays live.
      Postgrex.query!(
        db_conn,
        "UPDATE grandparent SET include_grandparent = true WHERE id = 1",
        []
      )

      # The middle shape handles the move-in via DNF. The outer dependency does
      # not change, so no move event is triggered on the outer shape.
      # The live request should receive the middle shape's move-in broadcast
      # (propagated via the dependency materializer).
      assert {_req, 200, response} = Task.await(task)

      # Verify we got a response without invalidation.
      assert is_list(response)
    end

    @tag with_sql: [
           "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
           "CREATE TABLE teams (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
           "CREATE TABLE members (user_id INTEGER REFERENCES users(id), team_id INTEGER REFERENCES teams(id), PRIMARY KEY (user_id, team_id))",
           "INSERT INTO users (id, name) VALUES (1, 'John'), (2, 'Jane')",
           "INSERT INTO teams (id, name) VALUES (1, 'Team A'), (2, 'Team B')",
           "INSERT INTO members (user_id, team_id) VALUES (1, 1), (2, 2)"
         ]
    test "table with a composite PK can be used in a subquery", ctx do
      orig_req =
        make_shape_req("teams",
          where: "id IN (SELECT team_id FROM members WHERE user_id = 1)"
        )

      assert {req, 200, response} = shape_req(orig_req, ctx.opts)
      # Should contain the data record and the snapshot-end control message
      assert length(response) == 2

      assert %{"value" => %{"id" => "1", "name" => "Team A"}} =
               Enum.find(response, &Map.has_key?(&1, "key"))

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(response, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))

      # Basic update should be visible
      task = live_shape_req(req, ctx.opts)
      Postgrex.query!(ctx.db_conn, "UPDATE teams SET name = 'Team C' WHERE id = 1")

      assert {req, 200, [%{"value" => %{"id" => "1", "name" => "Team C"}}, _]} =
               Task.await(task)

      # Move-in should cause data to appear
      task = live_move_in(req, ctx.opts)
      Postgrex.query!(ctx.db_conn, "INSERT INTO members (user_id, team_id) VALUES (1, 2)")

      tag =
        value_tag(ctx.stack_id, req.handle, "v:2")

      assert {req, 200,
              [
                %{"headers" => %{"event" => "move-in"}},
                %{
                  "value" => %{"id" => "2", "name" => "Team B"},
                  "headers" => %{"tags" => [^tag], "is_move_in" => true}
                },
                %{"headers" => %{"control" => "snapshot-end"}},
                up_to_date_ctl()
              ]} =
               Task.await(task)

      # And move-out should be propagated
      task = live_shape_req(req, ctx.opts)
      Postgrex.query!(ctx.db_conn, "DELETE FROM members WHERE user_id = 1 AND team_id = 2")

      assert {_, 200,
              [
                %{
                  "headers" => %{
                    "event" => "move-out",
                    "patterns" => [%{"pos" => 0, "value" => ^tag}]
                  }
                },
                _
              ]} =
               Task.await(task)
    end

    @tag with_sql: [
           "CREATE TABLE members (user_id INTEGER, team_id INTEGER, flag BOOLEAN, PRIMARY KEY (user_id, team_id))",
           """
           CREATE TABLE member_details (
             id SERIAL PRIMARY KEY,
             user_id INTEGER,
             team_id INTEGER,
             role TEXT NOT NULL,
             FOREIGN KEY (user_id, team_id) REFERENCES members(user_id, team_id)
           )
           """,
           "INSERT INTO members (user_id, team_id, flag) VALUES (1, 1, TRUE), (2, 2, FALSE)",
           "INSERT INTO member_details (user_id, team_id, role) VALUES (1, 1, 'Member'), (2, 2, 'Member')"
         ]
    test "subqueries can reference composite PKs", ctx do
      orig_req =
        make_shape_req("member_details",
          where: "(user_id, team_id) IN (SELECT user_id, team_id FROM members WHERE flag = TRUE)"
        )

      assert {req, 200, response} = shape_req(orig_req, ctx.opts)
      # Should contain the data record and the snapshot-end control message
      assert length(response) == 2

      assert %{"value" => %{"id" => "1", "role" => "Member"}} =
               Enum.find(response, &Map.has_key?(&1, "key"))

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(response, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))

      # Basic update should be visible
      task = live_shape_req(req, ctx.opts)
      Postgrex.query!(ctx.db_conn, "UPDATE member_details SET role = 'Admin' WHERE id = 1")

      assert {req, 200, [%{"value" => %{"id" => "1", "role" => "Admin"}}, _]} =
               Task.await(task)

      # And a move should be visible
      task = live_move_in(req, ctx.opts)

      Postgrex.query!(
        ctx.db_conn,
        "UPDATE members SET flag = TRUE WHERE (user_id, team_id) = (2, 2)"
      )

      tag =
        value_tag(ctx.stack_id, req.handle, "3:v:23:v:2")

      assert {req, 200,
              [
                %{"headers" => %{"event" => "move-in"}},
                %{
                  "headers" => %{"tags" => [^tag]},
                  "value" => %{"id" => "2", "role" => "Member"}
                },
                %{"headers" => %{"control" => "snapshot-end"}},
                up_to_date_ctl()
              ]} =
               Task.await(task)

      # And move-out should be propagated
      task = live_shape_req(req, ctx.opts)

      Postgrex.query!(
        ctx.db_conn,
        "UPDATE members SET flag = FALSE WHERE (user_id, team_id) = (2, 2)"
      )

      assert {_, 200,
              [
                %{
                  "headers" => %{
                    "event" => "move-out",
                    "patterns" => [%{"pos" => 0, "value" => ^tag}]
                  }
                },
                _
              ]} =
               Task.await(task)
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, value INT NOT NULL, other_value INT NOT NULL)",
           "CREATE TABLE child (id INT PRIMARY KEY, value INT NOT NULL, other_value INT NOT NULL)",
           "INSERT INTO parent (id, value, other_value) VALUES (1, 10, 10), (2, 20, 5)",
           "INSERT INTO child (id, value, other_value) VALUES (1, 10, 10), (2, 10, 5), (3, 20, 20)"
         ]
    test "subqueries work with params", ctx do
      base_req =
        make_shape_req("child",
          where:
            "value in (SELECT value FROM parent WHERE other_value >= $2) AND other_value >= $1",
          params: %{"1" => "10", "2" => "6"}
        )

      assert {req, 200, response} = shape_req(base_req, ctx.opts)
      # Should contain the data record and the snapshot-end control message
      assert length(response) == 2

      assert %{"value" => %{"id" => "1", "value" => "10"}} =
               Enum.find(response, &Map.has_key?(&1, "key"))

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(response, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))

      # Basic update should be visible
      task = live_shape_req(req, ctx.opts)
      Postgrex.query!(ctx.db_conn, "UPDATE child SET other_value = 20 WHERE id = 2")

      assert {req, 200, [%{"value" => %{"id" => "2", "other_value" => "20"}}, _]} =
               Task.await(task)

      # Move should be visible
      task = live_move_in(req, ctx.opts)
      Postgrex.query!(ctx.db_conn, "UPDATE parent SET other_value = 10 WHERE id = 2")

      tag_hash =
        value_tag(ctx.stack_id, req.handle, "v:20")

      # DNF tags: "subquery_hash/row_predicate_slot"
      tag = "#{tag_hash}/1"

      assert {_, 200,
              [
                %{"headers" => %{"event" => "move-in"}},
                %{"headers" => %{"tags" => [^tag]}, "value" => %{"id" => "3"}},
                %{"headers" => %{"control" => "snapshot-end"}},
                up_to_date_ctl()
              ]} =
               Task.await(task)
    end

    @tag with_sql: [
           ~S|CREATE TABLE "Parent" (id INT PRIMARY KEY, "Value" INT NOT NULL, "otherValue" INT NOT NULL)|,
           ~S|CREATE TABLE "Child" (id INT PRIMARY KEY, "Value" INT NOT NULL, "parentId" INT NOT NULL)|,
           ~S|INSERT INTO "Parent" (id, "Value", "otherValue") VALUES (1, 10, 10), (2, 20, 5)|,
           ~S|INSERT INTO "Child" (id, "Value", "parentId") VALUES (1, 10, 1), (2, 10, 2), (3, 20, 2)|
         ]
    test "subqueries work with quoted column names and are tagged correctly", ctx do
      orig_req =
        make_shape_req(~S|"Child"|,
          where:
            ~S|"parentId" in (SELECT "id" FROM "Parent" WHERE "otherValue" >= $2) AND "Value" >= $1|,
          params: %{"1" => "10", "2" => "6"}
        )

      assert {req, 200, response} = shape_req(orig_req, ctx.opts)
      # Should contain the data record and the snapshot-end control message
      assert length(response) == 2

      tag_hash =
        value_tag(ctx.stack_id, req.handle, "v:1")

      # DNF tags: "subquery_hash/row_predicate_slot"
      tag = "#{tag_hash}/1"

      assert %{
               "value" => %{"id" => "1", "parentId" => "1", "Value" => "10"},
               "headers" => %{"tags" => [^tag]}
             } =
               Enum.find(response, &Map.has_key?(&1, "key"))

      assert %{"headers" => %{"control" => "snapshot-end"}} =
               Enum.find(response, &(Map.get(&1, "headers", %{})["control"] == "snapshot-end"))
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, value INT NOT NULL)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES parent(id), value INT NOT NULL)",
           "INSERT INTO parent (id, value) VALUES (1, 1), (2, 2)",
           "INSERT INTO child (id, parent_id, value) VALUES (1, 1, 10), (2, 2, 20)"
         ]
    test "multiple actions result in a correct event sequence", ctx do
      req = make_shape_req("child", where: "parent_id in (SELECT id FROM parent WHERE value = 1)")

      assert {req, 200, [data, _snapshot_end]} = shape_req(req, ctx.opts)

      assert %{
               "value" => %{"id" => "1", "parent_id" => "1", "value" => "10"},
               "headers" => %{"operation" => "insert", "tags" => [tag]}
             } = data

      for stmt <- [
            # Move-out
            "UPDATE parent SET value = 2 WHERE id = 1",
            # Commit each child's change before the move-in takes its snapshot.
            "UPDATE child SET value = 11 WHERE id = 1",
            "UPDATE child SET value = 12 WHERE id = 2",
            "UPDATE parent SET value = 1 WHERE id = 2",
            "UPDATE child SET value = 13 WHERE id = 1",
            "UPDATE parent SET value = 1 WHERE id = 1"
          ],
          do: Postgrex.query!(ctx.db_conn, stmt)

      assert Support.TestUtils.wait_until(
               fn ->
                 {_, 200, messages} = shape_req(req, ctx.opts)

                 Enum.count(messages, fn message ->
                   match?(%{"headers" => %{"control" => "snapshot-end"}}, message)
                 end) == 2
               end,
               5_000
             )

      assert {req, 200,
              [
                %{"headers" => %{"event" => "move-out"}},
                %{"headers" => %{"event" => "move-in"}},
                %{
                  "headers" => %{"operation" => "insert", "is_move_in" => true, "tags" => [tag2]},
                  "value" => %{"parent_id" => "2", "value" => "12"}
                },
                %{"headers" => %{"control" => "snapshot-end"}},
                %{"headers" => %{"event" => "move-in"}},
                %{
                  "headers" => %{"operation" => "insert", "is_move_in" => true, "tags" => [^tag]},
                  "value" => %{"id" => "1", "parent_id" => "1", "value" => "13"}
                },
                %{"headers" => %{"control" => "snapshot-end"}},
                up_to_date_ctl()
              ]} = shape_req(req, ctx.opts)

      task = live_shape_req(req, ctx.opts)

      # Total move-out
      Postgrex.query!(ctx.db_conn, "UPDATE parent SET value = 2")

      assert {_, 200,
              [
                %{
                  "headers" => %{
                    "event" => "move-out",
                    "patterns" => [
                      %{"pos" => 0, "value" => ^tag},
                      %{"pos" => 0, "value" => ^tag2}
                    ]
                  }
                },
                %{"headers" => %{"control" => "up-to-date"}}
              ]} = Task.await(task)
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, value INT NOT NULL)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES parent(id), value INT NOT NULL)",
           "INSERT INTO parent (id, value) VALUES (1, 1), (2, 2), (3, 3)",
           "INSERT INTO child (id, parent_id, value) VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)"
         ]
    test "move-in into move-out into move-in of the same dependency row collapses queued oscillations",
         ctx do
      req = make_shape_req("child", where: "parent_id in (SELECT id FROM parent WHERE value = 1)")

      assert {req, 200, [data, _snapshot_end]} = shape_req(req, ctx.opts)

      assert %{
               "value" => %{"id" => "1", "parent_id" => "1", "value" => "10"},
               "headers" => %{"operation" => "insert", "tags" => [_tag]}
             } = data

      settings =
        ctx.db_config |> Electric.Utils.deobfuscate_password() |> Keyword.put(:pool_size, 1)

      lock_conn = start_supervised!({Postgrex, settings}, id: :child_lock)
      consumer = Electric.Shapes.Consumer.name(ctx.stack_id, req.handle)

      # The lock holds the first move-in query, which has its snapshot by then,
      # until the changes after it are in the queue.
      assert {:ok, _} =
               Postgrex.transaction(lock_conn, fn tx ->
                 Postgrex.query!(tx, "LOCK TABLE child IN ACCESS EXCLUSIVE MODE", [])

                 # Move-in
                 Postgrex.query!(ctx.db_conn, "UPDATE parent SET value = 1 WHERE id = 2", [])

                 assert Support.TestUtils.wait_until(fn ->
                          match?(
                            %{active_move: %{snapshot: {_, _, _}}},
                            :sys.get_state(consumer).event_handler
                          )
                        end)

                 for stmt <- [
                       # Move-out
                       "UPDATE parent SET value = 2 WHERE id = 2",
                       # Move-in
                       "UPDATE parent SET value = 1 WHERE id = 2 OR id = 3",
                       # Move-out
                       "UPDATE parent SET value = 2 WHERE id = 2"
                     ],
                     do: Postgrex.query!(ctx.db_conn, stmt, [])

                 # Row 2 leaves and row 3 enters only once the last update is in.
                 assert Support.TestUtils.wait_until(fn ->
                          match?(
                            %{
                              queue: %{
                                move_out: %{0 => {[{2, _}], _, _}},
                                move_in: %{0 => {[{3, _}], _, _}}
                              }
                            },
                            :sys.get_state(consumer).event_handler
                          )
                        end)
               end)

      # Both move-ins have been served once the log carries two snapshot-ends.
      assert Support.TestUtils.wait_until(fn ->
               {_req, 200, body} = shape_req(req, ctx.opts)
               Enum.count(body, &match?(%{"headers" => %{"control" => "snapshot-end"}}, &1)) == 2
             end)

      tag2 =
        value_tag(ctx.stack_id, req.handle, "v:2")

      tag3 =
        value_tag(ctx.stack_id, req.handle, "v:3")

      # The reduced move queue keeps the first move-in/move-out pair for
      # dependency row 2, then drops the later move-in/move-out oscillation
      # before dependency row 3 moves in.
      assert {_req, 200,
              [
                %{"headers" => %{"event" => "move-in"}},
                %{
                  "headers" => %{"operation" => "insert", "is_move_in" => true, "tags" => [^tag2]},
                  "value" => %{"id" => "2", "value" => "20"}
                },
                %{"headers" => %{"control" => "snapshot-end"}},
                %{
                  "headers" => %{
                    "event" => "move-out",
                    "patterns" => [%{"pos" => 0, "value" => ^tag2}]
                  }
                },
                %{"headers" => %{"event" => "move-in"}},
                %{
                  "headers" => %{"operation" => "insert", "is_move_in" => true, "tags" => [^tag3]},
                  "value" => %{"id" => "3", "value" => "30"}
                },
                %{"headers" => %{"control" => "snapshot-end"}},
                up_to_date_ctl()
              ]} = shape_req(req, ctx.opts)
    end

    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, value INT NOT NULL)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES parent(id), value INT NOT NULL)"
         ]
    test "move-outs while processing move-ins are handled correctly", ctx do
      req = make_shape_req("child", where: "parent_id in (SELECT id FROM parent WHERE value = 1)")

      assert {req, 200, [%{"headers" => %{"control" => "snapshot-end"}}]} =
               shape_req(req, ctx.opts)

      task = live_move_in(req, ctx.opts)

      assert {:ok, _} =
               Postgrex.transaction(ctx.db_conn, fn conn ->
                 Postgrex.query!(conn, "INSERT INTO parent (id, value) VALUES (1, 1)")

                 Postgrex.query!(
                   conn,
                   "INSERT INTO child (id, parent_id, value) VALUES (1, 1, 10)"
                 )
               end)

      assert {req, 200,
              [
                %{"headers" => %{"event" => "move-in"}},
                %{
                  "value" => %{"id" => "1", "parent_id" => "1", "value" => "10"},
                  "headers" => %{"operation" => "insert", "tags" => [tag]}
                },
                %{"headers" => %{"control" => "snapshot-end"}},
                up_to_date_ctl()
              ]} =
               Task.await(task)

      task = live_shape_req(req, ctx.opts)

      Postgrex.query!(ctx.db_conn, "UPDATE parent SET value = 2 WHERE id = 1")

      assert {_req, 200,
              [
                %{
                  "headers" => %{
                    "event" => "move-out",
                    "patterns" => [%{"pos" => 0, "value" => ^tag}]
                  }
                },
                up_to_date_ctl()
              ]} =
               Task.await(task)
    end

    @tag with_sql: [
           "CREATE TABLE projects (id INT PRIMARY KEY, workspace_id INT NOT NULL, name TEXT NOT NULL)",
           "CREATE TABLE workspace_members (workspace_id INT, user_id INT, PRIMARY KEY (workspace_id, user_id))",
           "CREATE TABLE project_members (project_id INT, user_id INT, PRIMARY KEY (project_id, user_id))",
           "INSERT INTO workspace_members (workspace_id, user_id) VALUES (1, 100)",
           "INSERT INTO project_members (project_id, user_id) VALUES (1, 100), (3, 100)",
           "INSERT INTO projects (id, workspace_id, name) VALUES (1, 1, 'project 1'), (2, 1, 'project 2')"
         ]
    test "supports two subqueries at the same level with move-in", %{
      opts: opts,
      db_conn: db_conn
    } do
      where =
        "workspace_id IN (SELECT workspace_id FROM workspace_members WHERE user_id = 100) " <>
          "AND id IN (SELECT project_id FROM project_members WHERE user_id = 100)"

      req = make_shape_req("projects", where: where)
      assert {req, 200, _} = shape_req(req, opts)
      task = live_shape_req(req, opts)

      # Insert a project that satisfies both subqueries - user 100 is already a member of project 3
      # (added in setup) and workspace 1
      Postgrex.query!(
        db_conn,
        "INSERT INTO projects (id, workspace_id, name) VALUES (3, 1, 'project 3')",
        []
      )

      assert {req, 200, entries} = Task.await(task)

      assert [
               %{
                 "headers" => %{"operation" => "insert"},
                 "value" => %{"id" => "3", "workspace_id" => "1", "name" => "project 3"}
               },
               _
             ] = entries

      task = live_move_in(req, opts)

      # Cause a move-in by adding user 100 to project 2's project_members
      Postgrex.query!(
        db_conn,
        "INSERT INTO project_members (project_id, user_id) VALUES (2, 100)",
        []
      )

      # With DNF runtime, multiple same-level subqueries now handle move-ins correctly
      assert {_, 200, body} = Task.await(task)

      assert [%{"headers" => %{"event" => "move-in"}} | rest] = body

      assert Enum.any?(rest, fn
               %{"value" => %{"id" => "2", "name" => "project 2"}} -> true
               _ -> false
             end)
    end

    # Reproduces electric-sql/electric#4715.
    #
    # The outer consumer subscribes to each of its dependency materializers
    # with a hardcoded 5s `GenServer.call` timeout
    # (`Consumer.all_materializers_alive?/1` -> `Materializer.subscribe/1`).
    # A dependency materializer stays blocked in
    # `handle_continue(:start_materializer)` on
    # `Consumer.await_snapshot_start(..., :infinity)` until its own snapshot
    # starts. If the dependency snapshot takes longer than 5s, the subscribe
    # times out, Electric removes the outer shape, and the client's first
    # request returns 500. A later retry succeeds once the dependency snapshot
    # has finished.
    #
    # We reproduce that window deterministically by stalling only the
    # dependency (`parent`) shape's snapshot past the 5s subscribe timeout,
    # while leaving every other shape's snapshot untouched.
    @tag :slow
    @tag with_sql: [
           "CREATE TABLE parent (id INT PRIMARY KEY, value INT NOT NULL)",
           "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT NOT NULL REFERENCES parent(id), value INT NOT NULL)",
           "INSERT INTO parent (id, value) VALUES (1, 1), (2, 2)",
           "INSERT INTO child (id, parent_id, value) VALUES (1, 1, 10), (2, 2, 20)"
         ]
    test "cold dependency shape whose materializer is slow to snapshot does not surface a 500",
         %{opts: opts, stack_id: stack_id} do
      test_pid = self()

      # Stall the dependency (`parent`) shape's snapshot past the 5s subscribe
      # timeout, keeping its materializer blocked in start-up. Every other
      # shape (including the outer `child` shape) snapshots normally.
      Electric.StackConfig.put(
        stack_id,
        :create_snapshot_fn,
        fn task_parent, consumer, shape_handle, shape, snapshot_ctx ->
          if shape.root_table == {"public", "parent"} do
            send(test_pid, :stalling_dependency_snapshot)
            Process.sleep(6_000)
          end

          Electric.Shapes.Consumer.Snapshotter.stream_snapshot_from_db(
            task_parent,
            consumer,
            shape_handle,
            shape,
            snapshot_ctx
          )
        end
      )

      where = "parent_id IN (SELECT id FROM parent WHERE value = 1)"

      conn =
        conn("GET", "/v1/shape", %{table: "child", offset: "-1", where: where})
        |> Router.call(opts)

      # Confirm we actually exercised the stalled-dependency path.
      assert_received :stalling_dependency_snapshot

      # A cold nested shape should wait for its dependency materializers and
      # complete successfully rather than exposing the internal subscribe
      # timeout as a 500 to the client.
      assert %{status: 200} = conn
      assert [%{"value" => %{"id" => "1"}}, _] = Jason.decode!(conn.resp_body)
    end
  end

  describe "/v1/shapes - subset snapshots" do
    setup [:with_unique_db, :with_basic_tables, :with_sql_execute]

    setup :with_complete_stack

    setup(ctx) do
      :ok =
        Electric.StatusMonitor.wait_until_active(ctx.stack_id,
          timeout: ExUnit.configuration()[:assert_receive_timeout]
        )

      %{opts: Router.init(build_router_opts(ctx))}
    end

    @tag with_sql: [
           "CREATE TABLE parent (a TEXT, b TEXT)",
           "CREATE TABLE child (id INT PRIMARY KEY, a TEXT, b TEXT)",
           "INSERT INTO parent VALUES ('x', 'y')",
           "INSERT INTO child VALUES (1, 'x', 'y')"
         ]
    test "a subset of a persisted composite shape uses the tags of its existing handle", ctx do
      where = "(a,b) IN (SELECT a,b FROM parent)"

      shape =
        Electric.Shapes.Shape.new!("child",
          inspector: Electric.Postgres.Inspector.for_stack(ctx.stack_id),
          where: where
        )
        |> Map.delete(:composite_tag_encoding)

      {handle, _} = Electric.Shapes.get_or_create_shape_handle(ctx.stack_id, shape)
      :ok = Electric.ShapeCache.ShapeStatus.ShapeDb.WriteBuffer.flush_sync(ctx.stack_id)
      tag = value_tag(ctx.stack_id, handle, "a:v:xb:v:y")

      req = make_shape_req("child", where: where)

      assert {%{handle: ^handle} = req, 200, [%{"headers" => %{"tags" => [^tag]}}, _]} =
               shape_req(req, ctx.opts)

      assert {%{handle: ^handle}, 200, %{"data" => [%{"headers" => %{"tags" => [^tag]}}]}} =
               shape_req(req, ctx.opts, subset: %{where: "id = 1"})

      task = live_shape_req(req, ctx.opts)
      Postgrex.query!(ctx.db_conn, "DELETE FROM parent", [])

      assert {%{handle: ^handle}, 200,
              [
                %{
                  "headers" => %{
                    "event" => "move-out",
                    "patterns" => [%{"pos" => 0, "value" => ^tag}]
                  }
                },
                up_to_date_ctl()
              ]} = Task.await(task)
    end

    @tag with_sql: [
           "CREATE TABLE parent (a TEXT, b TEXT)",
           "CREATE TABLE child (id INT PRIMARY KEY, a TEXT, b TEXT)",
           "INSERT INTO parent VALUES ('x', 'y')",
           "INSERT INTO child VALUES (1, 'x', 'y')"
         ]
    test "a subset requested without a handle carries the tags of its shape log", ctx do
      req = make_shape_req("child", where: "(a,b) IN (SELECT a,b FROM parent)")

      assert {_, 200, [%{"headers" => %{"tags" => [tag]}}, _]} = shape_req(req, ctx.opts)

      assert {_, 200, %{"data" => [%{"headers" => %{"tags" => [^tag]}}]}} =
               shape_req(req, ctx.opts, subset: %{where: "id = 1"})
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "GET with log=changes_only doesn't return any data initial but lets all updates through",
         ctx do
      req = make_shape_req("items", log: "changes_only")

      assert {req, 200, [%{"headers" => %{"control" => "snapshot-end"}}]} =
               shape_req(req, ctx.opts)

      task = live_shape_req(req, ctx.opts)

      Postgrex.query!(ctx.db_conn, "UPDATE items SET value = 'test value 2'")

      assert {_, 200, [%{"value" => %{"id" => _, "value" => "test value 2"}}, _]} =
               Task.await(task)
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "GET with any parameter mentioning a subset returns a subset snapshot", ctx do
      req = make_shape_req("items", log: "changes_only")

      assert {_, 200,
              %{
                "metadata" => %{
                  "xmin" => _,
                  "xmax" => _,
                  "xip_list" => _,
                  "snapshot_mark" => mark,
                  "database_lsn" => _
                },
                "data" => [
                  %{
                    "value" => %{"id" => _, "value" => "test value 1"},
                    "headers" => %{"operation" => "insert", "snapshot_mark" => mark}
                  }
                ]
              }} = shape_req(req, ctx.opts, subset: %{})
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')",
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 2')"
         ]
    test "subsets can be filtered", ctx do
      req = make_shape_req("items", log: "changes_only")

      assert {_, 200,
              %{
                "metadata" => _,
                "data" => [
                  %{
                    "value" => %{"id" => _, "value" => "test value 2"}
                  }
                ]
              }} =
               shape_req(req, ctx.opts,
                 subset: %{where: "value ILIKE $1", params: %{"1" => "%2"}}
               )
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'a')",
           "INSERT INTO items VALUES (gen_random_uuid(), 'b')",
           "INSERT INTO items VALUES (gen_random_uuid(), 'c')"
         ]
    test "subsets constrain every disjunct of an OR-shaped base predicate", ctx do
      req =
        make_shape_req("items",
          log: "changes_only",
          where: "value = 'a' OR value = 'b'"
        )

      assert {_, 200, %{"metadata" => _, "data" => data}} =
               shape_req(req, ctx.opts, subset: %{where: "value = 'b'"})

      assert Enum.map(data, & &1["value"]["value"]) == ["b"]
    end

    test "rejects a subset limit above the cap before inspecting the table", ctx do
      req = make_shape_req("no_such_table")
      opts = Router.init(build_router_opts(ctx, subset_max_rows: 2))

      assert {_, 400, %{"errors" => %{"subset" => %{"limit" => ["must be at most 2"]}}}} =
               shape_req(req, opts, subset: %{limit: 3, order_by: "value"})
    end

    # One row more than the probe reads, so a probe that read without its limit would find four
    # rows, not the three it counts as over the cap, and serve them.
    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'a')",
           "INSERT INTO items VALUES (gen_random_uuid(), 'b')",
           "INSERT INTO items VALUES (gen_random_uuid(), 'c')",
           "INSERT INTO items VALUES (gen_random_uuid(), 'd')"
         ]
    test "caps unbounded subset snapshots without truncating the response", ctx do
      req = make_shape_req("items", log: "changes_only")
      opts = Router.init(build_router_opts(ctx, subset_max_rows: 2))

      assert {_, 400, %{"errors" => %{"subset" => %{"limit" => [message]}}}} =
               shape_req(req, opts, subset: %{})

      assert message =~ "add a limit of at most 2"

      assert {_, 200, %{"data" => [%{}, %{}, %{}, %{}]}} = shape_req(req, ctx.opts, subset: %{})

      assert {_, 200, %{"data" => [%{}, %{}]}} =
               shape_req(req, opts, subset: %{where: "value IN ('a', 'b')"})

      assert {_, 200, %{"data" => [%{}]}} =
               shape_req(req, opts, subset: %{where: "value = 'a'"})

      assert {_, 200,
              %{"data" => [%{"value" => %{"value" => "b"}}, %{"value" => %{"value" => "c"}}]}} =
               shape_req(req, opts, subset: %{limit: 2, offset: 1, order_by: "value"})
    end

    # A client sends `where_expr` and `order_by_expr` next to the fields they compile to. The
    # subset ignores both, so one named in the URL and in the body is no conflict.
    for field <- ~w(where_expr order_by_expr) do
      @tag with_sql: [
             "INSERT INTO items VALUES (gen_random_uuid(), 'a')",
             "INSERT INTO items VALUES (gen_random_uuid(), 'b')"
           ]
      test "a POST may name subset #{field} in both the URL and the body", ctx do
        conn =
          conn(
            "POST",
            "/v1/shape?table=items&offset=-1&log=changes_only&subset__#{unquote(field)}=x",
            Jason.encode!(%{"where" => "value = 'b'", unquote(field) => "y"})
          )
          |> Plug.Conn.put_req_header("content-type", "application/json")
          |> Router.call(ctx.opts)

        assert {200, %{"data" => [%{"value" => %{"value" => "b"}}]}} =
                 {conn.status, Jason.decode!(conn.resp_body)}
      end
    end

    @tag with_sql: [
           "CREATE TABLE queryable_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, secret_token TEXT NOT NULL)",
           "INSERT INTO queryable_users VALUES (1, 'Alice', 'supersecret123')",
           "INSERT INTO queryable_users VALUES (2, 'Bob', 'public')"
         ]
    test "subset snapshots allow subset__where on queryable columns that are not selected", ctx do
      conn =
        conn("GET", "/v1/shape", %{
          "table" => "queryable_users",
          "offset" => "-1",
          "queryable_columns" => "id,name,secret_token",
          "columns" => "id,name",
          "subset__where" => "secret_token = 'supersecret123'"
        })
        |> Router.call(ctx.opts)

      assert %{status: 200} = conn

      assert %{
               "metadata" => _,
               "data" => [
                 %{
                   "value" => %{"id" => "1", "name" => "Alice"}
                 }
               ]
             } = Jason.decode!(conn.resp_body)
    end

    @tag with_sql: [
           "CREATE TABLE queryable_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, secret_token TEXT NOT NULL)",
           "INSERT INTO queryable_users VALUES (1, 'Alice', 'supersecret123')"
         ]
    test "subset snapshots reject subset__where clauses outside queryable_columns", ctx do
      conn =
        conn("GET", "/v1/shape", %{
          "table" => "queryable_users",
          "offset" => "-1",
          "queryable_columns" => "id,name",
          "columns" => "id,name",
          "subset__where" => "secret_token = 'supersecret123'"
        })
        |> Router.call(ctx.opts)

      assert %{status: 400} = conn

      assert %{"errors" => %{"subset" => %{"where" => [message]}}} =
               Jason.decode!(conn.resp_body)

      assert message =~ "unknown reference secret_token"
    end

    @tag with_sql: [
           "CREATE TABLE queryable_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, secret_token TEXT NOT NULL)",
           "INSERT INTO queryable_users VALUES (1, 'Alice', 'supersecret123')"
         ]
    test "subset snapshots reject subset__order_by outside queryable_columns", ctx do
      conn =
        conn("GET", "/v1/shape", %{
          "table" => "queryable_users",
          "offset" => "-1",
          "queryable_columns" => "id,name",
          "columns" => "id,name",
          "subset__order_by" => "secret_token ASC"
        })
        |> Router.call(ctx.opts)

      assert %{status: 400} = conn

      assert %{"errors" => %{"subset" => %{"order_by" => [message]}}} =
               Jason.decode!(conn.resp_body)

      assert message =~ "unknown reference secret_token"
    end

    @tag with_sql: [
           "CREATE TABLE employees (id INT PRIMARY KEY, name TEXT NOT NULL)",
           "INSERT INTO employees VALUES (1, 'Zoe'), (2, 'Émile'), (3, 'Eve')"
         ]
    test "subsets can be sorted by a collation, and one Postgres refuses is a 400", ctx do
      req = make_shape_req("employees", log: "changes_only")
      sorted = &shape_req(req, ctx.opts, subset: %{order_by: &1, limit: 10})
      names = fn rows -> Enum.map(rows, & &1["value"]["name"]) end

      assert {_, 200, %{"data" => rows}} = sorted.(~s|name COLLATE "C"|)
      assert names.(rows) == ["Eve", "Zoe", "Émile"]

      assert {_, 200, %{"data" => rows}} = sorted.(~s|name COLLATE "en-x-icu"|)
      assert names.(rows) == ["Émile", "Eve", "Zoe"]

      for {order_by, reason} <- [
            {~s|name COLLATE "unknown"|, ~s|collation "unknown"|},
            {~s|id COLLATE "C"|, "collations are not supported by type integer"}
          ] do
        assert {_, 400, %{"errors" => %{"subset" => %{"order_by" => message}}}} =
                 sorted.(order_by)

        assert message =~ reason
      end

      assert {_, 400, %{"errors" => %{"subset" => %{"where" => message}}}} =
               shape_req(req, ctx.opts, subset: %{where: ~s|id COLLATE "C" = 1|})

      assert inspect(message) =~ "collations are not supported by type int4"
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')",
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 2')"
         ]
    test "subsets can be sorted and limited", ctx do
      req = make_shape_req("items", log: "changes_only")

      assert {_, 400, %{"errors" => %{"subset" => %{"order_by" => _}}}} =
               shape_req(req, ctx.opts, subset: %{limit: 1})

      assert {_, 200,
              %{
                "metadata" => _,
                "data" => [
                  %{
                    "value" => %{"id" => _, "value" => "test value 1"}
                  }
                ]
              }} =
               shape_req(req, ctx.opts, subset: %{limit: 1, order_by: "value ASC"})

      assert {_, 200,
              %{
                "metadata" => _,
                "data" => [
                  %{
                    "value" => %{"id" => _, "value" => "test value 2"}
                  }
                ]
              }} =
               shape_req(req, ctx.opts, subset: %{limit: 1, order_by: "value DESC"})
    end

    @tag with_sql: [
           "CREATE TYPE my_enum AS ENUM ('value1', 'value2', 'value3')",
           "CREATE TABLE enum_table (id UUID PRIMARY KEY, status my_enum NOT NULL)",
           "INSERT INTO enum_table VALUES (gen_random_uuid(), 'value1')",
           "INSERT INTO enum_table VALUES (gen_random_uuid(), 'value2')"
         ]
    test "subsets can filter by enum values", ctx do
      req = make_shape_req("enum_table", log: "changes_only")

      assert {_, 200,
              %{
                "metadata" => _,
                "data" => [
                  %{
                    "value" => %{"id" => _, "status" => "value1"}
                  }
                ]
              }} =
               shape_req(req, ctx.opts,
                 subset: %{where: "status = $1", params: %{"1" => "value1"}}
               )
    end

    @tag with_sql: [
           "CREATE TYPE my_enum AS ENUM ('value1', 'value2', 'value3')",
           "CREATE TABLE enum_table (id UUID PRIMARY KEY, status my_enum NOT NULL)",
           "INSERT INTO enum_table VALUES (gen_random_uuid(), 'value1')"
         ]
    test "subsets return 400 for invalid enum values", ctx do
      req = make_shape_req("enum_table", log: "changes_only")

      assert {_, 400, %{"errors" => %{"subset" => %{"where" => message}}}} =
               shape_req(req, ctx.opts, subset: %{where: "status = 'invalid_value'"})

      assert message =~ "invalid_value"
    end

    @tag with_sql: [
           "CREATE TYPE my_enum AS ENUM ('value1', 'value2', 'value3')",
           "CREATE TABLE enum_table (id UUID PRIMARY KEY, status my_enum NOT NULL)",
           "INSERT INTO enum_table VALUES (gen_random_uuid(), 'value1')",
           "INSERT INTO enum_table VALUES (gen_random_uuid(), 'value2')"
         ]
    test "subsets can filter by enum values using IN", ctx do
      req = make_shape_req("enum_table", log: "changes_only")

      assert {_, 200,
              %{
                "metadata" => _,
                "data" => [
                  %{
                    "value" => %{"id" => _, "status" => "value1"}
                  }
                ]
              }} =
               shape_req(req, ctx.opts, subset: %{where: "status IN ('value1', 'value3')"})
    end

    @tag with_sql: [
           "CREATE TYPE my_enum AS ENUM ('value1', 'value2', 'value3')",
           "CREATE TABLE enum_table (id UUID PRIMARY KEY, status my_enum NOT NULL)",
           "INSERT INTO enum_table VALUES (gen_random_uuid(), 'value1')"
         ]
    test "subsets return 400 for invalid enum values in IN clause", ctx do
      req = make_shape_req("enum_table", log: "changes_only")

      assert {_, 400, %{"errors" => %{"subset" => %{"where" => message}}}} =
               shape_req(req, ctx.opts,
                 subset: %{where: "status = ANY($1)", params: %{"1" => "{invalid_value}"}}
               )

      assert message =~ "invalid_value"
    end

    @tag with_sql: [
           "CREATE TABLE employees (id INT PRIMARY KEY, \"firmId\" INT NOT NULL, badge TEXT NOT NULL)",
           "INSERT INTO employees VALUES (1, 1, '42'), (2, 1, 'badge-of-two')"
         ]
    test "a subset where whose cast fails on a row value answers without the value", ctx do
      req = make_shape_req("employees", log: "changes_only", where: ~s|"firmId" = 1|)
      message = "a cast in the subset where failed on a row value"

      assert {_, 400, %{"errors" => %{"subset" => %{"where" => ^message}}} = body} =
               shape_req(req, ctx.opts, subset: %{where: "badge::int > 0"})

      refute Jason.encode!(body) =~ "badge-of-two"

      conn =
        conn(
          "POST",
          "/v1/shape?" <>
            URI.encode_query(%{
              "table" => "employees",
              "offset" => "-1",
              "log" => "changes_only",
              "where" => ~s|"firmId" = 1|
            }),
          Jason.encode!(%{"where" => "badge::int > 0", "order_by" => "id", "limit" => 5})
        )
        |> Plug.Conn.put_req_header("content-type", "application/json")
        |> Router.call(ctx.opts)

      assert {400, %{"errors" => %{"subset" => %{"where" => ^message}}}} =
               {conn.status, Jason.decode!(conn.resp_body)}

      refute conn.resp_body =~ "badge-of-two"
    end

    test "subsets return 400 for oversized where clauses", ctx do
      req = make_shape_req("items", log: "changes_only")
      large_where = "value = '" <> String.duplicate("a", 70_000) <> "'"

      assert {_, 400, %{"errors" => %{"subset" => %{"where" => [message]}}}} =
               shape_req(req, ctx.opts, subset: %{where: large_where})

      assert message =~ "bigger than maximum size"
    end

    test "a where whose repeated operands expand too far gets a 400", ctx do
      where =
        Enum.reduce(1..15, "value IS DISTINCT FROM 'a'", fn _, clause ->
          "(#{clause}) IS DISTINCT FROM true"
        end)

      assert {_, 400, %{"errors" => %{"where" => [shape_message]}}} =
               shape_req(make_shape_req("items", where: where), ctx.opts)

      req = make_shape_req("items", log: "changes_only")

      assert {_, 400, %{"errors" => %{"subset" => %{"where" => [subset_message]}}}} =
               shape_req(req, ctx.opts, subset: %{where: where})

      assert shape_message =~ "expands to more than 150000 terms"
      assert subset_message =~ "expands to more than 150000 terms"
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "subsets can filter with explicit type cast on parameter", ctx do
      req = make_shape_req("items", log: "changes_only")

      # Explicit casts on parameters (e.g. $1::text) must preserve param_ref
      # metadata so the parameter can be resolved during query rebuilding
      assert {_, 200,
              %{
                "metadata" => _,
                "data" => [
                  %{
                    "value" => %{"id" => _, "value" => "test value 1"}
                  }
                ]
              }} =
               shape_req(req, ctx.opts,
                 subset: %{where: "value = $1::text", params: %{"1" => "test value 1"}}
               )
    end

    test "a where or order_by that nests too deep to parse gets a 400", ctx do
      deep = "1" <> String.duplicate(" + 1", 3_000) <> " = 1"

      assert {_, 400, %{"errors" => %{"where" => [shape_message]}}} =
               shape_req(make_shape_req("items", where: deep), ctx.opts)

      req = make_shape_req("items", log: "changes_only")

      assert {_, 400, %{"errors" => %{"subset" => %{"where" => [where_message]}}}} =
               shape_req(req, ctx.opts, subset: %{where: deep})

      assert {_, 400, %{"errors" => %{"subset" => %{"order_by" => [order_by_message]}}}} =
               shape_req(req, ctx.opts,
                 subset: %{order_by: "value" <> String.duplicate(" || value", 3_000), limit: 1}
               )

      assert shape_message =~ "nests deeper than 100 levels"
      assert where_message =~ "nests deeper than 100 levels"
      assert order_by_message =~ "nests deeper than 100 levels"
    end

    # --- SQL injection prevention in ORDER BY (integration tests) ---

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "rejects CAST with subquery injection in order_by", ctx do
      req = make_shape_req("items", log: "changes_only")

      assert {_, 400, %{"errors" => %{"subset" => %{"order_by" => [message]}}}} =
               shape_req(req, ctx.opts,
                 subset: %{order_by: ~s|CAST((SELECT version()) AS int) DESC|}
               )

      assert message =~ "not allowed in ORDER BY"
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "rejects function call injection in order_by", ctx do
      req = make_shape_req("items", log: "changes_only")

      assert {_, 400, %{"errors" => %{"subset" => %{"order_by" => [message]}}}} =
               shape_req(req, ctx.opts, subset: %{order_by: ~s|pg_sleep(5)|})

      assert message =~ "not allowed in ORDER BY"
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "rejects bare subquery injection in order_by", ctx do
      req = make_shape_req("items", log: "changes_only")

      assert {_, 400, %{"errors" => %{"subset" => %{"order_by" => [message]}}}} =
               shape_req(req, ctx.opts, subset: %{order_by: ~s|(SELECT count(*) FROM pg_tables)|})

      assert message =~ "not allowed in ORDER BY"
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "rejects type cast injection in order_by", ctx do
      req = make_shape_req("items", log: "changes_only")

      assert {_, 400, %{"errors" => %{"subset" => %{"order_by" => [message]}}}} =
               shape_req(req, ctx.opts, subset: %{order_by: ~s|id::text|})

      assert message =~ "not allowed in ORDER BY"
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "rejects information_schema enumeration via order_by", ctx do
      req = make_shape_req("items", log: "changes_only")

      payload =
        ~s|CAST((SELECT string_agg(table_name, ',') FROM information_schema.tables) AS int) DESC|

      assert {_, 400, %{"errors" => %{"subset" => %{"order_by" => [message]}}}} =
               shape_req(req, ctx.opts, subset: %{order_by: payload})

      assert message =~ "not allowed in ORDER BY"
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'test value 1')"
         ]
    test "rejects CASE expression injection in order_by", ctx do
      req = make_shape_req("items", log: "changes_only")

      assert {_, 400, %{"errors" => %{"subset" => %{"order_by" => [message]}}}} =
               shape_req(req, ctx.opts,
                 subset: %{
                   order_by: ~s|CASE WHEN (SELECT true) THEN 1 ELSE 0 END|
                 }
               )

      assert message =~ "not allowed in ORDER BY"
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'a')",
           "INSERT INTO items VALUES (gen_random_uuid(), 'b')"
         ]
    test "rejects LIMIT, OFFSET and FETCH clauses in order_by", ctx do
      req = make_shape_req("items", log: "changes_only")

      for order_by <- [
            "value OFFSET (SELECT 1)",
            "value LIMIT (SELECT count(*) FROM items)",
            "value FETCH FIRST (SELECT 1) ROWS ONLY"
          ] do
        assert {_, 400, %{"errors" => %{"subset" => %{"order_by" => [message]}}}} =
                 shape_req(req, ctx.opts, subset: %{order_by: order_by})

        assert message =~ "malformed query ending with SQL clauses"
      end
    end

    @tag with_sql: [
           "INSERT INTO items VALUES (gen_random_uuid(), 'a')"
         ]
    test "a POST order_by with a deeply nested LIMIT gets a 400", ctx do
      chain = Enum.map_join(1..600, "+", fn _ -> "1" end)

      for body <- [
            %{"order_by" => "value LIMIT #{chain}"},
            %{"subset" => %{"order_by" => "value OFFSET #{chain}"}}
          ] do
        conn =
          conn("POST", "/v1/shape?table=items&offset=-1&log=changes_only", Jason.encode!(body))
          |> Plug.Conn.put_req_header("content-type", "application/json")
          |> Router.call(ctx.opts)

        assert {400, %{"errors" => %{"subset" => %{"order_by" => [message]}}}} =
                 {conn.status, Jason.decode!(conn.resp_body)}

        assert message =~ "the order by clause nests deeper than 100 levels"
      end
    end

    test "GET requests aren't cached", ctx do
      req = make_shape_req("items", log: "changes_only", subset: %{}, offset: "-1")

      result =
        conn("GET", "/v1/shape", req)
        |> Router.call(ctx.opts)

      assert %{status: 200} = result

      assert Plug.Conn.get_resp_header(result, "cache-control") == ["no-cache"]
    end
  end

  describe "404" do
    test "GET on invalid path returns 404", _ do
      conn =
        conn("GET", "/invalidpath")
        |> Router.call([])

      assert %{status: 404} = conn

      allowed_methods =
        conn
        |> Plug.Conn.get_resp_header("access-control-allow-methods")
        |> List.first("")
        |> String.split(",")
        |> Enum.map(&String.trim/1)
        |> MapSet.new()

      assert allowed_methods == MapSet.new(["GET", "HEAD"])
    end
  end

  describe "secure mode" do
    setup [:with_unique_db, :with_basic_tables]

    setup :with_complete_stack
    setup :secure_mode

    setup(ctx, do: %{opts: Router.init(build_router_opts(ctx))})

    setup(ctx) do
      :ok =
        Electric.StatusMonitor.wait_until_active(ctx.stack_id,
          timeout: ExUnit.configuration()[:assert_receive_timeout]
        )

      %{
        api_opts:
          Electric.Shapes.Api.plug_opts(
            stack_id: ctx.stack_id,
            pg_id: "12345",
            stack_events_registry: Electric.stack_events_registry(),
            stack_ready_timeout: Access.get(ctx, :stack_ready_timeout, 100),
            shape_cache: {Mock.ShapeCache, []},
            storage: {Electric.ShapeCache.Storage.PureFileStorage, []},
            inspector: {__MODULE__, []},
            registry: Registry.ServeShapePlugTest,
            long_poll_timeout: 20_000,
            max_age: 60,
            stale_age: 300,
            persistent_kv: ctx.persistent_kv,
            max_concurrent_requests: Electric.Config.get_env(:max_concurrent_requests),
            allow_shape_deletion: true
          )
      }
    end

    test "allows access to / without secret", %{secret: secret} do
      assert %{status: 200} = Router.call(conn("GET", "/"), secret: secret)
    end

    test "allows access to /nonexistent without secret", %{secret: secret} do
      assert %{status: 404} = Router.call(conn("GET", "/nonexistent"), secret: secret)
    end

    test "allows access to /v1/health without secret", %{opts: opts} do
      assert %{status: 200} = Router.call(conn("GET", "/v1/health"), opts)
    end

    test "allows OPTIONS requests to /v1/shape without secret", %{secret: secret} do
      # No secret provided
      assert %{status: 204} = Router.call(conn("OPTIONS", "/v1/shape"), secret: secret)
    end

    test "requires secret for /v1/shape", %{secret: secret, api_opts: api_opts} do
      # No secret provided
      assert %{status: 401} = Router.call(conn("GET", "/v1/shape"), secret: secret)

      # Wrong secret
      assert %{status: 401} =
               Router.call(conn("GET", "/v1/shape?secret=wrong_secret"), secret: secret)

      # Correct secret
      assert %{status: 400} =
               Router.call(
                 conn("GET", "/v1/shape?secret=#{secret}"),
                 Keyword.merge([secret: secret], api_opts)
               )
    end

    test "accepts the secret in the authorization header for /v1/shape and its subpaths", %{
      secret: secret,
      api_opts: api_opts
    } do
      opts = Keyword.merge([secret: secret], api_opts)

      for path <- ["/v1/shape", "/v1/shape/"] do
        assert %{status: 400} =
                 Router.call(
                   conn("GET", path)
                   |> Plug.Conn.put_req_header("authorization", "Bearer #{secret}"),
                   opts
                 ),
               "expected 400 (authenticated) for GET #{path} with a bearer secret"
      end

      assert %{status: 401} = Router.call(conn("GET", "/v1/shape/multiplex"), opts)

      assert %{status: status} =
               Router.call(
                 conn("GET", "/v1/shape/multiplex")
                 |> Plug.Conn.put_req_header("authorization", "Bearer #{secret}"),
                 opts
               )

      assert status != 401, "expected the multiplex socket route to pass the bearer secret"
    end

    test "refuses a wrong bearer secret on /v1/shape even with the right secret in the query", %{
      secret: secret,
      api_opts: api_opts
    } do
      assert %{status: 401} =
               Router.call(
                 conn("GET", "/v1/shape?secret=#{secret}")
                 |> Plug.Conn.put_req_header("authorization", "Bearer wrong_secret"),
                 Keyword.merge([secret: secret], api_opts)
               )
    end

    test "also supports old api_secret parameter", %{secret: secret, api_opts: api_opts} do
      assert %{status: 400} =
               Router.call(
                 conn("GET", "/v1/shape?api_secret=#{secret}"),
                 Keyword.merge([secret: secret], api_opts)
               )
    end

    test "requires secret for /v1/shape deletion", %{secret: secret, api_opts: api_opts} do
      # No secret provided
      assert %{status: 401} = Router.call(conn("DELETE", "/v1/shape"), secret: secret)

      # Wrong secret
      assert %{status: 401} =
               Router.call(conn("DELETE", "/v1/shape?secret=wrong_secret"), secret: secret)

      # Correct secret
      assert %{status: 400} =
               Router.call(
                 conn("DELETE", "/v1/shape?secret=#{secret}"),
                 Keyword.merge([secret: secret], api_opts)
               )

      # Note: Returns 400 because shape params are required, but authentication passed
    end

    test "requires secret for path-normalization variants of /v1/shape", %{
      secret: secret,
      api_opts: api_opts
    } do
      # Each of these raw request targets routes to the shape handler once
      # `match/2` percent-decodes and empty-segment-strips the path, but its raw
      # request_path is not exactly "/v1/shape". Authentication must gate on the
      # resolved route, so all of them still require the secret.
      #
      # `//v1/shape` is provable only over the wire: Plug.Test runs paths through
      # URI.parse, which reads a leading "//" as an authority (host=v1) and 404s
      # regardless of the fix, so it's intentionally omitted here.
      for path <- ["/v1/shape/", "/v1//shape", "/v1/shape//", "/v1/%73hape"] do
        opts = Keyword.merge([secret: secret], api_opts)

        assert %{status: 401} = Router.call(conn("GET", path), opts),
               "expected 401 for GET #{path}"

        assert %{status: 401} = Router.call(conn("DELETE", path), opts),
               "expected 401 for DELETE #{path}"

        # And the secret still grants access via the normalized path (proving we
        # gate on the resolved route rather than rejecting these outright).
        assert %{status: 400} = Router.call(conn("GET", path <> "?secret=#{secret}"), opts),
               "expected 400 (authenticated) for GET #{path} with secret"
      end
    end
  end

  defp get_resp_shape_handle(conn), do: get_resp_header(conn, "electric-handle")
  defp get_resp_last_offset(conn), do: get_resp_header(conn, "electric-offset")

  defp localized_shape_params(extra) do
    Map.merge(
      %{
        table: ~S|"Assessment"|,
        offset: "-1",
        columns: ~S|"id","resultLabel"|,
        locale: "NL",
        localized_columns: ~S|"resultLabel"|
      },
      extra
    )
  end

  defp get_resp_header(conn, header) do
    assert [val] = Plug.Conn.get_resp_header(conn, header)
    val
  end

  defp get_resp_schema(conn) do
    conn
    |> get_resp_header("electric-schema")
    |> Jason.decode!()
  end

  defp make_shape_req(table, opts \\ []) do
    opts
    |> Map.new()
    |> Map.put(:table, table)
  end

  # Independently computes the expected subquery row tag (mirrors
  # Electric.Shapes.SubqueryTags.make_value_hash_raw/3) so assertions document the
  # wire format rather than reusing the code under test. `namespaced_value` is the
  # already-prefixed tag value, e.g. "v:1".
  defp value_tag(stack_id, handle, namespaced_value) do
    :crypto.hash(:md5, stack_id <> handle <> namespaced_value)
    |> Base.encode16(case: :lower)
  end

  defp shape_req(orig_base, router_opts, opts \\ []) do
    base =
      orig_base
      |> Map.put_new(:offset, "-1")
      |> Map.put_new(:live, false)
      |> Map.merge(Map.new(opts))

    result =
      conn("GET", "/v1/shape", base)
      |> Router.call(router_opts)

    case {result.status, Plug.Conn.get_resp_header(result, "electric-snapshot")} do
      {200, ["true"]} ->
        base
        |> Map.put(:handle, get_resp_shape_handle(result))
        |> then(&{&1, result.status, Jason.decode!(result.resp_body)})

      {200, _} ->
        base
        |> Map.put(:handle, get_resp_shape_handle(result))
        |> Map.put(:offset, get_resp_last_offset(result))
        |> then(&{&1, result.status, Jason.decode!(result.resp_body)})

      _ ->
        {base, result.status, Jason.decode!(result.resp_body)}
    end
  end

  # The event and its snapshot can be separate appends. Follow the returned
  # offsets, keeping every change and only the final up-to-date control.
  defp live_move_in(req, opts) do
    Task.async(fn -> read_move_in(%{req | live: true}, opts, []) end)
  end

  defp read_move_in(req, opts, previous) do
    {next, 200, entries} = shape_req(req, opts)
    {up_to_date_ctl() = control, changes} = List.pop_at(entries, -1)
    assert changes != [] and next.offset != req.offset
    entries = previous ++ changes

    if Enum.any?(changes, &match?(%{"headers" => %{"control" => "snapshot-end"}}, &1)) do
      {next, 200, entries ++ [control]}
    else
      read_move_in(next, opts, entries)
    end
  end

  defp live_shape_req(base, router_opts, opts \\ []) do
    Task.async(fn ->
      shape_req(base |> Map.put(:live, true), router_opts, opts)
    end)
  end
end
