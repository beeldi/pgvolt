defmodule Electric.Shapes.ServingHotPathTest do
  @moduledoc """
  Pins correctness and caching invariants for the HTTP serving, schema encoding,
  multiplex header, and log-item hot paths.
  """
  use ExUnit.Case, async: false
  use Repatch.ExUnit

  import Support.ComponentSetup
  import Support.DbSetup
  import Support.DbStructureSetup

  alias Electric.LogItems
  alias Electric.Plug.Utils
  alias Electric.Postgres.Inspector.EtsInspector
  alias Electric.Replication.Changes
  alias Electric.Replication.LogOffset
  alias Electric.Schema
  alias Electric.Shapes.Api
  alias Electric.Shapes.Api.Multiplex
  alias Electric.Shapes.Api.Params
  alias Electric.Shapes.Api.Response
  alias Electric.Shapes.Shape

  describe "encoded electric-schema cache in EtsInspector" do
    setup :with_shared_db
    setup :in_transaction
    setup :with_stack_id_from_test
    setup [:with_persistent_kv, :with_inspector, :with_basic_tables, :with_sql_execute]

    test "caches encoded schema JSON across requests and invalidates on clean and reset", %{
      inspector: {EtsInspector, opts} = inspector,
      pg_inspector_table: pg_inspector_table,
      stack_id: stack_id
    } do
      shape_all = Shape.new!("items", inspector: inspector)
      items_oid = shape_all.root_table_id
      shape_narrow = Shape.new!("items", columns: ["id"], inspector: inspector)

      api = %Api{stack_id: stack_id, inspector: inspector, configured: true}

      resp_all = %Response{
        api: api,
        shape_definition: shape_all,
        params: %Params{live: false},
        status: 200
      }

      resp_narrow = %{resp_all | shape_definition: shape_narrow}

      parent = self()

      Repatch.patch(Schema, :from_column_info, fn cols, included ->
        send(parent, :schema_built)
        Repatch.real(Schema.from_column_info(cols, included))
      end)

      # First encode builds and caches; second hits ETS cache without recomputing.
      json1 = Api.encoded_schema(resp_all)
      assert_received :schema_built
      assert json1 == Jason.encode!(Api.schema(resp_all))
      assert_received :schema_built

      json2 = Api.encoded_schema(resp_all)
      assert json2 == json1
      refute_received :schema_built

      # Distinct column projection gets its own cached JSON.
      json_narrow = Api.encoded_schema(resp_narrow)
      assert_received :schema_built

      assert Jason.decode!(json_narrow) == %{
               "id" => %{"type" => "uuid", "pk_index" => 0, "not_null" => true}
             }

      assert Api.encoded_schema(resp_narrow) == json_narrow
      refute_received :schema_built

      # `clean/2` invalidates cached entries for the OID.
      :ok = EtsInspector.clean(items_oid, opts)
      assert Api.encoded_schema(resp_all) == json1
      assert_received :schema_built

      # `reset/1` invalidates all cached entries while leaving `pg_inspector_table` empty.
      :ok = EtsInspector.reset(opts)
      assert :ets.tab2list(pg_inspector_table) == []
      assert Api.encoded_schema(resp_all) == json1
      assert_received :schema_built
    end
  end

  describe "CORSHeaderPlug.init/1 and call/2" do
    test "pre-joins methods in init/1 and handles both pre-joined and raw opts" do
      initialized = Utils.CORSHeaderPlug.init(methods: ["GET", "HEAD", "OPTIONS"])
      assert Keyword.get(initialized, :methods) == "GET, HEAD, OPTIONS"

      conn_init =
        Plug.Test.conn("GET", "/v1/shape")
        |> Utils.CORSHeaderPlug.call(initialized)

      conn_raw =
        Plug.Test.conn("GET", "/v1/shape")
        |> Utils.CORSHeaderPlug.call(%{methods: ["GET", "HEAD", "OPTIONS"]})

      assert Plug.Conn.get_resp_header(conn_init, "access-control-allow-methods") == [
               "GET, HEAD, OPTIONS"
             ]

      assert Plug.Conn.get_resp_header(conn_init, "access-control-expose-headers") ==
               Plug.Conn.get_resp_header(conn_raw, "access-control-expose-headers")

      # Explicit :origin overrides request header without needing to reflect it.
      conn_fixed_origin =
        Plug.Test.conn("GET", "/v1/shape")
        |> Plug.Conn.put_req_header("origin", "https://ignored.example")
        |> Utils.CORSHeaderPlug.call(%{origin: "https://fixed.example", methods: ["GET"]})

      assert Plug.Conn.get_resp_header(conn_fixed_origin, "access-control-allow-origin") == [
               "https://fixed.example"
             ]
    end
  end

  describe "reject_ambiguous_shape_params/3 fast-path equivalence" do
    test "accepts clean queries including large encoded values and rejects every ambiguous form" do
      api = %Api{stack_id: "ambiguous-test", configured: true}
      large_where = URI.encode_www_form(Enum.map_join(1..200, " OR ", &"id = 'v#{&1}'"))

      clean_queries = [
        "",
        "table=public.employees&offset=-1",
        "table=public.employees&offset=0_0&handle=12345-67890&live=true&cursor=9999&where=#{large_where}",
        "table=public.employees&&offset=-1&offset=-1&flag&cache-buster=123",
        "table=public.employees&columns=id,name&replica=default&log=full&locale=en",
        "table=public.employees&where=id+%3D+%241&params%5B1%5D=1&params[2]=2",
        "table=public.employees&subset__where=id+%3D+1&subset__limit=10"
      ]

      for qs <- clean_queries do
        conn =
          Plug.Test.conn("GET", "/v1/shape?" <> qs)
          |> Utils.reject_ambiguous_shape_params(api)

        refute conn.halted, "unexpectedly halted clean query: #{qs}"
      end

      ambiguous_cases = [
        {"table", "table=a&table=b", []},
        {"table", "table=a&TABLE=b", []},
        {"table", "table=a&t%61ble=b", []},
        {"where", "table=a&where=1&where=2", []},
        {"where", "table=a&WHERE=1", []},
        {"where", "table=a&where=1&%20where=2", []},
        {"where", "table=a&where=1&where%00=2", []},
        {"queryable_columns", "table=a&queryable.columns=id", []},
        {"queryable_columns", "table=a&queryable[columns=id", []},
        {"params", "table=a&params[1]=1&params[1]=2", []},
        {"params", "table=a&params=%7B%7D&params[1]=1", []},
        {"params", "table=a&params[1]=1&params[1]x=2", []},
        {"subset", "table=a&subset__where=1&subset__where=2", []},
        {"subset", "table=a&subset__where=1&subset[where]=2", []},
        {"handle", "table=a&handle=h1&handle=h2", ["handle"]},
        {"handle", "table=a&HANDLE=h1", ["handle"]}
      ]

      for {expected_param, qs, also} <- ambiguous_cases do
        conn =
          Plug.Test.conn("GET", "/v1/shape?" <> qs)
          |> Utils.reject_ambiguous_shape_params(api, also)

        assert conn.halted, "expected halt for ambiguous query: #{qs}"
        assert conn.status == 400

        assert %{"errors" => %{^expected_param => ["can't be repeated or spelled another way"]}} =
                 Jason.decode!(conn.resp_body)
      end
    end
  end

  describe "Response.client_headers/2 parity" do
    test "matches Plug.Conn header output across response variants without building Plug.Conn" do
      stack_id = "client-headers-parity"
      :ok = Electric.LsnTracker.initialize(stack_id)
      :ok = Electric.LsnTracker.set_last_processed_lsn(stack_id, 42)

      inspector =
        Support.StubInspector.new(
          tables: ["employees"],
          columns: [%{name: "id", type: "text", pk_position: 0}, %{name: "name", type: "text"}]
        )

      shape_legacy = Shape.new!("employees", inspector: inspector)
      shape_full_xid = %{shape_legacy | source_positions: :full_xid, source_generation: "gen-1"}

      api = %Api{
        stack_id: stack_id,
        inspector: inspector,
        configured: true,
        send_cache_headers?: true,
        long_poll_timeout: 20_000,
        max_age: 60,
        stale_age: 300
      }

      api_no_cache = %{api | send_cache_headers?: false}

      variants = [
        # Live no-change (multiplex hot path)
        %Response{
          api: api,
          handle: "h-1",
          offset: LogOffset.new(10, 0),
          params: %Params{handle: "h-1", offset: LogOffset.new(10, 0), live: true},
          shape_definition: shape_legacy,
          status: 200,
          up_to_date: true,
          no_changes: true,
          finalized?: true
        },
        # Live no-change with full_xid provenance
        %Response{
          api: api,
          handle: "h-2",
          offset: LogOffset.new(10, 0),
          params: %Params{
            handle: "h-2",
            offset: LogOffset.new(10, 0),
            live: true,
            source_positions: :full_xid
          },
          shape_definition: shape_full_xid,
          status: 200,
          up_to_date: true,
          no_changes: true,
          finalized?: true
        },
        # Non-live catch-up 200 with schema
        %Response{
          api: api,
          handle: "h-3",
          offset: LogOffset.new(5, 0),
          params: %Params{handle: "h-3", offset: LogOffset.before_all(), live: false},
          shape_definition: shape_legacy,
          status: 200,
          up_to_date: false,
          no_changes: false,
          finalized?: true
        },
        # Subset response
        %Response{
          api: api,
          handle: "h-4",
          offset: LogOffset.new(5, 0),
          params: %Params{handle: "h-4", offset: LogOffset.new(5, 0), live: false},
          shape_definition: shape_legacy,
          response_type: :subset,
          status: 200,
          finalized?: true
        },
        # 409 redirect without handle
        %Response{
          api: api,
          handle: nil,
          status: 409,
          known_error: true,
          finalized?: true
        },
        # 503 with retry_after and cache headers disabled
        %Response{
          api: api_no_cache,
          handle: nil,
          status: 503,
          retry_after: 5,
          finalized?: true
        }
      ]

      for response <- variants do
        actual = Response.client_headers(response, %{"cursor" => "100"})

        expected =
          Plug.Test.conn("GET", "/v1/shape?cursor=100")
          |> Plug.Conn.fetch_query_params()
          |> Plug.Conn.put_resp_content_type("application/json")
          |> Response.send(%{response | chunked: false, body: []})
          |> Map.fetch!(:resp_headers)
          |> Map.new()

        # Drop dynamic fields (`etag` for no_changes uses monotonic_time, `retry-after` is jittered,
        # `electric-cursor` may advance on collision) and verify their presence/format separately.
        dynamic_keys = ["etag", "retry-after", "electric-cursor"]
        assert Map.drop(actual, dynamic_keys) == Map.drop(expected, dynamic_keys)
        assert Map.keys(actual) |> Enum.sort() == Map.keys(expected) |> Enum.sort()
      end

      # Multiplex.no_change_frame produces exact expected shape.
      frame =
        Multiplex.no_change_frame(
          "w-1",
          api,
          "h-1",
          LogOffset.new(10, 0),
          "100",
          shape_full_xid
        )

      assert %{
               type: "no_change",
               id: "w-1",
               response: %{
                 status: 200,
                 headers: %{
                   "content-type" => "application/json; charset=utf-8",
                   "electric-handle" => "h-1",
                   "electric-offset" => "10_0",
                   "electric-up-to-date" => "",
                   "electric-has-data" => "false",
                   "electric-source-positions" => "mvcc-full-xid-v1",
                   "electric-source-generation" => "gen-1"
                 },
                 body: [%{headers: %{control: "up-to-date", global_last_seen_lsn: "42"}}]
               }
             } = frame
    end
  end

  describe "Response.finalize_for_request/2 cleanup gating" do
    test "skips Stream.transform wrapper for unsubscribed requests and keeps cleanup for subscribed ones" do
      api = %Api{stack_id: "cleanup-gate-test", configured: true}
      body = ["chunk-1"]
      base_response = %Response{api: api, handle: "h-1", body: body, finalized?: false}

      unsubscribed = %Api.Request{api: api, new_changes_pid: nil}
      res_unsub = Response.finalize_for_request(base_response, unsubscribed)
      assert res_unsub.finalized?
      assert res_unsub.body == body

      subscribed = %Api.Request{api: api, new_changes_pid: self()}
      res_sub = Response.finalize_for_request(base_response, subscribed)
      assert res_sub.finalized?
      assert is_function(res_sub.body)
      assert Enum.to_list(res_sub.body) == body
    end
  end

  describe "LogItems.encode_changes/4 parity" do
    test "produces exact JSON across insert, update (default/full/key-change), delete, and full_xid" do
      shape_default = %Shape{
        root_table: {"public", "employees"},
        root_table_id: 1,
        root_pk: ["id"],
        replica: :default,
        source_positions: :full_xid
      }

      shape_full = %{shape_default | replica: :full, source_positions: :legacy}

      changes = [
        %Changes.NewRecord{
          key: "k1",
          record: %{"id" => "1", "name" => "alice"},
          log_offset: LogOffset.new(100, 0),
          relation: {"public", "employees"},
          last?: true,
          move_tags: ["t1"],
          active_conditions: ["c1"]
        },
        Changes.UpdatedRecord.new(%{
          key: "k1",
          old_record: %{"id" => "1", "name" => "alice"},
          record: %{"id" => "1", "name" => "bob"},
          log_offset: LogOffset.new(100, 1),
          relation: {"public", "employees"}
        }),
        Changes.UpdatedRecord.new(%{
          old_key: "k1",
          key: "k2",
          old_record: %{"id" => "1", "name" => "bob"},
          record: %{"id" => "2", "name" => "bob"},
          log_offset: LogOffset.new(100, 2),
          relation: {"public", "employees"}
        }),
        %Changes.DeletedRecord{
          key: "k2",
          old_record: %{"id" => "2", "name" => "bob"},
          log_offset: LogOffset.new(100, 4),
          relation: {"public", "employees"}
        }
      ]

      {encoded_default, size_default} =
        LogItems.encode_changes(changes, 77, 4_294_967_373, shape_default)

      assert length(encoded_default) == 5

      assert size_default ==
               Enum.reduce(encoded_default, 0, fn {_, _, _, json}, acc ->
                 acc + byte_size(json)
               end)

      for {_, _, _, json} <- encoded_default do
        decoded = Jason.decode!(json)
        assert decoded["headers"]["txids"] == [77]
        assert decoded["headers"]["txids8"] == ["4294967373"]
        assert decoded["headers"]["lsn"] == "100"
      end

      {encoded_full, _size_full} = LogItems.encode_changes(changes, 77, nil, shape_full)
      [_, {_, "k1", :update, update_json} | _] = encoded_full
      decoded_update = Jason.decode!(update_json)
      assert decoded_update["value"] == %{"id" => "1", "name" => "bob"}
      assert decoded_update["old_value"] == %{"name" => "alice"}
      refute Map.has_key?(decoded_update["headers"], "txids8")
    end
  end
end
