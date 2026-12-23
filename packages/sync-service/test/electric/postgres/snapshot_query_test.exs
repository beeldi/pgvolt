defmodule Electric.Postgres.SnapshotQueryTest do
  use ExUnit.Case, async: true
  use Repatch.ExUnit

  import Support.DbSetup

  alias Electric.Postgres.SnapshotQuery
  alias Electric.Shapes.Shape

  # Settings that differ from every display setting Electric relies on, so the snapshot query
  # has to override each of them.
  @moduletag database_settings: [
               "bytea_output = 'escape'",
               "DateStyle = 'SQL, MDY'",
               "TimeZone = 'America/New_York'",
               "extra_float_digits = 0",
               "IntervalStyle = 'postgres'"
             ]

  setup :with_unique_db

  @shape %Shape{root_table: {"public", "items"}, root_table_id: 1}

  test "runs the query with Electric's display settings and reports the snapshot", ctx do
    test_pid = self()

    result =
      SnapshotQuery.execute_for_shape(ctx.pool, "handle", @shape,
        stack_id: "stack",
        snapshot_info_fn: fn handle, pg_snapshot, lsn ->
          send(test_pid, {:snapshot_info, handle, pg_snapshot, lsn})
        end,
        query_fn: fn conn, _pg_snapshot, _lsn ->
          for setting <-
                ~w(bytea_output DateStyle TimeZone extra_float_digits IntervalStyle transaction_isolation transaction_read_only) do
            %{rows: [[value]]} = Postgrex.query!(conn, "SHOW #{setting}", [])
            {setting, value}
          end
        end
      )

    assert {:ok,
            [
              {"bytea_output", "hex"},
              {"DateStyle", "ISO, DMY"},
              {"TimeZone", "UTC"},
              {"extra_float_digits", "1"},
              {"IntervalStyle", "iso_8601"},
              {"transaction_isolation", "repeatable read"},
              {"transaction_read_only", "on"}
            ]} = result

    assert_received {:snapshot_info, "handle", {xmin, xmax, xip_list}, lsn}
    assert is_integer(xmin) and is_integer(xmax) and is_list(xip_list)
    assert is_integer(lsn) or is_struct(lsn)
  end

  test "sets up the snapshot in two statements before the query without a separate BEGIN", ctx do
    test_pid = self()

    Repatch.patch(Postgrex, :transaction, fn _conn, _fun, _opts ->
      send(test_pid, :separate_transaction)
      flunk("expected SnapshotQuery to combine BEGIN with isolation/read-only")
    end)

    Repatch.patch(Postgrex, :query!, fn conn, statement, params ->
      send(test_pid, {:statement, statement})
      Repatch.real(Postgrex.query!(conn, statement, params))
    end)

    Repatch.patch(Postgrex, :query!, fn conn, statement, params, opts ->
      send(test_pid, {:statement, statement})
      Repatch.real(Postgrex.query!(conn, statement, params, opts))
    end)

    {:ok, :done} =
      SnapshotQuery.execute_for_shape(ctx.pool, "handle", @shape,
        stack_id: "stack",
        snapshot_info_fn: fn _, _, _ -> :ok end,
        query_fn: fn _conn, _pg_snapshot, _lsn -> :done end
      )

    refute_received :separate_transaction
    assert_received {:statement, "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"}
    assert_received {:statement, "SELECT pg_current_snapshot(), pg_current_wal_lsn(), " <> _}
    assert_received {:statement, "COMMIT"}
    refute_received {:statement, _}
  end

  describe "execute_for_subset/4 streaming" do
    setup ctx do
      Postgrex.query!(
        ctx.pool,
        "CREATE TABLE items (id INT PRIMARY KEY, value TEXT NOT NULL)",
        []
      )

      Postgrex.query!(
        ctx.pool,
        "INSERT INTO items (id, value) SELECT g, 'val-' || g FROM generate_series(1, 600) AS g",
        []
      )

      stack_id = "subset-stream-test-#{System.unique_integer([:positive])}"

      Repatch.patch(Electric.Connection.Manager, :pool_name, [mode: :shared], fn ^stack_id,
                                                                                 :snapshot ->
        ctx.pool
      end)

      shape = %Shape{
        root_table: {"public", "items"},
        root_table_id: 1,
        root_pk: ["id"],
        selected_columns: ["id", "value"],
        explicitly_selected_columns: ["id", "value"]
      }

      subset = %Shape.Subset{where: nil, order_by: "id ASC", limit: nil, offset: nil}

      %{stack_id: stack_id, shape: shape, subset: subset}
    end

    test "streams subset rows lazily without materializing a list and releases connection on early halt",
         %{stack_id: stack_id, shape: shape, subset: subset, pool: pool} do
      assert {:ok, {metadata, data_stream}} =
               SnapshotQuery.execute_for_subset("handle-1", shape, subset, %{stack_id: stack_id})

      assert is_map(metadata)
      refute is_list(data_stream)

      # Early halt after reading 5 rows must promptly close the cursor and return the DB connection.
      first_five = Enum.take(data_stream, 5)
      assert length(first_five) == 5

      # Verify DB pool is healthy and immediately usable right after early halt.
      assert %{rows: [[600]]} = Postgrex.query!(pool, "SELECT count(*) FROM items", [])

      # Full enumeration across multiple 500-row cursor batches yields all 600 rows in order.
      assert {:ok, {_metadata2, full_stream}} =
               SnapshotQuery.execute_for_subset("handle-1", shape, subset, %{stack_id: stack_id})

      rows = Enum.to_list(full_stream)
      assert length(rows) == 600

      assert [%{"value" => %{"id" => "1"}} | _] =
               Enum.map(rows, fn [json] -> Jason.decode!(json) end)

      assert %{"value" => %{"id" => "600"}} = rows |> List.last() |> hd() |> Jason.decode!()
    end

    test "a reader that stops past the hold time no longer holds the connection", %{
      stack_id: stack_id,
      shape: shape,
      subset: subset,
      pool: pool,
      utility_pool: utility_pool,
      db_config: db_config
    } do
      api = %Electric.Shapes.Api{stack_id: stack_id, subset_stream_hold_ms: 50}

      assert {:ok, {_metadata, data_stream}} =
               SnapshotQuery.execute_for_subset("handle-1", shape, subset, api)

      assert Support.TestUtils.wait_until(fn ->
               open_transactions(utility_pool, db_config) == 0
             end)

      assert %{rows: [[600]]} = Postgrex.query!(pool, "SELECT count(*) FROM items", [])

      ids =
        data_stream
        |> Enum.map(fn [json] -> Jason.decode!(json)["value"]["id"] end)

      assert ids == Enum.map(1..600, &Integer.to_string/1)

      assert {:ok, {_metadata, halted_stream}} =
               SnapshotQuery.execute_for_subset("handle-1", shape, subset, api)

      assert Support.TestUtils.wait_until(fn ->
               open_transactions(utility_pool, db_config) == 0
             end)

      assert length(Enum.take(halted_stream, 550)) == 550
      assert %{rows: [[600]]} = Postgrex.query!(pool, "SELECT count(*) FROM items", [])
    end

    test "the longest hold time keeps the transaction open until the reader is done", %{
      stack_id: stack_id,
      shape: shape,
      subset: subset,
      utility_pool: utility_pool,
      db_config: db_config
    } do
      api = %Electric.Shapes.Api{stack_id: stack_id, subset_stream_hold_ms: 4_294_967_295}

      assert {:ok, {_metadata, data_stream}} =
               SnapshotQuery.execute_for_subset("handle-1", shape, subset, api)

      assert open_transactions(utility_pool, db_config) == 1

      ids = Enum.map(data_stream, fn [json] -> Jason.decode!(json)["value"]["id"] end)

      assert ids == Enum.map(1..600, &Integer.to_string/1)

      assert Support.TestUtils.wait_until(fn ->
               open_transactions(utility_pool, db_config) == 0
             end)
    end

    test "still enforces subset_max_rows probe_limit before returning ok", %{
      stack_id: stack_id,
      shape: shape,
      subset: subset
    } do
      assert {:error, {:limit, [msg]}} =
               SnapshotQuery.execute_for_subset("handle-1", shape, subset, %{
                 stack_id: stack_id,
                 subset_max_rows: 10
               })

      assert msg =~ "subset exceeds 10 rows"

      limited = %{subset | limit: 10}

      assert {:ok, {_meta, stream}} =
               SnapshotQuery.execute_for_subset("handle-1", shape, limited, %{
                 stack_id: stack_id,
                 subset_max_rows: 10
               })

      refute is_list(stream)
      assert length(Enum.to_list(stream)) == 10
    end
  end

  test "rolls back and leaves the pooled connection reusable when query_fn raises", ctx do
    assert_raise RuntimeError, "snapshot query failed", fn ->
      SnapshotQuery.execute_for_shape(ctx.pool, "handle", @shape,
        stack_id: "stack",
        snapshot_info_fn: fn _, _, _ -> :ok end,
        query_fn: fn conn, _pg_snapshot, _lsn ->
          # Trigger an aborted transaction on Postgres before raising so ROLLBACK is required
          # to bring the connection back to :idle under transactions: :strict.
          assert {:error, _} = Postgrex.query(conn, "SELECT 1 / 0", [])
          raise "snapshot query failed"
        end
      )
    end

    # The pool has size 1; succeeding immediately proves the connection rolled back to :idle.
    assert {:ok, :recovered} =
             SnapshotQuery.execute_for_shape(ctx.pool, "handle", @shape,
               stack_id: "stack",
               snapshot_info_fn: fn _, _, _ -> :ok end,
               query_fn: fn conn, _pg_snapshot, _lsn ->
                 %{rows: [[1]]} = Postgrex.query!(conn, "SELECT 1", [])
                 :recovered
               end
             )
  end

  # A connection closed under the query ran the whole transaction again: the caller was handed a
  # second snapshot after it had published the first, and the rows read under it, again.
  test "does not run the callbacks again when the connection closes after they ran", ctx do
    test_pid = self()

    assert_raise DBConnection.ConnectionError, "tcp recv: closed", fn ->
      SnapshotQuery.execute_for_shape(ctx.pool, "handle", @shape,
        stack_id: "stack",
        snapshot_info_fn: fn _, _, _ -> send(test_pid, :snapshot_info) end,
        query_fn: fn _conn, _pg_snapshot, _lsn ->
          send(test_pid, :query)
          raise DBConnection.ConnectionError, message: "tcp recv: closed", reason: :closed
        end
      )
    end

    assert_received :snapshot_info
    assert_received :query
    refute_received :snapshot_info
    refute_received :query
  end

  for setup_statement <- ["BEGIN", "SELECT pg_current_snapshot()"] do
    test "runs the transaction again when the connection closes on #{setup_statement}", ctx do
      test_pid = self()

      close_once = fn statement ->
        send(test_pid, {:statement, statement})

        if String.starts_with?(statement, unquote(setup_statement)) and
             not Process.get(:closed_once?, false) do
          Process.put(:closed_once?, true)
          raise DBConnection.ConnectionError, message: "tcp send: closed", reason: :closed
        end
      end

      Repatch.patch(Postgrex, :query!, fn conn, statement, params ->
        close_once.(statement)
        Repatch.real(Postgrex.query!(conn, statement, params))
      end)

      Repatch.patch(Postgrex, :query!, fn conn, statement, params, opts ->
        close_once.(statement)
        Repatch.real(Postgrex.query!(conn, statement, params, opts))
      end)

      assert {:ok, :done} =
               SnapshotQuery.execute_for_shape(ctx.pool, "handle", @shape,
                 stack_id: "stack",
                 snapshot_info_fn: fn _, _, _ -> send(test_pid, :snapshot_info) end,
                 query_fn: fn _conn, _pg_snapshot, _lsn ->
                   send(test_pid, :query)
                   :done
                 end
               )

      assert_received {:statement, "BEGIN" <> _}
      assert_received {:statement, "BEGIN" <> _}
      assert_received :snapshot_info
      assert_received :query
      refute_received :snapshot_info
      refute_received :query
    end
  end

  defp open_transactions(utility_pool, db_config) do
    %{rows: [[count]]} =
      Postgrex.query!(
        utility_pool,
        "SELECT count(*)::int FROM pg_stat_activity WHERE datname = $1 AND xact_start IS NOT NULL",
        [Keyword.fetch!(db_config, :database)]
      )

    count
  end
end
