defmodule Electric.DbSetupTest do
  use ExUnit.Case, async: true

  alias Support.DbSetup

  defp assert_cleaned_up_after_exit do
    {:ok, state} = Agent.start(fn -> {nil, []} end)

    replication_config = Application.fetch_env!(:electric, :replication_connection_opts)

    check_opts =
      Keyword.merge(
        [
          backoff_type: :stop,
          max_restarts: 0,
          pool_size: 1,
          types: PgInterop.Postgrex.Types
        ],
        Electric.Utils.deobfuscate_password(replication_config)
      )

    on_exit(fn ->
      {db_name, extra_pids} = Agent.get(state, & &1)
      Agent.stop(state)

      {:ok, check_pool} = Postgrex.start_link(check_opts)

      try do
        assert %Postgrex.Result{rows: [[false]]} =
                 Postgrex.query!(
                   check_pool,
                   "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)",
                   [db_name]
                 )

        assert %Postgrex.Result{rows: []} =
                 Postgrex.query!(
                   check_pool,
                   "SELECT slot_name FROM pg_replication_slots WHERE database = $1",
                   [db_name]
                 )
      after
        GenServer.stop(check_pool)

        Enum.each(extra_pids, fn pid ->
          if Process.alive?(pid), do: Process.exit(pid, :kill)
        end)
      end
    end)

    state
  end

  test "with_unique_db drops the database on exit even with an idle connection", ctx do
    state = assert_cleaned_up_after_exit()
    {:ok, db_ctx} = DbSetup.with_unique_db(ctx)
    db_name = db_ctx.db_config[:database]

    {:ok, idle_conn} =
      Postgrex.start_link(
        Keyword.merge(
          [
            backoff_type: :stop,
            max_restarts: 0,
            pool_size: 1,
            types: PgInterop.Postgrex.Types
          ],
          Electric.Utils.deobfuscate_password(db_ctx.db_config)
        )
      )

    Process.unlink(idle_conn)

    Agent.update(state, fn _ -> {db_name, [idle_conn]} end)

    assert %Postgrex.Result{rows: [[1]]} = Postgrex.query!(idle_conn, "SELECT 1", [])
  end

  test "with_unique_db drops persistent replication slots and the database on exit", ctx do
    state = assert_cleaned_up_after_exit()
    {:ok, db_ctx} = DbSetup.with_unique_db(ctx)
    db_name = db_ctx.db_config[:database]
    Agent.update(state, fn _ -> {db_name, []} end)

    slot_name = "electric_db_setup_test_#{:erlang.phash2(db_name)}"

    Postgrex.query!(
      db_ctx.db_conn,
      "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false)",
      [slot_name]
    )

    assert %Postgrex.Result{rows: [[^slot_name]]} =
             Postgrex.query!(
               db_ctx.db_conn,
               "SELECT slot_name FROM pg_replication_slots WHERE slot_name = $1",
               [slot_name]
             )
  end

  test ~s(drops "quoted" unique db and its slot on exit),
       ctx do
    state = assert_cleaned_up_after_exit()
    {:ok, db_ctx} = DbSetup.with_unique_db(ctx)
    db_name = db_ctx.db_config[:database]
    assert String.contains?(db_name, ~s("))
    Agent.update(state, fn _ -> {db_name, []} end)

    slot_name = "electric_db_setup_quoted_#{:erlang.phash2(db_name)}"

    Postgrex.query!(
      db_ctx.db_conn,
      "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false)",
      [slot_name]
    )

    assert %Postgrex.Result{rows: [[^slot_name]]} =
             Postgrex.query!(
               db_ctx.db_conn,
               "SELECT slot_name FROM pg_replication_slots WHERE slot_name = $1",
               [slot_name]
             )
  end
end
