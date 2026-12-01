defmodule Support.DbSetup do
  import ExUnit.Callbacks

  @postgrex_start_opts [
    backoff_type: :stop,
    max_restarts: 0,
    pool_size: 1,
    types: PgInterop.Postgrex.Types
  ]

  @database_ddl_timeout 45_000
  @drop_database_attempts 100

  @doc """
  Run `fun` on a connection carrying the settings Electric pins before it reads anything.

  Every differential test against Postgres needs them: the answers Electric is compared to are only
  valid under these pinned session settings, and a value read under any other is text the
  replication stream never produces.
  """
  def in_pinned_session(pool, fun) do
    Postgrex.transaction(pool, fn conn ->
      Enum.each(Electric.Postgres.display_settings(), fn setting ->
        Postgrex.query!(conn, String.replace_prefix(setting, "SET ", "SET LOCAL "), [])
      end)

      fun.(conn)
    end)
  end

  @doc """
  Run a query expected to answer exactly one row of one column, and return that value.
  """
  def scalar(conn, sql, params) do
    %Postgrex.Result{rows: [[value]]} = Postgrex.query!(conn, sql, params)
    value
  end

  def with_unique_db(ctx) do
    replication_config = Application.fetch_env!(:electric, :replication_connection_opts)
    query_config = Application.fetch_env!(:electric, :query_connection_opts)
    {:ok, utility_pool} = start_utility_pool(replication_config)
    Process.unlink(utility_pool)

    full_db_name = to_string(ctx.test)

    db_name_hash = small_hash(full_db_name)

    # Truncate the database name to 63 characters, use hash to guarantee uniqueness
    db_name = "#{db_name_hash} ~ #{String.slice(full_db_name, 0..50)}"

    escaped_db_name = :binary.replace(db_name, ~s'"', ~s'""', [:global])

    # Drop each per-test database and its replication slots as soon as the test
    # finishes instead of waiting for after_suite. Registered before
    # start_db_pool!/1 so ExUnit's LIFO on_exit order stops test pools and
    # supervised stacks first.
    on_exit(fn ->
      try do
        cleanup_unique_db(utility_pool, replication_config, db_name, escaped_db_name)
      after
        if Process.alive?(utility_pool) do
          Process.link(utility_pool)
          GenServer.stop(utility_pool)
        end
      end
    end)

    %Postgrex.Result{rows: [[exists]]} =
      Postgrex.query!(
        utility_pool,
        "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)",
        [db_name]
      )

    if exists do
      drop_database(utility_pool, db_name, escaped_db_name)
    end

    # CREATE DATABASE copies the template and DROP DATABASE removes the files: on a busy runner,
    # with every async test doing the same, either can take longer than a query's default 15 s.
    Postgrex.query!(utility_pool, "CREATE DATABASE \"#{escaped_db_name}\"", [],
      timeout: @database_ddl_timeout
    )

    Enum.each(database_settings(ctx), fn setting ->
      Postgrex.query!(utility_pool, "ALTER DATABASE \"#{escaped_db_name}\" SET #{setting}", [])
    end)

    updated_replication_config =
      replication_config
      |> Keyword.put(:database, db_name)
      |> Keyword.merge(List.wrap(ctx[:connection_opt_overrides]))

    updated_query_config =
      query_config
      |> Keyword.put(:database, db_name)
      |> Keyword.merge(List.wrap(ctx[:connection_opt_overrides]))

    pool = start_db_pool!(updated_replication_config)

    {:ok,
     %{
       utility_pool: utility_pool,
       db_config: updated_replication_config,
       pooled_db_config: updated_query_config,
       pool: pool,
       db_conn: pool,
       escaped_db_name: escaped_db_name
     }}
  end

  defp cleanup_unique_db(utility_pool, replication_config, db_name, escaped_db_name) do
    if Process.alive?(utility_pool) do
      drop_database(utility_pool, db_name, escaped_db_name)
    else
      {:ok, fresh_pool} = start_utility_pool(replication_config)

      try do
        drop_database(fresh_pool, db_name, escaped_db_name)
      after
        GenServer.stop(fresh_pool)
      end
    end
  end

  defp drop_database(pool, db_name, escaped_db_name) do
    # Make multiple 100ms-spaced attempts to drop slots and the DB because walsender
    # backends can take a moment to exit after a test stops its replication client.
    result =
      Enum.reduce_while(1..@drop_database_attempts, :ok, fn _attempt, _acc ->
        terminate_database_backends(pool, db_name)

        with :ok <- drop_database_slots(pool, db_name),
             :ok <- do_drop_database(pool, escaped_db_name) do
          {:halt, :ok}
        else
          {:retry, reason} ->
            Process.sleep(100)
            {:cont, {:error, reason}}
        end
      end)

    case result do
      :ok ->
        :ok

      {:error, reason} ->
        raise "Failed to drop test database #{inspect(db_name)} after #{@drop_database_attempts} attempts: #{inspect(reason)}"
    end
  end

  defp terminate_database_backends(pool, db_name) do
    Postgrex.query!(
      pool,
      """
      SELECT pg_terminate_backend(pid)
      FROM (
        SELECT pid FROM pg_stat_activity
        WHERE datname = $1 AND pid <> pg_backend_pid()
        UNION
        SELECT active_pid AS pid FROM pg_replication_slots
        WHERE database = $1 AND active_pid IS NOT NULL AND active_pid <> pg_backend_pid()
      ) AS pids
      """,
      [db_name]
    )
  end

  defp drop_database_slots(pool, db_name) do
    %Postgrex.Result{rows: slot_rows} =
      Postgrex.query!(
        pool,
        "SELECT slot_name FROM pg_replication_slots WHERE database = $1",
        [db_name]
      )

    Enum.reduce_while(slot_rows, :ok, fn [slot_name], :ok ->
      case Postgrex.query(pool, "SELECT pg_drop_replication_slot($1)", [slot_name]) do
        {:ok, _} ->
          {:cont, :ok}

        {:error, %{postgres: %{code: :undefined_object}}} ->
          {:cont, :ok}

        {:error, %{postgres: %{code: :object_in_use}} = err} ->
          {:halt, {:retry, err}}

        {:error, err} ->
          raise err
      end
    end)
  end

  defp do_drop_database(pool, escaped_db_name) do
    case Postgrex.query(
           pool,
           "DROP DATABASE IF EXISTS \"#{escaped_db_name}\" WITH (FORCE)",
           [],
           timeout: @database_ddl_timeout
         ) do
      {:ok, _} ->
        :ok

      {:error, %{postgres: %{code: :invalid_catalog_name}}} ->
        :ok

      {:error, %{postgres: %{code: :object_in_use}} = err} ->
        {:retry, err}

      {:error, err} ->
        raise err
    end
  end

  def with_publication_name(_ctx), do: %{publication_name: "pub_manual_publishing_test"}

  def with_publication(ctx) do
    publication_name =
      Map.get_lazy(ctx, :publication_name, fn ->
        "electric_test_publication_#{small_hash(ctx.test)}"
      end)

    query = "CREATE PUBLICATION \"#{publication_name}\""
    supported_features = Support.TestUtils.fetch_supported_features(ctx.pool)

    query =
      if supported_features.supports_generated_column_replication,
        do: "#{query} WITH (publish_generated_columns = stored)",
        else: query

    Postgrex.query!(ctx.pool, query, [])

    %{publication_name: publication_name}
  end

  @doc """
  Creates a database that is shared between all tests in the module
  """
  def with_shared_db(ctx) do
    replication_config = Application.fetch_env!(:electric, :replication_connection_opts)
    {:ok, utility_pool} = start_utility_pool(replication_config)
    Process.unlink(utility_pool)

    on_exit(fn ->
      Process.link(utility_pool)
      GenServer.stop(utility_pool)
    end)

    full_db_name = inspect(ctx.module)
    db_name_hash = small_hash(full_db_name)

    # Truncate the database name to 63 characters, use hash to guarantee uniqueness
    db_name = "#{db_name_hash} ~ #{String.slice(full_db_name, 0..50)}"
    escaped_db_name = :binary.replace(db_name, ~s'"', ~s'""', [:global])

    %Postgrex.Result{rows: [[exists]]} =
      Postgrex.query!(
        utility_pool,
        "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)",
        [db_name]
      )

    if not exists do
      Postgrex.query!(utility_pool, "CREATE DATABASE \"#{escaped_db_name}\"", [],
        timeout: @database_ddl_timeout
      )

      Enum.each(database_settings(ctx), fn setting ->
        Postgrex.query!(utility_pool, "ALTER DATABASE \"#{escaped_db_name}\" SET #{setting}", [])
      end)

      ExUnit.after_suite(fn _ ->
        {:ok, utility_pool} = start_utility_pool(replication_config)
        drop_database(utility_pool, db_name, escaped_db_name)
        GenServer.stop(utility_pool)
      end)
    end

    config =
      replication_config
      |> Keyword.put(:database, db_name)
      |> Keyword.merge(List.wrap(ctx[:connection_opt_overrides]))

    pool = start_db_pool!(config)

    {:ok, %{pool: pool, db_config: config, db_conn: pool}}
  end

  def in_transaction(%{pool: pool}) do
    parent = self()

    {:ok, task} =
      Task.start(fn ->
        try do
          Postgrex.transaction(
            pool,
            fn conn ->
              send(parent, {:conn_handover, conn})

              exit_parent =
                receive do
                  {:done, exit_parent} -> exit_parent
                end

              Postgrex.rollback(conn, {:complete, exit_parent})
            end,
            timeout: :infinity
          )
          |> case do
            {:error, {:complete, target}} ->
              send(target, :transaction_complete)

            {:error, _} ->
              receive do
                {:done, target} -> send(target, :transaction_complete)
              end
          end
        rescue
          _ in Postgrex.Error ->
            receive do
              {:done, target} -> send(target, :transaction_complete)
            end
        end
      end)

    conn =
      receive do
        {:conn_handover, conn} -> conn
      end

    on_exit(fn ->
      send(task, {:done, self()})

      receive do
        :transaction_complete -> :ok
      after
        5000 -> :ok
      end
    end)

    {:ok, %{db_conn: conn}}
  end

  defp database_settings(%{database_settings: settings}), do: settings
  defp database_settings(_), do: []

  defp small_hash(value),
    do:
      to_string(value)
      |> :erlang.phash2(64 ** 5)
      |> :binary.encode_unsigned()
      |> Base.encode64()
      |> String.replace_trailing("==", "")

  defp start_db_pool!(connection_opts) do
    start_opts =
      Keyword.merge(@postgrex_start_opts, Electric.Utils.deobfuscate_password(connection_opts))

    start_link_supervised!({Postgrex, start_opts})
  end

  defp start_utility_pool(connection_opts) do
    start_opts =
      Keyword.merge(@postgrex_start_opts, Electric.Utils.deobfuscate_password(connection_opts))

    Postgrex.start_link(start_opts)
  end
end
