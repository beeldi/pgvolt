defmodule Electric.Postgres.Inspector.EtsInspector do
  @moduledoc """
  This serves as a write-through cache for caching the namespace and tablename as they occur in PG.

  Note that if users create shapes for the same table but spelled differently,
  e.g. `~s|public.users|`, `~s|users|`, `~s|Users|`, and `~s|USERS|`
  then there will be 4 entries in the cache each of which maps to `{~s|public|, ~s|users|}`.
  If they create a shape for a different table `~s|"Users"|`, then there will be another entry
  in ETS for `~s|"Users"|` that maps to `{~s|public|, ~s|"Users"|}`.
  """
  use GenServer

  import Electric, only: :macros
  require Logger

  alias Electric.Postgres.Inspector
  alias Electric.PersistentKV
  alias Electric.Postgres.Inspector.DirectInspector

  @behaviour Electric.Postgres.Inspector

  ## Public API
  def name(stack_ref) do
    Electric.ProcessRegistry.name(stack_ref, __MODULE__)
  end

  def start_link(opts) do
    {:ok, pid} =
      GenServer.start_link(
        __MODULE__,
        Map.new(opts)
        |> Map.put_new(:pg_inspector_table, inspector_table(opts)),
        name: name(opts)
      )

    {:ok, pid}
  end

  ## Inspector API

  @impl Inspector
  @spec load_relation_oid(Electric.relation(), opts :: term()) ::
          {:ok, Electric.oid_relation()} | :table_not_found | {:error, term()}
  def load_relation_oid(relation, opts) when is_relation(relation) do
    with :not_in_cache <- fetch_normalized_relation_from_ets(relation, opts) do
      GenServer.call(opts[:server], {:load_relation_oid, relation, asked_at()}, :infinity)
    end
  end

  @impl Inspector
  @spec load_relation_info(Electric.relation_id(), opts :: term()) ::
          {:ok, Inspector.relation_info()} | :table_not_found | {:error, term()}
  def load_relation_info(oid, opts) when is_relation_id(oid) do
    with :not_in_cache <- fetch_relation_info_from_ets(oid, opts) do
      GenServer.call(opts[:server], {:load_relation_info, oid, asked_at()}, :infinity)
    end
  end

  @impl Inspector
  @spec load_column_info(Electric.relation_id(), opts :: term()) ::
          {:ok, [Inspector.column_info()]} | :table_not_found | {:error, term()}
  def load_column_info(oid, opts) when is_relation_id(oid) do
    with :not_in_cache <- fetch_column_info_from_ets(oid, opts) do
      GenServer.call(opts[:server], {:load_column_info, oid, asked_at()}, :infinity)
    end
  end

  @impl Inspector
  @spec load_supported_features(opts :: term()) ::
          {:ok, Map.t()} | {:error, String.t() | :connection_not_available}
  def load_supported_features(opts) do
    with :not_in_cache <- fetch_supported_features_from_ets(opts) do
      GenServer.call(opts[:server], {:load_supported_features, asked_at()}, :infinity)
    end
  end

  @impl Inspector
  @spec clean(Electric.relation_id(), opts :: term()) :: :ok
  def clean(relation_id, opts) when is_relation_id(relation_id) do
    GenServer.call(opts[:server], {:clean, relation_id}, :infinity)
  end

  @impl Inspector
  @spec list_relations_with_stale_cache(opts :: term()) ::
          {:ok, [Electric.relation_id()]} | {:error, term()}
  def list_relations_with_stale_cache(opts) do
    GenServer.call(opts[:server], :list_relations_with_stale_cache, :infinity)
  end

  @impl Inspector
  @spec reset(opts :: term()) :: :ok | {:error, term()}
  def reset(opts) do
    GenServer.call(opts[:server], :reset, :infinity)
  end

  # A lookup that caches nothing (a missing table, a database error) would otherwise be repeated
  # by every request queued behind it. An answer fetched after a request asked is as fresh as
  # asking again, so that request gets it instead.
  defp asked_at, do: System.monotonic_time()

  ## Internal API

  @impl GenServer
  def init(opts) do
    # Trap exits such that `terminate/2` is called
    # when the parent process sends an exit signal
    Process.flag(:trap_exit, true)

    Process.set_label({:ets_inspector, opts.stack_id})
    Logger.metadata(stack_id: opts.stack_id)
    Electric.Telemetry.Sentry.set_tags_context(stack_id: opts.stack_id)

    # Name needs to be an atom but we don't want to dynamically create atoms.
    # Instead, we will use the reference to the table that is returned by `:ets.new`
    pg_inspector_table =
      :ets.new(opts.pg_inspector_table, [
        :named_table,
        :protected,
        :ordered_set,
        read_concurrency: true
      ])

    schema_cache_table =
      case schema_cache_table(opts) do
        nil ->
          nil

        cache_name ->
          table =
            :ets.new(cache_name, [
              :named_table,
              :public,
              :set,
              read_concurrency: true,
              write_concurrency: :auto
            ])

          :ets.insert(table, {:gen, 1})
          table
      end

    persistence_key = "#{opts.stack_id}:ets_inspector_state"

    state =
      %{
        stack_id: opts.stack_id,
        pg_inspector_table: pg_inspector_table,
        schema_cache_table: schema_cache_table,
        pg_pool: opts.pool,
        persistent_kv: opts.persistent_kv,
        persistence_key: persistence_key,
        # key => {started_at, result} for lookups whose result was not cached
        uncached_results: %{}
      }
      |> restore_persistent_state()

    {:ok, state}
  end

  @impl GenServer
  def handle_call({:load_relation_oid, rel, asked_at}, _from, state) do
    lookup(state, {:relation, rel}, asked_at, fn ->
      with :not_in_cache <- fetch_normalized_relation_from_ets(rel, state),
           :ok <- fill_cache(rel, state) do
        fetch_normalized_relation_from_ets(rel, state)
      end
    end)
  end

  def handle_call({:load_relation_info, oid, asked_at}, _from, state) do
    lookup(state, {:oid, oid}, asked_at, fn ->
      with :not_in_cache <- fetch_relation_info_from_ets(oid, state),
           :ok <- fill_cache(oid, state) do
        fetch_relation_info_from_ets(oid, state)
      end
    end)
  end

  def handle_call({:load_column_info, oid, asked_at}, _from, state) do
    lookup(state, {:oid, oid}, asked_at, fn ->
      with :not_in_cache <- fetch_column_info_from_ets(oid, state),
           :ok <- fill_cache(oid, state) do
        fetch_column_info_from_ets(oid, state)
      end
    end)
  end

  def handle_call({:load_supported_features, asked_at}, _from, state) do
    lookup(state, :supported_features, asked_at, fn ->
      with :not_in_cache <- fetch_supported_features_from_ets(state),
           {:ok, features} <-
             wrap_in_db_errors(fn -> DirectInspector.load_supported_features(state.pg_pool) end) do
        store_supported_features(state, features)
        persist_data(state)
        {:ok, features}
      end
    end)
  end

  def handle_call({:clean, oid}, _from, state) do
    state = delete_relation_info(state, oid)
    Electric.Shapes.Api.Params.invalidate_schema(state.stack_id)
    {:reply, :ok, state}
  end

  def handle_call(:reset, _from, state) do
    :ets.delete_all_objects(inspector_table(state))
    invalidate_all_schema_cache(state)
    Electric.Shapes.Api.Params.invalidate_schema(state.stack_id)
    # Re-persist so the cleared cache survives a restart instead of restoring stale data.
    # A write that fails is the caller's to handle: the next start would restore the old cache.
    {:reply, persist_reset(state), %{state | uncached_results: %{}}}
  end

  def handle_call(:list_relations_with_stale_cache, _from, state) do
    known_schema = known_schema(state)
    known_schema_oids = known_schema |> Enum.map(& &1.relation_id)

    {:ok, {diverged_relations, columns_with_collation}} =
      Postgrex.transaction(
        state.pg_pool,
        fn conn ->
          {:ok, found_relations} =
            DirectInspector.load_relations_by_oids(known_schema_oids, conn)

          found_relation_identities =
            MapSet.new(found_relations, fn %{relation: rel, relation_id: oid} -> {oid, rel} end)

          {present_relations, missing_relations} =
            Enum.split_with(known_schema, fn %{relation_id: oid, relation: rel} ->
              MapSet.member?(found_relation_identities, {oid, rel})
            end)

          found_relations_columns =
            present_relations
            |> Enum.map(& &1.relation_id)
            |> Electric.Postgres.Inspector.DirectInspector.load_column_info_by_oids!(conn)

          {cached_without_collation, diverged_relations} =
            present_relations
            |> Enum.filter(fn %{relation_id: oid, columns: known_columns} ->
              found_relations_columns[oid] != known_columns
            end)
            |> Enum.split_with(fn %{relation_id: oid, columns: known_columns} ->
              same_columns_but_collation?(known_columns, found_relations_columns[oid])
            end)

          {(diverged_relations ++ missing_relations)
           |> Enum.map(fn %{relation: rel, relation_id: oid} -> {oid, rel} end),
           Map.new(cached_without_collation, fn %{relation_id: oid} ->
             {oid, found_relations_columns[oid]}
           end)}
        end,
        timeout: 5_000
      )

    :ok = store_columns_with_collation(state, columns_with_collation)

    {:reply, {:ok, diverged_relations}, state}
  catch
    kind, err ->
      Logger.warning(
        "Could not load diverged relations: #{Exception.format(kind, err, __STACKTRACE__)}"
      )

      {:reply, :error, state}
  end

  # A cache persisted before the column info carried the collation has none. Read as a schema
  # change, it removed every shape on the first check after an upgrade.
  @collation_fields [
    :deterministic_collation,
    :collation_byte_order,
    :default_collation_byte_order,
    :generated_from
  ]
  defp same_columns_but_collation?(known_columns, found_columns)
       when is_list(found_columns) and length(known_columns) == length(found_columns) do
    known_columns
    |> Enum.zip(found_columns)
    |> Enum.all?(fn {known, found} ->
      missing_fields = Enum.reject(@collation_fields, &Map.has_key?(known, &1))
      Map.drop(found, missing_fields) == known
    end)
  end

  defp same_columns_but_collation?(_known_columns, _found_columns), do: false

  defp store_columns_with_collation(_state, columns) when map_size(columns) == 0, do: :ok

  defp store_columns_with_collation(state, columns) do
    table = inspector_table(state)

    Enum.each(columns, fn {oid, cols} ->
      [{key, info, _cols}] = :ets.lookup(table, oid_to_info_key(oid))
      :ets.insert(table, {key, info, cols})
      invalidate_schema_cache_for_oid(state, oid)
    end)

    Electric.Shapes.Api.Params.invalidate_schema(state.stack_id)
    persist_data(state)
  end

  # An uncached answer is kept with the time its lookup started and handed to requests that asked
  # before then. An empty mailbox means none of those are left, so the kept answers are dropped.
  # A mailbox that never empties, such as a steady stream of requests for different missing
  # tables, drops them at the cap instead: that only costs a repeat lookup.
  @max_uncached_results 1_000

  defp lookup(state, key, asked_at, load) do
    case Map.fetch(state.uncached_results, key) do
      {:ok, {started_at, result}} when started_at >= asked_at ->
        {:reply, result, forget_uncached_when_idle(state)}

      _ ->
        started_at = System.monotonic_time()
        result = load.()

        state =
          case result do
            {:ok, _} -> update_in(state.uncached_results, &Map.delete(&1, key))
            _ -> keep_uncached(state, key, {started_at, result})
          end

        {:reply, result, forget_uncached_when_idle(state)}
    end
  end

  defp keep_uncached(%{uncached_results: results} = state, key, entry)
       when map_size(results) >= @max_uncached_results,
       do: %{state | uncached_results: %{key => entry}}

  defp keep_uncached(state, key, entry), do: put_in(state.uncached_results[key], entry)

  defp forget_uncached_when_idle(%{uncached_results: results} = state)
       when map_size(results) == 0,
       do: state

  defp forget_uncached_when_idle(state) do
    case Process.info(self(), :message_queue_len) do
      {:message_queue_len, 0} -> %{state | uncached_results: %{}}
      _ -> state
    end
  end

  @impl GenServer
  def handle_info({:EXIT, _, reason}, state) do
    {:stop, reason, state}
  end

  defp fill_cache(rel_or_oid, state) when is_relation(rel_or_oid) or is_relation_id(rel_or_oid) do
    case fetch_from_db(rel_or_oid, state) do
      {:ok, {rel, cols}} ->
        state
        |> store_relation_info(rel, cols)
        |> persist_data()

      {:ok, :table_not_found} ->
        :table_not_found

      {:error, err} ->
        {:error, err}
    end
  end

  defp fetch_from_db(rel_or_oid, state)
       when is_relation(rel_or_oid) or is_relation_id(rel_or_oid) do
    wrap_in_db_errors(fn ->
      Postgrex.transaction(state.pg_pool, fn conn ->
        loader_fn =
          if is_relation(rel_or_oid),
            do: &DirectInspector.normalize_and_load_relation_info/2,
            else: &DirectInspector.load_relation_info/2

        with {:ok, rel} <- loader_fn.(rel_or_oid, conn),
             {:ok, cols} <- DirectInspector.load_column_info(rel.relation_id, conn) do
          {rel, cols}
        else
          {:error, err} -> Postgrex.rollback(conn, err)
          :table_not_found -> :table_not_found
        end
      end)
    end)
  end

  @spec wrap_in_db_errors((-> any())) :: {:error, :connection_not_available} | any()
  defp wrap_in_db_errors(func) do
    func.()
  rescue
    e in DBConnection.ConnectionError ->
      cond do
        e.message =~ "connection not available and request was dropped from queue" ->
          {:error, :connection_not_available}

        e.message =~ "the connection was closed by the pool" ->
          {:error, :connection_not_available}

        Electric.DbConnectionError.from_error(e).type != :unknown ->
          {:error, :connection_not_available}

        true ->
          reraise e, __STACKTRACE__
      end
  catch
    :exit, {_, {DBConnection.Holder, :checkout, _}} ->
      {:error, :connection_not_available}
  end

  # The filesystem backend raises when it cannot create the directory or sync it after the
  # rename. A raise ended this process, and the caller's call with it, instead of reporting the
  # failure for the caller to retry.
  defp persist_reset(state) do
    persist_data(state)
  rescue
    error in File.Error -> {:error, error}
  end

  @spec persist_data(map()) :: :ok | {:error, term()}
  defp persist_data(state) do
    inspector_data = :ets.tab2list(state.pg_inspector_table)
    PersistentKV.set(state.persistent_kv, state.persistence_key, version: 1, data: inspector_data)
  end

  @spec restore_persistent_state(map()) :: map()
  defp restore_persistent_state(state) do
    case PersistentKV.get(state.persistent_kv, state.persistence_key) do
      {:ok, [version: 1, data: data]} ->
        :ets.insert(state.pg_inspector_table, data)
        state

      {:ok, {_info, _relations}} ->
        # This is the old storage format. We had an issue which led to inconsistent state
        # exactly after this storage format was introduced. Because of that, we're dropping
        # this cache (cost here is that customers may need to manually invalidate shapes
        # after a restart if no writes occur for these shapes).
        state

      {:error, :not_found} ->
        state

      {:error, reason} ->
        # Same cost as the dropped format above: this is a cache of live Postgres, so an
        # unreadable copy is rebuilt rather than fatal.
        Logger.warning(
          "Could not read the persisted inspector cache (#{inspect(reason)}), starting empty."
        )

        state
    end
  end

  ## ETS access

  # ETS structure
  # @typep ets_value_1 :: {{:relation_to_oid, Electric.relation()}, Electric.relation_id()}
  # @typep ets_value_2 ::
  #          {{:oid_info, Electric.relation_id()}, Inspector.relation_info(),
  #           Inspector.column_info()}
  # @typep ets_value_3 :: {:supported_features, supported_features()}
  # @typep ets_value :: ets_value_1 | ets_value_2 | ets_value_3

  @doc false
  def inspector_table(%{pg_inspector_table: ets_table}), do: ets_table

  def inspector_table(opts) do
    stack_id = Access.fetch!(opts, :stack_id)
    :"EtsInspector:#{stack_id}"
  end

  @doc false
  def schema_cache_table(%{schema_cache_table: ets_table}), do: ets_table

  def schema_cache_table(opts) do
    case Access.get(opts, :stack_id) do
      nil -> nil
      stack_id -> :"EtsInspectorSchema:#{stack_id}"
    end
  end

  @max_schema_cache_entries 4_096

  @doc false
  # Lock-free read/write cache for encoded `electric-schema` JSON headers. Keyed on the
  # full projection tuple `{oid, selected_columns, locale, localized_columns, localized_backing_columns}`
  # and tagged with the table's monotonic `:gen` counter so concurrent `clean/2`, `reset/1`,
  # or column-info updates never allow an in-flight reader to populate a stale entry.
  def fetch_or_store_encoded_schema(key, opts, compute_fun) when is_function(compute_fun, 0) do
    case schema_cache_table(opts) do
      nil ->
        unwrap_encoded_schema(compute_fun.())

      cache_table ->
        case lookup_schema_cache(cache_table, key) do
          {:hit, json} ->
            json

          {:miss, gen} ->
            case compute_fun.() do
              {:cache, json} ->
                maybe_store_schema_cache(cache_table, key, gen, json)
                json

              {:nocache, json} ->
                json
            end

          :unavailable ->
            unwrap_encoded_schema(compute_fun.())
        end
    end
  end

  defp lookup_schema_cache(cache_table, key) do
    gen = :ets.lookup_element(cache_table, :gen, 2, 0)

    case :ets.lookup(cache_table, key) do
      [{_, ^gen, json}] -> {:hit, json}
      _ -> {:miss, gen}
    end
  rescue
    ArgumentError -> :unavailable
  end

  defp maybe_store_schema_cache(cache_table, key, gen, json) do
    if :ets.lookup_element(cache_table, :gen, 2, 0) == gen do
      if :ets.info(cache_table, :size) >= @max_schema_cache_entries do
        :ets.match_delete(cache_table, {{:_, :_, :_, :_, :_}, :_, :_})
      end

      :ets.insert(cache_table, {key, gen, json})
    end

    :ok
  rescue
    ArgumentError -> :ok
  end

  defp unwrap_encoded_schema({:cache, json}), do: json
  defp unwrap_encoded_schema({:nocache, json}), do: json

  defp invalidate_schema_cache_for_oid(%{schema_cache_table: nil}, _oid), do: :ok

  defp invalidate_schema_cache_for_oid(%{schema_cache_table: cache_table}, oid) do
    :ets.update_counter(cache_table, :gen, 1, {:gen, 0})
    :ets.match_delete(cache_table, {{oid, :_, :_, :_, :_}, :_, :_})
    :ok
  end

  defp invalidate_all_schema_cache(%{schema_cache_table: nil}), do: :ok

  defp invalidate_all_schema_cache(%{schema_cache_table: cache_table}) do
    :ets.update_counter(cache_table, :gen, 1, {:gen, 0})
    :ets.match_delete(cache_table, {{:_, :_, :_, :_, :_}, :_, :_})
    :ok
  end

  defp relation_to_oid_key(rel), do: {:relation_to_oid, rel}
  defp oid_to_info_key(oid), do: {:oid_info, oid}
  @supported_features_key :supported_features

  @spec store_relation_info(map(), Inspector.relation_info(), [Inspector.column_info()]) :: map()
  defp store_relation_info(state, %{relation: rel, relation_id: oid} = info, cols) do
    :ets.insert(inspector_table(state), [
      {relation_to_oid_key(rel), oid},
      {oid_to_info_key(oid), info, cols}
    ])

    invalidate_schema_cache_for_oid(state, oid)

    state
  end

  @spec store_supported_features(map(), Inspector.supported_features()) :: map()
  defp store_supported_features(state, supported_features) do
    :ets.insert(inspector_table(state), {@supported_features_key, supported_features})
    state
  end

  @spec delete_relation_info(map(), Electric.relation_id()) :: map()
  defp delete_relation_info(state, oid) when is_relation_id(oid) do
    invalidate_schema_cache_for_oid(state, oid)

    case fetch_relation_info_from_ets(oid, state) do
      :not_in_cache ->
        state

      {:ok, %{relation: rel}} ->
        :ets.select_delete(inspector_table(state), [
          {{relation_to_oid_key(rel), :_}, [], [true]},
          {{oid_to_info_key(oid), :_, :_}, [], [true]}
        ])

        state
    end
  end

  @spec fetch_normalized_relation_from_ets(Electric.relation(), opts :: term()) ::
          {:ok, Electric.oid_relation()} | :not_in_cache
  defp fetch_normalized_relation_from_ets(relation, opts) do
    key = relation_to_oid_key(relation)

    case :ets.lookup_element(inspector_table(opts), key, 2, :not_in_cache) do
      :not_in_cache -> :not_in_cache
      oid -> {:ok, {oid, relation}}
    end
  rescue
    ArgumentError -> :not_in_cache
  end

  @spec fetch_relation_info_from_ets(Electric.relation_id(), opts :: term()) ::
          {:ok, Inspector.relation_info()} | :not_in_cache
  defp fetch_relation_info_from_ets(oid, opts) do
    key = oid_to_info_key(oid)

    case :ets.lookup_element(inspector_table(opts), key, 2, :not_in_cache) do
      :not_in_cache -> :not_in_cache
      relation -> {:ok, relation}
    end
  rescue
    ArgumentError -> :not_in_cache
  end

  @spec fetch_column_info_from_ets(Electric.relation_id(), opts :: term()) ::
          {:ok, [Inspector.column_info()]} | :not_in_cache
  defp fetch_column_info_from_ets(oid, opts) do
    key = oid_to_info_key(oid)

    case :ets.lookup_element(inspector_table(opts), key, 3, :not_in_cache) do
      [
        %{deterministic_collation: _, collation_byte_order: _, default_collation_byte_order: _}
        | _
      ] =
          column_list ->
        {:ok, column_list}

      _ ->
        :not_in_cache
    end
  rescue
    ArgumentError -> :not_in_cache
  end

  @spec fetch_supported_features_from_ets(opts :: term()) ::
          {:ok, Inspector.supported_features()} | :not_in_cache
  defp fetch_supported_features_from_ets(opts) do
    case :ets.lookup_element(inspector_table(opts), @supported_features_key, 2, :not_in_cache) do
      :not_in_cache -> :not_in_cache
      features -> {:ok, features}
    end
  rescue
    ArgumentError -> :not_in_cache
  end

  @spec known_schema(opts :: term()) :: [
          %{
            relation: Electric.relation(),
            relation_id: Electric.relation_id(),
            columns: [Inspector.column_info()]
          }
        ]
  defp known_schema(opts) do
    :ets.match(inspector_table(opts), {oid_to_info_key(:_), :"$1", :"$2"})
    |> Enum.map(fn [%{relation: rel, relation_id: oid}, cols] ->
      %{relation: rel, relation_id: oid, columns: cols}
    end)
  end
end
