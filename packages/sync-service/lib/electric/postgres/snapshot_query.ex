defmodule Electric.Postgres.SnapshotQuery do
  alias Electric.Postgres.Lsn
  alias Electric.SnapshotError
  alias Electric.Shapes.{Querying, Shape}
  alias Electric.Telemetry.OpenTelemetry

  @begin_readonly_txn_query "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
  @snapshot_info_query "SELECT pg_current_snapshot(), pg_current_wal_lsn(), " <>
                         Electric.Postgres.display_settings_select_list()

  @type pg_snapshot() ::
          {xmin :: pos_integer(), xmax :: pos_integer(), xip_list :: [pos_integer()]}

  @doc """
  Execute a snapshot query for a shape in a isolated readonly transaction.

  This function operates on two callbacks: `snapshot_info_fn` and `query_fn`.

  `snapshot_info_fn` is called with the shape handle, the pg_snapshot, and the lsn as soon
  as the snapshot information for the started transaction is available.

  `query_fn` is called with the connection, the pg_snapshot, and the lsn and
  is expected to do all the work querying and dealing with the results.

  The query function is executed within a transaction, so it shouldn't return
  a stream (as it will fail to be read after the transaction is committed), but
  rather should execute all desired side-effects or materialize the results.

  Query will be executed within a REPEATABLE READ READ ONLY transaction, with
  correct display settings set.

  Options:
  - `:query_fn` - the function to execute the query.
  - `:snapshot_info_fn` - the function to call with the snapshot information.
  - `:stack_id` - the stack id for this shape.
  """
  @spec execute_for_shape(Postgrex.conn(), Shape.handle(), Shape.t(), [option]) ::
          {:ok, result} | {:error, any()}
        when result: term(),
             option:
               {:snapshot_info_fn, (Shape.handle(), pg_snapshot, pos_integer() -> any())}
               | {:query_fn, (Postgrex.conn(), pg_snapshot, pos_integer() -> result)}
               | {:stack_id, Electric.stack_id()},
             pg_snapshot:
               {xmin :: pos_integer(), xmax :: pos_integer(), xip_list :: [pos_integer()]}
  def execute_for_shape(pool, shape_handle, shape, opts) do
    query_fn = Access.fetch!(opts, :query_fn)
    snapshot_info_fn = Access.fetch!(opts, :snapshot_info_fn)
    query_reason = Access.get(opts, :query_reason, "initial_snapshot")
    span_attrs = Shape.otel_attrs(shape_handle, shape, query_reason: query_reason)
    stack_id = Access.fetch!(opts, :stack_id)

    OpenTelemetry.with_child_span(
      "shape_snapshot.execute_for_shape",
      span_attrs,
      stack_id,
      fn ->
        OpenTelemetry.start_interval(:"shape_snapshot.checkout_wait.duration_us")

        run_readonly_transaction(pool, fn conn ->
          OpenTelemetry.start_interval(:"shape_snapshot.setup.duration_us")

          ctx = %{
            conn: conn,
            stack_id: stack_id,
            span_attrs: span_attrs
          }

          # Combine BEGIN + isolation level + READ ONLY into a single simple-query round trip
          # instead of Postgrex.transaction's bare BEGIN followed by SET TRANSACTION.
          retryable_setup!(fn ->
            query!(ctx, @begin_readonly_txn_query,
              span_name: "shape_snapshot.start_readonly_txn",
              query_type: :text
            )
          end)

          try do
            # The display settings ride along in the snapshot query instead of one SET each:
            # every shape snapshot pays these round trips before its first row.
            [%{rows: [[pg_snapshot, lsn | _settings]]}] =
              retryable_setup!(fn ->
                query!(ctx, @snapshot_info_query, span_name: "shape_snapshot.get_pg_snapshot")
              end)

            snapshot_info_fn.(shape_handle, pg_snapshot, lsn)

            OpenTelemetry.start_interval(:"shape_snapshot.query.duration_us")

            result =
              OpenTelemetry.with_child_span(
                "shape_snapshot.query_fn",
                span_attrs,
                stack_id,
                fn -> query_fn.(conn, pg_snapshot, lsn) end
              )

            Postgrex.query!(conn, "COMMIT", [], query_type: :text)

            OpenTelemetry.stop_and_save_intervals(
              total_attribute: :"shape_snapshot.total.duration_us"
            )

            {:ok, result}
          catch
            kind, reason ->
              stacktrace = __STACKTRACE__
              safe_rollback(conn)
              :erlang.raise(kind, reason, stacktrace)
          end
        end)
      end
    )
  catch
    :exit, {_, {DBConnection.Holder, :checkout, _}} ->
      raise SnapshotError.connection_not_available()
  end

  # Retry a stale pooled connection only during setup. Once snapshot_info_fn runs,
  # a second transaction would publish another snapshot and could duplicate rows.
  defp run_readonly_transaction(pool, fun, retries \\ 1) do
    DBConnection.run(pool, fun, timeout: :infinity)
  catch
    :throw, {:snapshot_setup_closed, error, stacktrace} ->
      if retries > 0 do
        run_readonly_transaction(pool, fun, retries - 1)
      else
        reraise error, stacktrace
      end
  end

  defp retryable_setup!(fun) do
    fun.()
  rescue
    e in DBConnection.ConnectionError ->
      if e.reason == :closed,
        do: throw({:snapshot_setup_closed, e, __STACKTRACE__}),
        else: reraise(e, __STACKTRACE__)
  end

  defp safe_rollback(conn) do
    _ = Postgrex.query(conn, "ROLLBACK", [], query_type: :text)
    :ok
  catch
    _, _ -> :ok
  end

  @spec query!(map(), String.t() | [String.t()], Keyword.t()) :: [Postgrex.Result.t(), ...]
  defp query!(
         %{conn: conn, stack_id: stack_id, span_attrs: span_attrs},
         query_or_queries,
         opts
       ) do
    OpenTelemetry.with_child_span(
      Keyword.fetch!(opts, :span_name),
      span_attrs,
      stack_id,
      fn ->
        params = Keyword.get(opts, :params, [])

        query_or_queries
        |> List.wrap()
        |> Enum.map(fn query ->
          case Keyword.get(opts, :query_type) do
            nil -> Postgrex.query!(conn, query, params)
            query_type -> Postgrex.query!(conn, query, params, query_type: query_type)
          end
        end)
      end
    )
  end

  def execute_for_subset(shape_handle, %Shape{} = shape, subset, opts) when is_map(opts) do
    stack_id = Map.fetch!(opts, :stack_id)
    pool = Electric.Connection.Manager.pool_name(stack_id, :snapshot)
    mark = Enum.random(0..(2 ** 31 - 1))
    headers = %{snapshot_mark: mark}
    max_rows = Map.get(opts, :subset_max_rows)
    probe_limit = if max_rows && is_nil(subset.limit), do: max_rows + 1

    if probe_limit do
      execute_probed_subset(pool, stack_id, shape_handle, shape, subset, headers, mark, max_rows)
    else
      hold_ms =
        Map.get(opts, :subset_stream_hold_ms, Electric.Config.default(:subset_stream_hold_ms))

      execute_streamed_subset(pool, stack_id, shape_handle, shape, subset, headers, mark, hold_ms)
    end
  end

  defp execute_probed_subset(pool, stack_id, shape_handle, shape, subset, headers, mark, max_rows) do
    probe_limit = max_rows + 1
    subset = %{subset | limit: probe_limit}

    execute_for_shape(pool, shape_handle, shape,
      snapshot_info_fn: fn _, pg_snapshot, lsn ->
        send(self(), {:pg_snapshot_info, pg_snapshot, lsn})
      end,
      query_fn: fn conn, _, _ ->
        conn
        |> Querying.query_subset(stack_id, shape_handle, shape, subset, headers)
        |> record_subset_metrics(stack_id, shape_handle, shape)
        |> Enum.to_list()
      end,
      stack_id: stack_id,
      query_reason: "subset_query"
    )
    |> case do
      {:ok, result} ->
        metadata =
          receive do
            {:pg_snapshot_info, pg_snapshot, lsn} -> make_subset_metadata(pg_snapshot, lsn, mark)
          after
            0 ->
              raise "failed to execute snapshot query for shape #{shape_handle}: missing pg_snapshot_info"
          end

        if length(result) == probe_limit do
          {:error,
           {:limit, ["subset exceeds #{max_rows} rows, add a limit of at most #{max_rows}"]}}
        else
          {:ok, {metadata, result}}
        end

      {:error, error} ->
        {:error, error}
    end
  rescue
    e in Querying.QueryError ->
      {:error, {e.field, e.message}}
  end

  # Pull-based cursor streaming: a linked worker holds the REPEATABLE READ transaction and
  # Postgrex portal open while yielding one cursor batch at a time on demand, for at most
  # `hold_ms`; past it, the worker reads the rest into memory and releases the connection.
  # Prefetching the first batch before returning keeps metadata available and surfaces first-fetch
  # query errors (such as invalid enum literals) before HTTP 200 headers are committed.
  defp execute_streamed_subset(
         pool,
         stack_id,
         shape_handle,
         shape,
         subset,
         headers,
         mark,
         hold_ms
       ) do
    caller = self()
    callers = Process.get(:"$callers") || []
    otel_ctx = OpenTelemetry.get_current_context()
    ref = make_ref()

    worker =
      spawn_link(fn ->
        Process.put(:"$callers", [caller | callers])
        OpenTelemetry.set_current_context(otel_ctx)
        caller_mon = Process.monitor(caller)

        try do
          run_subset_worker(
            caller,
            caller_mon,
            ref,
            pool,
            stack_id,
            shape_handle,
            shape,
            subset,
            headers,
            mark,
            hold_ms
          )
        rescue
          e in Postgrex.Error ->
            case e.postgres do
              %{code: :invalid_text_representation} ->
                send(
                  caller,
                  {ref,
                   {:query_error, {:where, "a cast in the subset where failed on a row value"}}}
                )

              _ ->
                send(caller, {ref, {:raise, e, __STACKTRACE__}})
            end

          e in Querying.QueryError ->
            send(caller, {ref, {:query_error, {e.field, e.message}}})

          e ->
            send(caller, {ref, {:raise, e, __STACKTRACE__}})
        catch
          :exit, reason ->
            send(caller, {ref, {:exit, reason}})
        after
          Process.demonitor(caller_mon, [:flush])
        end
      end)

    monitor_ref = Process.monitor(worker)

    receive do
      {^ref, :ready_empty, metadata} ->
        await_worker_down(worker, monitor_ref, ref)
        {:ok, {metadata, Stream.concat([], [])}}

      {^ref, :ready, metadata, first_batch} ->
        {:ok, {metadata, build_subset_stream(worker, monitor_ref, ref, first_batch)}}

      {^ref, {:query_error, error}} ->
        await_worker_down(worker, monitor_ref, ref)
        {:error, error}

      {^ref, {:error, error}} ->
        await_worker_down(worker, monitor_ref, ref)
        {:error, error}

      {^ref, {:raise, exception, stacktrace}} ->
        await_worker_down(worker, monitor_ref, ref)
        reraise exception, stacktrace

      {^ref, {:exit, reason}} ->
        await_worker_down(worker, monitor_ref, ref)
        exit(reason)

      {:DOWN, ^monitor_ref, :process, ^worker, reason} ->
        flush_worker_messages(worker, ref)
        exit(reason)
    end
  end

  defp run_subset_worker(
         caller,
         caller_mon,
         ref,
         pool,
         stack_id,
         shape_handle,
         shape,
         subset,
         headers,
         mark,
         hold_ms
       ) do
    result =
      execute_for_shape(pool, shape_handle, shape,
        snapshot_info_fn: fn _, _pg_snapshot, _lsn -> :ok end,
        query_fn: fn conn, pg_snapshot, lsn ->
          metadata = make_subset_metadata(pg_snapshot, lsn, mark)
          start_time = System.monotonic_time(:microsecond)
          deadline = System.monotonic_time(:millisecond) + hold_ms

          pg_stream =
            Querying.query_subset_stream(conn, stack_id, shape_handle, shape, subset, headers)

          {status, sent_meta?, bytes, rows} =
            Enum.reduce_while(pg_stream, {:running, false, 0, 0}, fn
              %Postgrex.Result{rows: []}, acc ->
                {:cont, acc}

              %Postgrex.Result{rows: batch_rows}, {:running, sent_meta?, bytes, rows} ->
                {batch_bytes, batch_count} = measure_batch(batch_rows)
                bytes = bytes + batch_bytes
                rows = rows + batch_count

                if sent_meta? do
                  send(caller, {ref, :batch, batch_rows})
                else
                  send(caller, {ref, :ready, metadata, batch_rows})
                end

                receive do
                  {^ref, :next} ->
                    {:cont, {:running, true, bytes, rows}}

                  {^ref, :halt} ->
                    {:halt, {:halted, true, bytes, rows}}

                  {:DOWN, ^caller_mon, :process, ^caller, _} ->
                    {:halt, {:halted, true, bytes, rows}}
                after
                  max(deadline - System.monotonic_time(:millisecond), 0) ->
                    {:cont, {{:buffered, []}, true, bytes, rows}}
                end

              %Postgrex.Result{rows: batch_rows}, {{:buffered, batches}, true, bytes, rows} ->
                {batch_bytes, batch_count} = measure_batch(batch_rows)
                bytes = bytes + batch_bytes
                rows = rows + batch_count

                receive do
                  {^ref, :halt} ->
                    {:halt, {:halted, true, bytes, rows}}

                  {:DOWN, ^caller_mon, :process, ^caller, _} ->
                    {:halt, {:halted, true, bytes, rows}}
                after
                  0 -> {:cont, {{:buffered, [batch_rows | batches]}, true, bytes, rows}}
                end
            end)

          emit_subset_metrics(stack_id, shape_handle, shape, start_time, bytes, rows)

          cond do
            not sent_meta? ->
              send(caller, {ref, :ready_empty, metadata})

            status == :running ->
              send(caller, {ref, :done})

            true ->
              :ok
          end

          case status do
            {:buffered, batches} -> {:buffered, Enum.reverse(batches)}
            _ -> :ok
          end
        end,
        stack_id: stack_id,
        query_reason: "subset_query"
      )

    case result do
      {:ok, {:buffered, batches}} -> serve_buffered_batches(caller, caller_mon, ref, batches)
      {:ok, :ok} -> :ok
      {:error, error} -> send(caller, {ref, {:error, error}})
    end
  end

  defp serve_buffered_batches(caller, caller_mon, ref, batches) do
    receive do
      {^ref, :next} ->
        case batches do
          [batch | rest] ->
            send(caller, {ref, :batch, batch})
            serve_buffered_batches(caller, caller_mon, ref, rest)

          [] ->
            send(caller, {ref, :done})
        end

      {^ref, :halt} ->
        :ok

      {:DOWN, ^caller_mon, :process, ^caller, _} ->
        :ok
    end
  end

  defp build_subset_stream(worker, monitor_ref, ref, first_batch) do
    Stream.resource(
      fn -> {:initial, first_batch} end,
      fn
        {:initial, batch} ->
          {batch, :need_next}

        :need_next ->
          send(worker, {ref, :next})

          receive do
            {^ref, :batch, batch} ->
              {batch, :need_next}

            {^ref, :done} ->
              {:halt, :done}

            {^ref, {:query_error, {field, message}}} ->
              raise Querying.QueryError, message: message, field: field

            {^ref, {:error, error}} ->
              raise RuntimeError, message: "Subset query failed: #{inspect(error)}"

            {^ref, {:raise, exception, stacktrace}} ->
              reraise exception, stacktrace

            {^ref, {:exit, reason}} ->
              exit(reason)

            {:DOWN, ^monitor_ref, :process, ^worker, :normal} ->
              {:halt, :down}

            {:DOWN, ^monitor_ref, :process, ^worker, reason} ->
              exit(reason)
          end

        :done ->
          {:halt, :done}
      end,
      fn
        :down ->
          flush_worker_messages(worker, ref)

        _state ->
          send(worker, {ref, :halt})
          await_worker_down(worker, monitor_ref, ref)
      end
    )
  end

  defp await_worker_down(worker, monitor_ref, ref) do
    receive do
      {:DOWN, ^monitor_ref, :process, ^worker, _reason} -> :ok
    end

    flush_worker_messages(worker, ref)
  end

  defp flush_worker_messages(worker, ref) do
    Process.unlink(worker)
    flush_ref(ref)

    receive do
      {:EXIT, ^worker, _reason} -> :ok
    after
      0 -> :ok
    end
  end

  defp flush_ref(ref) do
    receive do
      {^ref, _} -> flush_ref(ref)
      {^ref, _, _} -> flush_ref(ref)
      {^ref, _, _, _} -> flush_ref(ref)
    after
      0 -> :ok
    end
  end

  defp measure_batch(rows) do
    Enum.reduce(rows, {0, 0}, fn row, {bytes, count} ->
      {bytes + IO.iodata_length(row), count + 1}
    end)
  end

  defp make_subset_metadata({xmin, xmax, xip_list}, lsn, mark) do
    %{
      xmin: xmin,
      xmax: xmax,
      xip_list: xip_list,
      database_lsn: to_string(Lsn.to_integer(lsn)),
      snapshot_mark: mark
    }
  end

  defp emit_subset_metrics(stack_id, shape_handle, shape, start_time, bytes, rows) do
    OpenTelemetry.execute(
      [:electric, :subqueries, :subset_result],
      %{
        duration: System.monotonic_time(:microsecond) - start_time,
        bytes: bytes,
        count: 1,
        rows: rows
      },
      %{
        stack_id: stack_id,
        "shape.handle": shape_handle,
        "shape.root_table": shape.root_table
      }
    )

    OpenTelemetry.add_span_attributes(%{
      "subset.rows" => rows,
      "subset.result_bytes" => bytes
    })
  end

  defp record_subset_metrics(stream, stack_id, shape_handle, shape) do
    Stream.transform(
      stream,
      fn -> {System.monotonic_time(:microsecond), 0, 0} end,
      fn row, {start_time, bytes, rows} ->
        {[row], {start_time, bytes + IO.iodata_length(row), rows + 1}}
      end,
      fn {start_time, bytes, rows} ->
        emit_subset_metrics(stack_id, shape_handle, shape, start_time, bytes, rows)
      end
    )
  end
end
