defmodule Electric.Shapes.Consumer.Materializer do
  # The lifecycle of a materializer is linked to its source consumer. If the consumer
  # goes down for any reason other than a clean supervisor/stack shutdown then we
  # need to invalidate all dependent outer shapes.
  #
  # restart: :temporary because the materalizer crashing brings down dependent shapes
  # and restarting would make no sense.
  use GenServer, restart: :temporary

  require Logger

  alias Electric.Utils
  alias Electric.Replication.Changes
  alias Electric.Shapes.Consumer
  alias Electric.ShapeCache.Storage
  require Electric.ShapeCache.ShapeCleaner, as: ShapeCleaner
  alias Electric.Replication.LogOffset
  alias Electric.Replication.Eval
  alias Electric.Shapes.Shape
  alias PgInterop.Sublink

  import Electric.Replication.LogOffset
  import Electric, only: [is_stack_id: 1, is_shape_handle: 1]
  import Shape, only: :macros

  def name(stack_id, shape_handle) when is_stack_id(stack_id) and is_shape_handle(shape_handle) do
    Electric.ProcessRegistry.name(stack_id, __MODULE__, shape_handle)
  end

  def name(%{
        stack_id: stack_id,
        shape_handle: shape_handle
      }) do
    name(stack_id, shape_handle)
  end

  def whereis(%{stack_id: stack_id, shape_handle: shape_handle}),
    do: whereis(stack_id, shape_handle)

  def whereis(stack_id, shape_handle), do: GenServer.whereis(name(stack_id, shape_handle))

  @spec new_changes(map(), list(Changes.change()) | {LogOffset.t(), LogOffset.t()}, keyword()) ::
          :ok | {:error, :duplicate_key}
  def new_changes(state, changes, opts \\ []) do
    commit? = Keyword.get(opts, :commit, true)
    xid = Keyword.get(opts, :xid)
    full_xid = Keyword.get(opts, :full_xid)
    GenServer.call(name(state), {:new_changes, changes, xid, full_xid, commit?}, :infinity)
  end

  def wait_until_ready(state) do
    GenServer.call(name(state), :wait_until_ready, :infinity)
  end

  @doc """
  Creates the per-stack ETS table that caches link values for all materializers
  in a stack. Called by `ConsumerRegistry` during stack initialization. Idempotent —
  safe to call when the table already exists.
  """
  @spec init_link_values_table(stack_id :: term()) :: :ets.table() | :undefined
  def init_link_values_table(stack_id) do
    :ets.new(link_values_table_name(stack_id), [
      :named_table,
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: true
    ])
  rescue
    ArgumentError -> :ets.whereis(link_values_table_name(stack_id))
  end

  @doc """
  Returns the current set of materialized link values for a shape.
  Checks the shared ETS cache first (written after each committed transaction);
  falls back to a synchronous GenServer call if the cache has no entry yet.
  """
  def get_link_values(opts) do
    opts |> get_link_view() |> Sublink.keys()
  end

  def get_link_view(%{stack_id: stack_id, shape_handle: shape_handle} = opts) do
    table = link_values_table_name(stack_id)

    case :ets.lookup(table, shape_handle) do
      [{^shape_handle, values}] -> values
      _ -> genserver_get_link_values(opts)
    end
  rescue
    ArgumentError -> genserver_get_link_values(opts)
  end

  defp genserver_get_link_values(opts) do
    GenServer.call(name(opts), :get_link_values)
  catch
    :exit, reason ->
      raise "Materializer for stack #{inspect(opts.stack_id)} and handle " <>
              "#{inspect(opts.shape_handle)} is not available: #{inspect(reason)}"
  end

  def get_all_as_refs(shape, stack_id) when are_deps_filled(shape) do
    shape.shape_dependencies_handles
    |> Enum.with_index()
    |> Map.new(fn {shape_handle, index} ->
      {["$sublink", Integer.to_string(index)],
       get_link_values(%{
         shape_handle: shape_handle,
         stack_id: stack_id
       })}
    end)
  end

  # A materializer cannot answer any call until `handle_continue(:start_materializer)`
  # returns, and that blocks on `await_snapshot_start(:infinity)` until its own snapshot
  # starts. A cold dependency snapshot can take longer than the default 5s `GenServer.call`
  # timeout, so we wait with `:infinity` (consistent with `wait_until_ready/1` and
  # `new_changes/3`). Liveness is handled by the caller monitoring the materializer, so a
  # dead materializer surfaces as a call exit rather than being masked by a short timeout.
  def subscribe(pid) when is_pid(pid), do: GenServer.call(pid, :subscribe, :infinity)

  def subscribe(opts) when is_map(opts), do: GenServer.call(name(opts), :subscribe, :infinity)

  def subscribe(stack_id, shape_handle),
    do: subscribe(%{stack_id: stack_id, shape_handle: shape_handle})

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts,
      name: name(opts),
      spawn_opt: Electric.StackConfig.spawn_opts(opts.stack_id, :consumer_materializer)
    )
  end

  def init(opts) do
    %{stack_id: stack_id, shape_handle: shape_handle} = opts

    Process.set_label({:materializer, shape_handle})
    metadata = [stack_id: stack_id, shape_handle: shape_handle]
    Logger.metadata(metadata)
    Electric.Telemetry.Sentry.set_tags_context(metadata)

    state =
      Map.merge(opts, %{
        index: %{},
        tag_indices: %{},
        value_counts: %{},
        link_values_dirty?: false,
        preserve_numeric_keys?: composite_numeric?(opts.materialized_type),
        pending_events: %{},
        offset: LogOffset.before_all(),
        subscribed_offset: nil,
        ref: nil,
        subscribers: MapSet.new()
      })

    {:ok, state, {:continue, :start_materializer}}
  end

  defp composite_numeric?({:array, {:row, types}}),
    do: Enum.any?(types, &(&1 in [:numeric, {:array, :numeric}]))

  defp composite_numeric?(_), do: false

  def handle_continue(:start_materializer, state) do
    %{stack_id: stack_id, shape_handle: shape_handle} = state

    stack_storage = Storage.for_stack(stack_id)
    shape_storage = Storage.for_shape(shape_handle, stack_storage)

    try do
      case Consumer.await_snapshot_start(stack_id, shape_handle, :infinity) do
        :started ->
          {:ok, subscribed_offset} =
            Consumer.subscribe_materializer(stack_id, shape_handle, self())

          Process.monitor(Consumer.whereis(stack_id, shape_handle),
            tag: {:consumer_down, state.shape_handle}
          )

          {:noreply, %{state | subscribed_offset: subscribed_offset},
           {:continue, {:read_stream, shape_storage}}}

        # The consumer keeps the shape and retries the admission of its table, a writer still in
        # flight on it say, and answers each wait with each try that fails. The shapes that depend
        # on this one wait on.
        {:error, %Electric.SnapshotError{type: :publication_admission_pending}} ->
          {:noreply, state, {:continue, :start_materializer}}

        {:error, _reason} ->
          {:stop, :shutdown, state}
      end
    catch
      # GenServer.call fails with :exit when Consumer is dead or dies mid-call
      :exit, reason ->
        Logger.warning("Materializer startup failed with exit reason: #{inspect(reason)}")
        {:stop, :shutdown, state}
    end
  end

  def handle_continue({:read_stream, storage}, state) do
    state = read_history_up_to_subscribed(state, storage)
    write_link_values(state)
    {:noreply, %{state | link_values_dirty?: false}}
  catch
    :duplicate_key -> {:stop, duplicate_key_stop(state), state}
  end

  @doc """
  Replay all of the source shape's persisted history (snapshot + log) up to
  `state.subscribed_offset` so the materializer's value_counts reflect the
  on-disk state on startup.

  `Storage.get_log_stream/3` returns at most one chunk per call **for
  snapshot chunks** — but for the main log it returns the entire requested
  range `[min_offset, subscribed_offset]` in one call. So we iterate
  through snapshot chunks using `Storage.get_chunk_end_log_offset/2`,
  and as soon as the iteration would step into the main log we stop:
  the previous call already streamed everything up to the subscribed
  offset. Iterating into the main log would re-read entries already
  applied, producing duplicate inserts that crash the materializer.

  The subscribed_offset is the Consumer's latest_offset at the time of
  subscription. We only read up to this offset to avoid duplicates — any
  changes after this offset will be delivered via new_changes messages
  from the Consumer.
  """
  def read_history_up_to_subscribed(state, storage) do
    cond do
      is_nil(state.subscribed_offset) ->
        state

      is_log_offset_lte(state.subscribed_offset, state.offset) ->
        state

      true ->
        stream = Storage.get_log_stream(state.offset, state.subscribed_offset, storage)

        {state, _} =
          stream |> decode_json_stream() |> Stream.map(&elem(&1, 0)) |> apply_changes(state)

        # If the read just covered the main log (because either the
        # current offset is already past the snapshot or the next chunk
        # boundary jumps into real-offset territory), `stream_main_log`
        # returned the whole range up to `subscribed_offset` in a single
        # call and we're done.
        if is_real_offset(state.offset) or is_last_virtual_offset(state.offset) do
          %{state | offset: state.subscribed_offset}
        else
          next_offset = Storage.get_chunk_end_log_offset(state.offset, storage)

          cond do
            is_nil(next_offset) ->
              # No further chunks past this offset — we've reached the end.
              %{state | offset: state.subscribed_offset}

            is_log_offset_lte(next_offset, state.offset) ->
              # Defensive: chunk_end did not advance. Stop to avoid an
              # infinite loop. This shouldn't happen in normal operation.
              Logger.warning(
                "Materializer chunk iteration did not advance past " <>
                  "#{inspect(state.offset)} (chunk_end=#{inspect(next_offset)}); " <>
                  "stopping replay at subscribed_offset to avoid an infinite loop",
                shape_handle: state.shape_handle
              )

              %{state | offset: state.subscribed_offset}

            is_log_offset_lte(state.subscribed_offset, next_offset) ->
              %{state | offset: state.subscribed_offset}

            is_real_offset(next_offset) ->
              # The next chunk is in the main log, which means the call
              # we just made (with `state.offset` past the last snapshot
              # chunk) already streamed the entire main log up to
              # `subscribed_offset`. Stop — iterating further would
              # re-read entries we've already applied.
              %{state | offset: state.subscribed_offset}

            true ->
              read_history_up_to_subscribed(%{state | offset: next_offset}, storage)
          end
        end
    end
  end

  def handle_call(:get_link_values, _from, state) do
    {:reply, link_view(state), state}
  end

  def handle_call(:wait_until_ready, _from, state) do
    {:reply, :ok, state}
  end

  def handle_call({:new_changes, {range_start, range_end}, xid, full_xid, commit?}, _from, state) do
    stack_storage = Storage.for_stack(state.stack_id)
    storage = Storage.for_shape(state.shape_handle, stack_storage)

    state =
      Storage.get_log_stream(range_start, range_end, storage)
      |> decode_json_stream()
      |> apply_and_accumulate_events(xid, full_xid, state)
      |> maybe_flush_pending_events(commit?)

    {:reply, :ok, state}
  catch
    :duplicate_key -> {:stop, duplicate_key_stop(state), {:error, :duplicate_key}, state}
  end

  def handle_call({:new_changes, changes, xid, full_xid, commit?}, _from, state)
      when is_list(changes) do
    state =
      changes
      |> Stream.map(fn change -> {change, Map.get(change, :headers, %{})} end)
      |> apply_and_accumulate_events(xid, full_xid, state)
      |> maybe_flush_pending_events(commit?)

    {:reply, :ok, state}
  catch
    :duplicate_key -> {:stop, duplicate_key_stop(state), {:error, :duplicate_key}, state}
  end

  def handle_call(:subscribe, {pid, _ref} = _from, state) do
    Process.monitor(pid)

    {:reply, :ok, %{state | subscribers: MapSet.put(state.subscribers, pid)}}
  end

  # if the supervisor is going down then this process will also be taken down
  # but let's state the dependency explictly.
  def handle_info({{:consumer_down, _}, _ref, :process, _pid, :shutdown}, state) do
    {:stop, :shutdown, state}
  end

  def handle_info({{:consumer_down, _}, _ref, :process, _pid, reason}, state)
      when ShapeCleaner.is_cleanup_reason(reason) do
    invalidate_subscribers(state)
  end

  def handle_info({{:consumer_down, _}, _ref, :process, _pid, {:shutdown, _reason}}, state) do
    {:stop, :shutdown, state}
  end

  # notify subscribers of the shape removal if the consumer exit reason is
  # anything other than a clean supervisor shutdown.
  def handle_info({{:consumer_down, _}, _ref, :process, _pid, _reason}, state) do
    invalidate_subscribers(state)
  end

  def handle_info({:DOWN, _ref, :process, pid, _reason}, state) do
    {:noreply, %{state | subscribers: MapSet.delete(state.subscribers, pid)}}
  end

  defp invalidate_subscribers(state) do
    for pid <- state.subscribers do
      send(pid, {:materializer_shape_invalidated, state.shape_handle})
    end

    {:stop, :shutdown, state}
  end

  # Under a deferrable primary key, one transaction can give a row a key another row still holds,
  # and the log's delete of either one carries only the key, so the view can no longer tell which
  # value leaves. A tagged shutdown makes the source shape's consumer and every shape over this
  # view clean themselves up, and their clients refetch a new snapshot. The source consumer gets
  # `{:error, :duplicate_key}` back, so it wakes no client to read the changes it handed over. The
  # key is row data, so the warning does not name it.
  defp duplicate_key_stop(state) do
    Logger.warning(
      "Materializer for #{state.shape_handle} received a key it already holds; " <>
        "invalidating the shapes over it"
    )

    {:shutdown, :duplicate_key}
  end

  @spec link_values_table_name(Electric.stack_id()) :: atom()
  def link_values_table_name(stack_id) do
    :"Electric.Materializer.LinkValues:#{stack_id}"
  end

  @doc """
  Removes the cached link values for `shape_handle` from the shared ETS table.
  Safe to call even if the table does not exist (e.g. after a stack shutdown).
  """
  @spec delete_link_values(Electric.stack_id(), Electric.shape_handle()) :: :ok
  def delete_link_values(stack_id, shape_handle) do
    :ets.delete(link_values_table_name(stack_id), shape_handle)
    :ok
  rescue
    ArgumentError ->
      Logger.debug(fn ->
        "delete_link_values: link-values table for stack #{inspect(stack_id)} " <>
          "not found when deleting handle #{inspect(shape_handle)}"
      end)

      :ok
  end

  defp link_view(%{value_counts: value_counts, preserve_numeric_keys?: true}) do
    originals = Map.new(value_counts, fn {value, {_, original}} -> {value, original} end)
    Sublink.composite_view(MapSet.new(Map.keys(value_counts)), originals)
  end

  defp link_view(%{value_counts: value_counts}) do
    MapSet.new(Map.keys(value_counts))
  end

  defp write_link_values(%{stack_id: stack_id, shape_handle: shape_handle} = state) do
    :ets.insert(
      link_values_table_name(stack_id),
      {shape_handle, link_view(state)}
    )
  rescue
    ArgumentError ->
      Logger.warning(
        "write_link_values: link-values ETS table missing for stack #{inspect(stack_id)} " <>
          "— cache will fall back to GenServer calls for handle #{inspect(shape_handle)}"
      )

      :ok
  end

  defp decode_json_stream(stream) do
    stream
    |> Stream.map(&Jason.decode!/1)
    |> Stream.filter(fn decoded ->
      Map.has_key?(decoded, "key") || Map.has_key?(decoded["headers"], "event")
    end)
    |> Stream.map(fn decoded ->
      {decode_change(decoded),
       %{
         txids: Map.get(decoded["headers"], "txids", []),
         txids8: Map.get(decoded["headers"], "txids8", []) |> Enum.map(&String.to_integer/1)
       }}
    end)
  end

  defp decode_change(%{
         "key" => key,
         "value" => value,
         "headers" => %{"operation" => operation} = headers
       }) do
    case operation do
      "insert" ->
        %Changes.NewRecord{
          key: key,
          record: value,
          move_tags: Map.get(headers, "tags", []),
          active_conditions: Map.get(headers, "active_conditions", [])
        }

      "update" ->
        %Changes.UpdatedRecord{
          key: key,
          record: value,
          move_tags: Map.get(headers, "tags", []),
          removed_move_tags: Map.get(headers, "removed_tags", []),
          active_conditions: Map.get(headers, "active_conditions", [])
        }

      "delete" ->
        %Changes.DeletedRecord{
          key: key,
          old_record: value,
          move_tags: Map.get(headers, "tags", []),
          active_conditions: Map.get(headers, "active_conditions", [])
        }
    end
  end

  defp decode_change(%{"headers" => %{"event" => event, "patterns" => patterns} = headers})
       when event in ["move-in", "move-out"] do
    patterns =
      Enum.map(patterns, fn %{"pos" => pos, "value" => value} ->
        %{pos: pos, value: value}
      end)

    %{headers: %{event: event, patterns: patterns, txids: Map.get(headers, "txids", [])}}
  end

  defp cast!(record, %{columns: columns, materialized_type: {:array, {:row, types}}}) do
    original_strings = Enum.map(columns, &Map.fetch!(record, &1))

    {:ok, values} =
      Enum.zip(original_strings, types)
      |> Utils.map_while_ok(fn {const, type} ->
        Eval.SublinkKey.parse(const, type)
      end)

    {List.to_tuple(values), List.to_tuple(original_strings)}
  end

  defp cast!(record, %{columns: [column], materialized_type: {:array, type}}) do
    original_string = Map.fetch!(record, column)
    {:ok, value} = Eval.SublinkKey.parse(original_string, type)
    {value, original_string}
  end

  # A stored update in the default replica mode holds the primary key and the changed columns only.
  defp fill_unchanged_columns(record, columns, original_strings)
       when is_tuple(original_strings) do
    columns
    |> Enum.zip(Tuple.to_list(original_strings))
    |> Map.new()
    |> Map.merge(record)
  end

  defp fill_unchanged_columns(record, _columns, _original_string), do: record

  defp apply_and_accumulate_events(changes, xid, full_xid, state) do
    {state, events, txids, txids8} =
      Enum.reduce(changes, {state, %{}, xid_set(xid), xid_set(full_xid)}, fn
        {change, headers}, {state, events, txids, txids8} ->
          {state, new_events} = apply_changes([change], state)

          {state, merge_events(events, new_events),
           MapSet.union(txids, MapSet.new(Map.get(headers, :txids, []))),
           MapSet.union(
             txids8,
             headers |> Map.get(:txids8, []) |> normalize_txids8() |> MapSet.new()
           )}
      end)

    events = with_txids(events, txids, txids8)
    %{state | pending_events: merge_events(state.pending_events, events)}
  end

  defp normalize_txids8([]), do: []

  defp normalize_txids8(ids) do
    Enum.map(ids, fn
      id when is_binary(id) -> String.to_integer(id)
      id -> id
    end)
  end

  defp with_txids(events, _txids, _txids8) when events == %{}, do: events

  defp with_txids(events, txids, txids8) do
    events |> Map.put(:txids, txids) |> Map.put(:txids8, txids8)
  end

  defp xid_set(nil), do: MapSet.new()
  defp xid_set(xid) when is_integer(xid) and xid > 0, do: MapSet.new([xid])

  defp maybe_flush_pending_events(state, true) do
    events =
      cancel_matching_move_events(state.pending_events)

    if events != %{} do
      events = finalize_txids(events)

      for pid <- state.subscribers do
        send(pid, {:materializer_changes, state.shape_handle, events})
      end
    end

    if state.link_values_dirty? do
      write_link_values(state)
    end

    %{state | pending_events: %{}, link_values_dirty?: false}
  end

  defp maybe_flush_pending_events(state, _commit?), do: state

  defp finalize_txids(events) do
    events
    |> Map.update(:txids, [], &Enum.sort(&1))
    |> Map.update(:txids8, [], &Enum.sort(&1))
  end

  defp merge_events(pending, new) when pending == %{}, do: new
  defp merge_events(pending, new) when new == %{}, do: pending

  defp merge_events(pending, new) do
    %{
      move_in: Map.get(new, :move_in, []) ++ Map.get(pending, :move_in, []),
      move_out: Map.get(new, :move_out, []) ++ Map.get(pending, :move_out, []),
      txids:
        MapSet.union(Map.get(pending, :txids, MapSet.new()), Map.get(new, :txids, MapSet.new())),
      txids8:
        MapSet.union(Map.get(pending, :txids8, MapSet.new()), Map.get(new, :txids8, MapSet.new()))
    }
  end

  # A value's count can cross the 0↔1 boundary multiple times in a single batch
  # (e.g., toggled twice in one transaction: 0→1 move_in, 1→0 move_out, 0→1 move_in).
  # Emitting both move_in and move_out for the same value causes the consumer to
  # fire a move-in query while simultaneously marking the value's tag as moved-out,
  # which filters out the query results - losing the data entirely.
  #
  # We resolve this by sorting events by value, then walking through the list
  # cancelling adjacent move_in/move_out pairs for the same value.
  defp cancel_matching_move_events(events) do
    ins = events |> Map.get(:move_in, []) |> Enum.sort_by(fn {v, _} -> v end)
    outs = events |> Map.get(:move_out, []) |> Enum.sort_by(fn {v, _} -> v end)

    case cancel_sorted_pairs(ins, outs, %{move_in: [], move_out: []}) do
      empty when empty == %{} ->
        empty

      result ->
        result
        |> Map.put(:txids, Map.get(events, :txids, MapSet.new()))
        |> Map.put(:txids8, Map.get(events, :txids8, MapSet.new()))
    end
  end

  defp cancel_sorted_pairs([{v, _} | ins], [{v, _} | outs], acc),
    do: cancel_sorted_pairs(ins, outs, acc)

  defp cancel_sorted_pairs([{v1, _} = i | ins], [{v2, _} | _] = outs, acc) when v1 < v2,
    do: cancel_sorted_pairs(ins, outs, %{acc | move_in: [i | acc.move_in]})

  defp cancel_sorted_pairs([{v1, _} | _] = ins, [{v2, _} = o | outs], acc) when v2 < v1,
    do: cancel_sorted_pairs(ins, outs, %{acc | move_out: [o | acc.move_out]})

  defp cancel_sorted_pairs([], [], %{move_in: [], move_out: []}), do: %{}

  defp cancel_sorted_pairs(ins, outs, acc),
    do: %{acc | move_in: ins ++ acc.move_in, move_out: outs ++ acc.move_out}

  defp apply_changes(changes, state) do
    {{index, tag_indices}, {value_counts, _, events, dirty?}} =
      Enum.reduce(
        changes,
        {{state.index, state.tag_indices},
         {state.value_counts, state.preserve_numeric_keys?, [], false}},
        fn
          %Changes.NewRecord{
            key: key,
            record: record,
            move_tags: move_tags,
            active_conditions: ac
          },
          {{index, tag_indices}, counts_and_events} ->
            if is_map_key(index, key), do: throw(:duplicate_key)
            key = copy_retained(key)
            move_tags = copy_retained(move_tags)
            {value, original_string} = cast!(record, state)
            value = copy_retained(value)
            original_string = copy_retained(original_string)
            included? = evaluate_inclusion(move_tags, ac)

            index =
              Map.put(index, key, %{
                value: value,
                original_string: original_string,
                tags: move_tags,
                active_conditions: ac,
                included?: included?
              })

            tag_indices = add_row_to_tag_indices(tag_indices, key, move_tags)

            counts_and_events =
              if included?,
                do: increment_value(counts_and_events, value, original_string),
                else: counts_and_events

            {{index, tag_indices}, counts_and_events}

          %Changes.UpdatedRecord{
            key: key,
            old_key: old_key,
            record: record,
            move_tags: move_tags,
            removed_move_tags: removed_move_tags,
            active_conditions: ac
          },
          {{index, tag_indices}, counts_and_events} ->
            # When the primary key doesn't change, old_key may be nil; default to key
            old_key = old_key || key

            # TODO: this is written as if it supports multiple selected columns, but it doesn't for now
            columns_present = Enum.any?(state.columns, &is_map_key(record, &1))
            has_tag_updates = removed_move_tags != []
            pk_changed = old_key != key
            has_ac_update = ac != [] and is_map_key(index, old_key)
            if pk_changed and is_map_key(index, key), do: throw(:duplicate_key)

            if columns_present or has_tag_updates or has_ac_update or pk_changed do
              old_entry = Map.fetch!(index, old_key)
              stored_key = copy_retained(key)

              # When the primary key changes, re-index every existing tag for the new key.
              tags_to_remove =
                if pk_changed,
                  do: old_entry.tags,
                  else: removed_move_tags

              new_tags =
                if has_tag_updates or move_tags != [],
                  do: copy_retained(move_tags),
                  else: old_entry.tags

              new_ac = if ac != [], do: ac, else: old_entry.active_conditions
              new_included? = evaluate_inclusion(new_tags, new_ac)

              tag_indices =
                tag_indices
                |> remove_row_from_tag_indices(old_key, tags_to_remove)
                |> add_row_to_tag_indices(stored_key, new_tags)

              if columns_present do
                record = fill_unchanged_columns(record, state.columns, old_entry.original_string)
                {value, original_string} = cast!(record, state)
                value = copy_retained(value)
                original_string = copy_retained(original_string)
                old_value = old_entry.value

                index =
                  index
                  |> Map.delete(old_key)
                  |> Map.put(stored_key, %{
                    value: value,
                    original_string: original_string,
                    tags: new_tags,
                    active_conditions: new_ac,
                    included?: new_included?
                  })

                cond do
                  old_entry.included? and new_included? and old_value != value ->
                    {{index, tag_indices},
                     counts_and_events
                     |> decrement_value(old_value, old_entry.original_string)
                     |> increment_value(value, original_string)}

                  old_entry.included? and not new_included? ->
                    {{index, tag_indices},
                     decrement_value(counts_and_events, old_value, old_entry.original_string)}

                  not old_entry.included? and new_included? ->
                    {{index, tag_indices},
                     increment_value(counts_and_events, value, original_string)}

                  true ->
                    # Skip decrement/increment dance if value hasn't changed to avoid
                    # spurious move_out/move_in events when only the tag changed
                    {{index, tag_indices}, counts_and_events}
                end
              else
                index =
                  index
                  |> Map.delete(old_key)
                  |> Map.put(stored_key, %{
                    old_entry
                    | tags: new_tags,
                      active_conditions: new_ac,
                      included?: new_included?
                  })

                cond do
                  old_entry.included? and not new_included? ->
                    {{index, tag_indices},
                     decrement_value(
                       counts_and_events,
                       old_entry.value,
                       old_entry.original_string
                     )}

                  not old_entry.included? and new_included? ->
                    {{index, tag_indices},
                     increment_value(
                       counts_and_events,
                       old_entry.value,
                       old_entry.original_string
                     )}

                  true ->
                    {{index, tag_indices}, counts_and_events}
                end
              end
            else
              # Nothing relevant to this materializer has been updated
              {{index, tag_indices}, counts_and_events}
            end

          %Changes.DeletedRecord{key: key, move_tags: move_tags},
          {{index, tag_indices}, counts_and_events} ->
            {entry, index} = Map.pop!(index, key)
            tag_indices = remove_row_from_tag_indices(tag_indices, key, move_tags)

            if entry.included? do
              {{index, tag_indices},
               decrement_value(counts_and_events, entry.value, entry.original_string)}
            else
              {{index, tag_indices}, counts_and_events}
            end

          %{headers: %{event: event, patterns: patterns}},
          {{index, tag_indices}, counts_and_events}
          when event in ["move-out", "move-in"] ->
            new_condition = event == "move-in"
            affected = collect_affected_keys(tag_indices, patterns)

            {{index, tag_indices}, counts_and_events} =
              Enum.reduce(
                affected,
                {{index, tag_indices}, counts_and_events},
                fn {key, matched_positions}, acc ->
                  entry = Map.fetch!(index, key)

                  process_move_event(entry, key, matched_positions, new_condition, acc)
                end
              )

            {{index, tag_indices}, counts_and_events}
        end
      )

    events = Enum.group_by(events, &elem(&1, 0), &elem(&1, 1))

    {%{
       state
       | index: index,
         value_counts: value_counts,
         tag_indices: tag_indices,
         link_values_dirty?: state.link_values_dirty? or dirty?
     }, events}
  end

  defp increment_value({value_counts, preserve?, events, dirty?}, value, original_string) do
    case Map.get(value_counts, value) do
      {count, original} ->
        {Map.put(value_counts, value, {count + 1, original}), preserve?, events, dirty?}

      nil ->
        count = if preserve?, do: {1, original_string}, else: 1

        {Map.put(value_counts, value, count), preserve?,
         [{:move_in, {value, original_string}} | events], true}

      count ->
        {Map.put(value_counts, value, count + 1), preserve?, events, dirty?}
    end
  end

  defp decrement_value({value_counts, preserve?, events, dirty?}, value, original_string) do
    # If we're decrementing, it must have been added before
    case Map.fetch!(value_counts, value) do
      count when count == 1 or elem(count, 0) == 1 ->
        {Map.delete(value_counts, value), preserve?,
         [{:move_out, {value, original_string}} | events], true}

      {count, original} ->
        {Map.put(value_counts, value, {count - 1, original}), preserve?, events, dirty?}

      count ->
        {Map.put(value_counts, value, count - 1), preserve?, events, dirty?}
    end
  end

  # Detach retained sub-binaries from larger WAL packet binaries before storing them in
  # long-lived materializer maps.
  defp copy_retained(bin) when is_binary(bin), do: :binary.copy(bin)
  defp copy_retained(list) when is_list(list), do: Enum.map(list, &copy_retained/1)

  defp copy_retained(tuple) when is_tuple(tuple),
    do: tuple |> Tuple.to_list() |> Enum.map(&copy_retained/1) |> List.to_tuple()

  defp copy_retained(%PgInterop.Array.Bounded{elements: elements} = array),
    do: %{array | elements: copy_retained(elements)}

  defp copy_retained(%Eval.SublinkKey.Text{text: text} = key),
    do: %{key | text: :binary.copy(text)}

  defp copy_retained(other), do: other

  # Position-aware tag indexing: tags are "/" separated strings where each slot
  # corresponds to a DNF position. Non-empty slots are indexed as {pos, hash}.
  # For backward compat, flat tags (no "/") are treated as position 0.
  defp add_row_to_tag_indices(tag_indices, key, move_tags) do
    Enum.reduce(move_tags, tag_indices, fn tag, acc when is_binary(tag) ->
      tag
      |> parse_tag_slots()
      |> Enum.reduce(acc, fn
        {"", _pos}, acc ->
          acc

        {hash, pos}, acc ->
          Map.update(acc, {pos, hash}, MapSet.new([key]), &MapSet.put(&1, key))
      end)
    end)
  end

  defp remove_row_from_tag_indices(tag_indices, key, move_tags) do
    Enum.reduce(move_tags, tag_indices, fn tag, acc when is_binary(tag) ->
      tag
      |> parse_tag_slots()
      |> Enum.reduce(acc, fn
        {"", _pos}, acc ->
          acc

        {hash, pos}, acc ->
          case Map.fetch(acc, {pos, hash}) do
            {:ok, v} ->
              new_mapset = MapSet.delete(v, key)

              if MapSet.size(new_mapset) == 0 do
                Map.delete(acc, {pos, hash})
              else
                Map.put(acc, {pos, hash}, new_mapset)
              end

            :error ->
              acc
          end
      end)
    end)
  end

  defp parse_tag_slots(tag) do
    tag |> String.split("/") |> Enum.with_index()
  end

  # Collect keys affected by move patterns, returning %{key => MapSet<positions>}
  defp collect_affected_keys(tag_indices, patterns) do
    Enum.reduce(patterns, %{}, fn %{pos: pos, value: value}, acc ->
      case Map.get(tag_indices, {pos, value}) do
        nil ->
          acc

        keys ->
          Enum.reduce(keys, acc, fn key, acc ->
            Map.update(acc, key, MapSet.new([pos]), &MapSet.put(&1, pos))
          end)
      end
    end)
  end

  defp process_move_event(entry, key, matched_positions, new_condition, {{idx, ti}, ce}) do
    case entry.active_conditions do
      [] when new_condition == false ->
        # No DNF, move-out: remove row entirely (backward compat)
        ti = remove_row_from_tag_indices(ti, key, entry.tags)
        idx = Map.delete(idx, key)
        {{idx, ti}, decrement_value(ce, entry.value, entry.original_string)}

      [] ->
        # No DNF, move-in: no-op
        {{idx, ti}, ce}

      ac ->
        # DNF: flip matched positions, re-evaluate inclusion
        new_ac = flip_active_conditions(ac, matched_positions, new_condition)
        new_included? = evaluate_inclusion(entry.tags, new_ac)

        cond do
          entry.included? and not new_included? ->
            # Remove row entirely to avoid stale tag_indices. If the row
            # should become included again later, it will re-enter via a
            # move-in query or NewRecord with fresh tags and ac.
            ti = remove_row_from_tag_indices(ti, key, entry.tags)
            idx = Map.delete(idx, key)
            {{idx, ti}, decrement_value(ce, entry.value, entry.original_string)}

          not entry.included? and new_included? ->
            idx =
              Map.put(idx, key, %{
                entry
                | active_conditions: new_ac,
                  included?: new_included?
              })

            {{idx, ti}, increment_value(ce, entry.value, entry.original_string)}

          true ->
            idx =
              Map.put(idx, key, %{
                entry
                | active_conditions: new_ac,
                  included?: new_included?
              })

            {{idx, ti}, ce}
        end
    end
  end

  defp flip_active_conditions(ac, positions, new_value) do
    ac
    |> Enum.with_index()
    |> Enum.map(fn {val, idx} ->
      if MapSet.member?(positions, idx), do: new_value, else: val
    end)
  end

  # Evaluate whether a row is included based on its tags and active_conditions.
  # A row is included if any disjunct (tag) has all participating positions active.
  defp evaluate_inclusion([], _ac), do: true
  defp evaluate_inclusion(_tags, []), do: true

  defp evaluate_inclusion(tags, ac) do
    Enum.any?(tags, fn tag ->
      tag
      |> parse_tag_slots()
      |> Enum.all?(fn
        {"", _pos} -> true
        {_hash, pos} -> Enum.at(ac, pos, true)
      end)
    end)
  end
end
