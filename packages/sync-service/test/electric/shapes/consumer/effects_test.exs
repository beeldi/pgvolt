defmodule Electric.Shapes.Consumer.EffectsTest do
  use ExUnit.Case, async: true

  alias Electric.Postgres.SnapshotQuery
  alias Electric.Shapes.Consumer.Effects
  alias Electric.Shapes.Consumer.Effects.StartMoveInQuery
  alias Electric.Shapes.Querying
  alias Electric.SnapshotError

  @shape_handle "move-in-effects-test"

  setup do
    stack_id = "effects-test-#{System.unique_integer([:positive])}"

    {:ok, supervisor} = Task.Supervisor.start_link()

    Repatch.patch(Querying, :move_in_where_clause, [mode: :shared], fn _plan,
                                                                       _dep,
                                                                       _before,
                                                                       _after,
                                                                       _refs ->
      {"true", []}
    end)

    consumer_state = %{
      shape: %Electric.Shapes.Shape{
        root_table: {"public", "items"},
        root_table_id: 1,
        where: %{query: "true", used_refs: %{}}
      },
      shape_handle: @shape_handle,
      stack_id: stack_id,
      storage: :unused_storage
    }

    request = %StartMoveInQuery{
      dnf_plan: :unused,
      trigger_dep_index: 0,
      values: [],
      views_after_move: :unused,
      views_before_move: :unused
    }

    %{consumer_state: consumer_state, request: request, supervisor: supervisor}
  end

  describe "query_move_in_async/4" do
    test "tells the consumer when the snapshot query raises", ctx do
      # Arrange
      Repatch.patch(SnapshotQuery, :execute_for_shape, [mode: :shared], fn _pool,
                                                                           _handle,
                                                                           _shape,
                                                                           _opts ->
        raise "snapshot query blew up"
      end)

      Repatch.allow(self(), ctx.supervisor)

      # Act
      :ok = Effects.query_move_in_async(ctx.supervisor, ctx.consumer_state, ctx.request, self())

      # Assert
      assert_receive {:query_move_in_error, %RuntimeError{message: "snapshot query blew up"},
                      _stack}
    end

    test "tells the consumer when the task fails before the query is even reached", ctx do
      # Arrange -- the span attributes are built inside the task but outside the query call, so a
      # guard wrapped around the query alone leaves this failure with no channel to the consumer.
      Repatch.patch(Electric.Shapes.Shape, :otel_attrs, [mode: :shared], fn _handle,
                                                                            _shape,
                                                                            _opts ->
        raise "attrs blew up"
      end)

      Repatch.allow(self(), ctx.supervisor)

      # Act
      :ok = Effects.query_move_in_async(ctx.supervisor, ctx.consumer_state, ctx.request, self())

      # Assert
      assert_receive {:query_move_in_error, %RuntimeError{message: "attrs blew up"}, _stack}
    end

    test "tells the consumer when the snapshot query exits, which a rescue cannot catch", ctx do
      # Arrange — a pool checkout timeout leaves the task with nothing to reply to the consumer,
      # and the task is started unlinked and unmonitored, so silence here is a permanent stall.
      calls =
        count_move_in_queries(fn _opts ->
          exit({:timeout, {DBConnection.Holder, :checkout, []}})
        end)

      Repatch.allow(self(), ctx.supervisor)

      # Act
      :ok =
        Effects.query_move_in_async(ctx.supervisor, ctx.consumer_state, ctx.request, self(),
          attempts: 3,
          backoff: {1, 1}
        )

      # Assert
      assert_receive {:query_move_in_error, %SnapshotError{type: :shutdown}, _stack}
      assert :counters.get(calls, 1) == 3
    end

    test "retries a move-in query the pool dropped from its queue", ctx do
      # Arrange
      calls =
        count_move_in_queries(fn opts ->
          if Process.get(:dropped?) do
            opts[:snapshot_info_fn].(@shape_handle, {10, 11, []}, 100)
            {:ok, :done}
          else
            Process.put(:dropped?, true)
            raise DBConnection.ConnectionError, message: "dropped", reason: :queue_timeout
          end
        end)

      Repatch.allow(self(), ctx.supervisor)

      # Act
      :ok =
        Effects.query_move_in_async(ctx.supervisor, ctx.consumer_state, ctx.request, self(),
          backoff: {1, 1}
        )

      # Assert
      assert_receive {:pg_snapshot_known, {10, 11, []}}
      refute_receive {:query_move_in_error, _, _}
      assert :counters.get(calls, 1) == 2
    end

    test "reports a pool failure once the move-in snapshot is known", ctx do
      # Arrange
      calls =
        count_move_in_queries(fn opts ->
          opts[:snapshot_info_fn].(@shape_handle, {10, 11, []}, 100)
          raise DBConnection.ConnectionError, message: "dropped", reason: :queue_timeout
        end)

      Repatch.allow(self(), ctx.supervisor)

      # Act
      :ok =
        Effects.query_move_in_async(ctx.supervisor, ctx.consumer_state, ctx.request, self(),
          backoff: {1, 1}
        )

      # Assert
      assert_receive {:pg_snapshot_known, {10, 11, []}}

      assert_receive {:query_move_in_error, %DBConnection.ConnectionError{reason: :queue_timeout},
                      _stack}

      assert :counters.get(calls, 1) == 1
    end

    test "reports a query error without retrying it", ctx do
      # Arrange
      calls = count_move_in_queries(fn _opts -> raise "snapshot query blew up" end)
      Repatch.allow(self(), ctx.supervisor)

      # Act
      :ok =
        Effects.query_move_in_async(ctx.supervisor, ctx.consumer_state, ctx.request, self(),
          backoff: {1, 1}
        )

      # Assert
      assert_receive {:query_move_in_error, %RuntimeError{message: "snapshot query blew up"},
                      _stack}

      assert :counters.get(calls, 1) == 1
    end
  end

  defp count_move_in_queries(query) do
    calls = :counters.new(1, [])

    Repatch.patch(SnapshotQuery, :execute_for_shape, [mode: :shared], fn _pool,
                                                                         _handle,
                                                                         _shape,
                                                                         opts ->
      :counters.add(calls, 1, 1)
      query.(opts)
    end)

    calls
  end

  describe "execute/3 materializer_changes collection" do
    alias Electric.Postgres.Lsn
    alias Electric.Replication.Changes
    alias Electric.Replication.LogOffset
    alias Electric.ShapeCache.Storage
    alias Electric.Shapes.Consumer.Effects.{AppendChanges, AppendControl, AppendMoveInSnapshot}

    defp base_state(materializer_subscribed?) do
      %Electric.Shapes.Consumer.State{
        stack_id: "effects-mat-stack",
        shape_handle: "effects-mat-handle",
        shape: %Electric.Shapes.Shape{
          root_table: {"public", "items"},
          root_table_id: 1,
          root_pk: ["id"],
          selected_columns: ["id", "value"]
        },
        writer: :fake_writer,
        materializer_subscribed?: materializer_subscribed?
      }
    end

    test "collects unwrapped changes and normalized move controls when materializer is subscribed" do
      offset1 = LogOffset.new(Lsn.from_integer(10), 0)
      offset2 = LogOffset.new(Lsn.from_integer(10), 1)
      offset3 = LogOffset.new(Lsn.from_integer(10), 2)

      Repatch.patch(Storage, :append_to_log!, fn _lines, writer -> writer end)

      Repatch.patch(Storage, :append_control_message!, fn _msg, writer ->
        {{offset2, offset3}, writer}
      end)

      raw = %Changes.NewRecord{
        relation: {"public", "items"},
        key: ~S|"public"."items"/"1"|,
        record: %{"id" => "1", "value" => "a"},
        log_offset: offset1
      }

      prepared = %Changes.PreparedChange{
        change: %{raw | key: ~S|"public"."items"/"2"|, log_offset: offset2},
        log_items: [{offset2, ~S|"public"."items"/"2"|, :insert, ~s({"key":"2"})}],
        total_size: 11
      }

      control = %{
        headers: %{
          event: "move-out",
          patterns: [%{pos: 0, value: "tag1"}],
          txids: [42],
          txids8: ["8589934602"]
        }
      }

      result =
        Effects.execute(
          [
            %AppendChanges{changes: [raw, prepared], xid: 42, full_xid: 8_589_934_602},
            %AppendControl{message: control},
            %AppendControl{message: %{headers: %{control: "snapshot-end"}}}
          ],
          base_state(true)
        )

      assert result.materializer_changes == [
               raw,
               prepared.change,
               %{
                 headers: %{
                   event: "move-out",
                   patterns: [%{pos: 0, value: "tag1"}],
                   txids: [42],
                   txids8: [8_589_934_602]
                 }
               }
             ]
    end

    test "falls back to disk bounds on AppendMoveInSnapshot and FramedBlock" do
      offset1 = LogOffset.new(Lsn.from_integer(20), 0)
      offset2 = LogOffset.new(Lsn.from_integer(20), 1)

      Repatch.patch(Storage, :append_move_in_snapshot_to_log!, fn _name, writer, _skip ->
        {{offset1, offset1}, writer}
      end)

      Repatch.patch(Storage, :append_control_message!, fn _msg, writer ->
        {{offset1, offset2}, writer}
      end)

      Repatch.patch(Storage, :append_to_log!, fn _lines, writer -> writer end)

      snapshot_result =
        Effects.execute(
          [
            %AppendMoveInSnapshot{
              snapshot_name: "snap",
              snapshot: {1, 2, []},
              row_count: 1,
              row_bytes: 10
            }
          ],
          base_state(true)
        )

      assert snapshot_result.materializer_changes == :fallback

      block = %Changes.FramedBlock{
        frame: "",
        frame_size: 0,
        count: 1,
        payload_size: 0,
        ets_lines: [],
        entries_meta: {},
        first_offset: offset1,
        last_offset: offset1
      }

      block_result =
        Effects.execute([%AppendChanges{changes: [block], xid: 1}], base_state(true))

      assert block_result.materializer_changes == :fallback

      unsubscribed_result =
        Effects.execute([%AppendChanges{changes: [block], xid: 1}], base_state(false))

      assert unsubscribed_result.materializer_changes == :not_collected
    end
  end
end
