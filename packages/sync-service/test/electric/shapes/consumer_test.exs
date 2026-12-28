defmodule Electric.Shapes.ConsumerTest do
  use ExUnit.Case, async: true
  use Repatch.ExUnit, assert_expectations: true

  alias Electric.LsnTracker
  alias Electric.Postgres.Lsn
  alias Electric.Replication.Changes.Relation
  alias Electric.Replication.Changes
  alias Electric.Replication.LogOffset
  alias Electric.Replication.ShapeLogCollector
  alias Electric.ShapeCache
  alias Electric.ShapeCache.Storage
  alias Electric.Shapes
  alias Electric.Shapes.Shape
  alias Electric.Shapes.Consumer
  alias Electric.Shapes.Consumer.Materializer

  alias Support.StubInspector

  import Support.ComponentSetup

  import Support.TestUtils,
    only: [
      expect_calls: 2,
      patch_shape_status: 1,
      expect_shape_status: 1,
      patch_snapshotter: 1,
      assert_shape_cleanup: 1,
      register_as_replication_client: 1,
      complete_txn_fragment: 3,
      txn_fragments: 3,
      txn_fragment: 4,
      wait_until: 1
    ]

  @receive_timeout ExUnit.configuration()[:assert_receive_timeout]

  @base_inspector StubInspector.new(
                    tables: [
                      "test_table",
                      "other_table",
                      "something else",
                      {"random", "definitely_different"}
                    ],
                    columns: [
                      %{name: "id", type: "int8", pk_position: 0},
                      %{name: "value", type: "text"}
                    ]
                  )
  @shape_handle1 "#{inspect(__MODULE__)}-shape1"
  @shape1 Shape.new!("public.test_table", inspector: @base_inspector)

  @shape_handle2 "#{inspect(__MODULE__)}-shape2"
  @shape2 Shape.new!("public.other_table", inspector: @base_inspector)

  @shape_handle3 "#{inspect(__MODULE__)}-shape3"
  @shape3 Shape.new!("public.test_table",
            inspector: @base_inspector,
            where: "id = 1"
          )

  @shape_with_compaction Shape.new!("public.test_table",
                           inspector: @base_inspector,
                           storage: %{compaction: :enabled}
                         )

  @shape_with_subquery Shape.new!("public.test_table",
                         inspector: @base_inspector,
                         where: "id IN (SELECT id FROM public.other_table)"
                       )

  @shape_position %{
    @shape_handle1 => %{
      latest_offset: LogOffset.new(Lsn.from_string("0/10"), 0),
      snapshot_xmin: 100
    },
    @shape_handle2 => %{
      latest_offset: LogOffset.new(Lsn.from_string("0/50"), 0),
      snapshot_xmin: 120
    },
    @shape_handle3 => %{
      latest_offset: LogOffset.new(Lsn.from_string("0/1"), 0),
      snapshot_xmin: 10
    }
  }

  @moduletag :tmp_dir

  setup :with_stack_id_from_test

  defp shape_status(shape_handle, ctx) do
    get_in(ctx, [:shape_position, shape_handle]) || raise "invalid shape_handle #{shape_handle}"
  end

  defp log_offset(shape_handle, ctx) do
    get_in(ctx, [:shape_position, shape_handle, :latest_offset]) ||
      raise "invalid shape_handle #{shape_handle}"
  end

  defp snapshot_xmin(shape_handle, ctx) do
    get_in(ctx, [:shape_position, shape_handle, :snapshot_xmin]) ||
      raise "invalid shape_handle #{shape_handle}"
  end

  defp lsn(shape_handle, ctx) do
    %{tx_offset: offset} = log_offset(shape_handle, ctx)
    Lsn.from_integer(offset)
  end

  # Block until `pid` is hibernating, then return its armed suspend-timer ref
  # (or nil if none is armed). A consumer hibernates without arming the timer while its
  # snapshotter runs, and arms it at the hibernation after that process's exit wakes it, so
  # only a hibernation with no snapshotter left counts.
  defp await_hibernation(pid, timeout \\ ExUnit.configuration()[:assert_receive_timeout]) do
    poll_until(timeout, fn ->
      case Process.info(pid, :current_function) do
        {:current_function, {:gen_server, :loop_hibernate, _}} ->
          case :sys.get_state(pid) do
            %{snapshotter: nil, suspend_timer: timer} -> {:ok, timer}
            _ -> :retry
          end

        _ ->
          :retry
      end
    end)
  end

  # Repeatedly evaluate `fun` until it returns `{:ok, value}` (returning value)
  # or `timeout` ms elapse (failing the test).
  defp poll_until(timeout, fun) do
    deadline = System.monotonic_time(:millisecond) + timeout
    do_poll_until(deadline, fun)
  end

  defp do_poll_until(deadline, fun) do
    case fun.() do
      {:ok, value} ->
        value

      :retry ->
        if System.monotonic_time(:millisecond) < deadline do
          Process.sleep(50)
          do_poll_until(deadline, fun)
        else
          flunk("poll_until/2 timed out waiting for condition")
        end
    end
  end

  describe "event handling" do
    setup [
      :with_registry,
      :with_in_memory_storage,
      :with_shape_status,
      :with_lsn_tracker,
      :with_persistent_kv,
      :with_status_monitor,
      :with_dynamic_consumer_supervisor,
      :with_noop_publication_manager,
      :with_shape_cleaner
    ]

    setup(ctx) do
      shapes = Map.get(ctx, :shapes, %{@shape_handle1 => @shape1, @shape_handle2 => @shape2})
      shape_position = Map.get(ctx, :shape_position, @shape_position)
      [shape_position: shape_position, shapes: shapes]
    end

    setup(ctx) do
      start_link_supervised!({
        ShapeLogCollector.Supervisor,
        stack_id: ctx.stack_id, persistent_kv: ctx.persistent_kv, inspector: @base_inspector
      })

      ShapeLogCollector.mark_as_ready(ctx.stack_id)

      :ok
    end

    setup(ctx) do
      %{latest_offset: _offset1, snapshot_xmin: xmin1} = shape_status(@shape_handle1, ctx)
      %{latest_offset: _offset2, snapshot_xmin: xmin2} = shape_status(@shape_handle2, ctx)

      storage =
        Support.TestStorage.wrap(ctx.storage, %{
          @shape_handle1 => [
            {:mark_snapshot_as_started, []},
            {:set_pg_snapshot, [%{xmin: xmin1, xmax: xmin1 + 1, xip_list: [xmin1]}]}
          ],
          @shape_handle2 => [
            {:mark_snapshot_as_started, []},
            {:set_pg_snapshot, [%{xmin: xmin2, xmax: xmin2 + 1, xip_list: [xmin2]}]}
          ]
        })

      Electric.StackConfig.put(ctx.stack_id, Electric.ShapeCache.Storage, storage)
      Electric.StackConfig.put(ctx.stack_id, :inspector, @base_inspector)

      patch_shape_status(
        fetch_shape_by_handle: fn _, shape_handle -> Map.fetch(ctx.shapes, shape_handle) end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer)
      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.ShapeCache.ShapeCleaner)

      consumers =
        for {shape_handle, shape} <- ctx.shapes do
          %{latest_offset: _offset} = shape_status(shape_handle, ctx)

          {:ok, consumer} =
            start_supervised(
              {Shapes.Consumer,
               %{
                 shape_handle: shape_handle,
                 stack_id: ctx.stack_id
               }},
              id: {Shapes.Consumer, shape_handle}
            )

          Shapes.Consumer.initialize_shape(consumer, shape, %{action: :create})

          assert_receive {Support.TestStorage, :init_writer!, ^shape_handle, ^shape}

          :started = Consumer.await_snapshot_start(ctx.stack_id, shape_handle)

          consumer
        end

      [consumers: consumers]
    end

    test "appends to log when xid >= xmin", ctx do
      xid = 150
      xmin = snapshot_xmin(@shape_handle1, ctx)
      last_log_offset = log_offset(@shape_handle1, ctx)
      lsn = lsn(@shape_handle1, ctx)
      next_lsn = Lsn.increment(lsn, 1)
      next_log_offset = LogOffset.new(next_lsn, 0)

      ref = make_ref()

      Registry.register(ctx.registry, @shape_handle1, ref)

      txn =
        complete_txn_fragment(xmin, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: last_log_offset
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
      assert_receive {^ref, :new_changes, ^last_log_offset}, @receive_timeout
      assert_receive {Support.TestStorage, :append_to_log!, @shape_handle1, _}
      refute_storage_calls_for_txn_fragment(@shape_handle2)

      txn2 =
        complete_txn_fragment(xid, next_lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: next_log_offset
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn2, ctx.stack_id)
      assert_receive {^ref, :new_changes, ^next_log_offset}, @receive_timeout
      assert_receive {Support.TestStorage, :append_to_log!, @shape_handle1, _}
      refute_storage_calls_for_txn_fragment(@shape_handle2)
    end

    test "correctly writes only relevant changes to multiple shape logs", ctx do
      expected_log_offset = log_offset(@shape_handle1, ctx)
      lsn = lsn(@shape_handle1, ctx)

      change1_offset = expected_log_offset
      change2_offset = LogOffset.increment(expected_log_offset, 1)
      change3_offset = LogOffset.increment(expected_log_offset, 2)

      xid = 150

      ref1 = make_ref()
      ref2 = make_ref()

      Registry.register(ctx.registry, @shape_handle1, ref1)
      Registry.register(ctx.registry, @shape_handle2, ref2)

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.NewRecord{
            relation: {"public", "something else"},
            record: %{"id" => "3"},
            log_offset: change3_offset
          },
          %Changes.NewRecord{
            relation: {"public", "other_table"},
            record: %{"id" => "2"},
            log_offset: change2_offset
          },
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: change1_offset
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      assert_receive {^ref1, :new_changes, ^change1_offset}, @receive_timeout
      assert_receive {^ref2, :new_changes, ^change2_offset}, @receive_timeout

      assert_receive {Support.TestStorage, :append_to_log!, @shape_handle1,
                      [{_offset, _key, _type, serialized_record}]}

      assert %{"value" => %{"id" => "1"}} = Jason.decode!(serialized_record)

      assert_receive {Support.TestStorage, :append_to_log!, @shape_handle2,
                      [{_offset, _key, _type, serialized_record}]}

      assert %{"value" => %{"id" => "2"}} = Jason.decode!(serialized_record)
    end

    @tag shapes: %{
           @shape_handle1 =>
             Shape.new!("public.test_table", where: "id != 1", inspector: @base_inspector),
           @shape_handle2 =>
             Shape.new!("public.test_table", where: "id = 1", inspector: @base_inspector)
         }
    test "doesn't append to log when change is irrelevant for active shapes", ctx do
      xid = 150
      lsn = Lsn.from_string("0/10")
      last_log_offset = LogOffset.new(lsn, 0)

      ref1 = Shapes.Consumer.register_for_changes(ctx.stack_id, @shape_handle1)
      ref2 = Shapes.Consumer.register_for_changes(ctx.stack_id, @shape_handle2)

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: last_log_offset
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      assert_receive {Support.TestStorage, :append_to_log!, @shape_handle2, _}
      refute_storage_calls_for_txn_fragment(@shape_handle1)

      refute_receive {^ref1, :new_changes, _}
      assert_receive {^ref2, :new_changes, _}
    end

    test "handles truncate without appending to log", ctx do
      xid = 150
      lsn = Lsn.from_string("0/10")
      last_log_offset = LogOffset.new(lsn, 0)

      expect_shape_status(remove_shape: {fn _, @shape_handle1, _ -> :ok end, at_least: 1})

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.TruncatedRelation{
            relation: {"public", "test_table"},
            log_offset: last_log_offset
          }
        ])

      assert_consumer_shutdown(ctx.stack_id, @shape_handle1, fn ->
        assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
      end)

      assert_shape_cleanup(@shape_handle1)

      refute_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, @shape_handle2}
    end

    @tag shapes: %{
           @shape_handle1 =>
             Shape.new!("test_table",
               where: "id LIKE 'test'",
               inspector:
                 StubInspector.new(%{
                   {"public", "test_table"} => %{
                     columns: [%{name: "id", type: "text", pk_position: 0}]
                   }
                 })
             )
         }
    test "handles truncate when shape has a where clause", ctx do
      xid = 150
      lsn = Lsn.from_string("0/10")
      last_log_offset = LogOffset.new(lsn, 0)

      expect_shape_status(remove_shape: {fn _, @shape_handle1, _ -> :ok end, at_least: 1})

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.TruncatedRelation{
            relation: {"public", "test_table"},
            log_offset: last_log_offset
          }
        ])

      assert_consumer_shutdown(ctx.stack_id, @shape_handle1, fn ->
        assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
      end)

      refute_storage_calls_for_txn_fragment(@shape_handle1)

      assert_shape_cleanup(@shape_handle1)

      refute_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, @shape_handle2}
    end

    test "notifies listeners of new changes", ctx do
      xid = 150
      lsn = Lsn.from_string("0/10")
      last_log_offset = LogOffset.new(lsn, 0)

      ref = make_ref()
      Registry.register(ctx.registry, @shape_handle1, ref)

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: last_log_offset
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
      assert_receive {^ref, :new_changes, ^last_log_offset}, @receive_timeout
      assert_receive {Support.TestStorage, :append_to_log!, @shape_handle1, _}
    end

    test "does not route relation to shapes if relation didn't change", ctx do
      rel =
        %Relation{
          id: @shape1.root_table_id,
          schema: elem(@shape1.root_table, 0),
          table: elem(@shape1.root_table, 1),
          columns: [%{name: "id", type_oid: {1, 1}}, %{name: "value", type_oid: {2, 1}}]
        }

      ref1 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle1))

      ref2 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle2))

      patch_shape_status(
        remove_shape: fn _, shape_handle, _ ->
          raise "Unexpected call to remove_shape: #{shape_handle}"
        end
      )

      assert :ok = ShapeLogCollector.handle_event(rel, ctx.stack_id)

      Repatch.patch(Electric.Shapes.Filter, :affected_shapes, [mode: :shared], fn
        _, _ ->
          raise "Unexpected call to Filter.affected_shapes/2 for unchanged duplicate relation"
      end)

      assert :ok = ShapeLogCollector.handle_event(rel, ctx.stack_id)

      refute_receive {:DOWN, ^ref1, :process, _, _}
      refute_receive {:DOWN, ^ref2, :process, _, _}
    end

    test "cleans shapes affected by a relation rename", ctx do
      {orig_schema, _} = @shape1.root_table
      cleaned_oid = @shape1.root_table_id

      rel = %Relation{
        id: cleaned_oid,
        schema: orig_schema,
        table: "definitely_different",
        columns: []
      }

      ref1 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle1))

      ref2 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle2))

      # also cleans up inspector cache and shape status cache
      expect_calls(
        Electric.Postgres.Inspector,
        clean: fn ^cleaned_oid, _ -> true end
      )

      expect_shape_status(remove_shape: {fn _, @shape_handle1, _ -> :ok end, at_least: 1})

      assert :ok = ShapeLogCollector.handle_event(rel, ctx.stack_id)

      assert_receive {:DOWN, ^ref1, :process, _, {:shutdown, :cleanup}}
      refute_receive {:DOWN, ^ref2, :process, _, _}

      assert_shape_cleanup(@shape_handle1)
    end

    test "cleans shapes affected by a relation change", ctx do
      ref1 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle1))
      ref2 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle2))

      {orig_schema, orig_table} = @shape1.root_table
      cleaned_oid = @shape1.root_table_id

      rel_before = %Relation{
        id: @shape1.root_table_id,
        schema: orig_schema,
        table: orig_table,
        columns: [%{name: "id", type_oid: {1, 1}}, %{name: "value", type_oid: {2, 1}}]
      }

      assert :ok = ShapeLogCollector.handle_event(rel_before, ctx.stack_id)

      refute_receive {:DOWN, _, :process, _, _}

      rel_changed = %{
        rel_before
        | columns: [%{name: "id", type_oid: {999, 1}}, %{name: "value", type_oid: {2, 1}}],
          affected_columns: ["id"]
      }

      # also cleans up inspector cache and shape status cache
      expect_calls(
        Electric.Postgres.Inspector,
        clean: fn ^cleaned_oid, _ -> true end
      )

      expect_shape_status(remove_shape: {fn _, @shape_handle1, _ -> :ok end, at_least: 1})

      assert :ok = ShapeLogCollector.handle_event(rel_changed, ctx.stack_id)

      assert_receive {:DOWN, ^ref1, :process, _, {:shutdown, :cleanup}}
      refute_receive {:DOWN, ^ref2, :process, _, _}

      assert_shape_cleanup(@shape_handle1)

      refute_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, @shape_handle2}
    end

    test "notifies live listeners when invalidated", ctx do
      ref1 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle1))

      {orig_schema, orig_table} = @shape1.root_table
      cleaned_oid = @shape1.root_table_id

      rel_before = %Relation{
        id: @shape1.root_table_id,
        schema: orig_schema,
        table: orig_table,
        columns: [%{name: "id", type_oid: {1, 1}}, %{name: "value", type_oid: {2, 1}}]
      }

      assert :ok = ShapeLogCollector.handle_event(rel_before, ctx.stack_id)

      refute_receive {:DOWN, _, :process, _, _}

      live_ref = make_ref()
      Registry.register(ctx.registry, @shape_handle1, live_ref)

      rel_changed = %{
        rel_before
        | columns: [%{name: "id", type_oid: {999, 1}}, %{name: "value", type_oid: {2, 1}}],
          affected_columns: ["id"]
      }

      expect_calls(
        Electric.Postgres.Inspector,
        clean: fn cleaned_oid1, _ -> assert cleaned_oid1 == cleaned_oid end
      )

      expect_shape_status(remove_shape: {fn _, @shape_handle1, _ -> :ok end, at_least: 1})

      assert :ok = ShapeLogCollector.handle_event(rel_changed, ctx.stack_id)

      assert_receive {:DOWN, ^ref1, :process, _, {:shutdown, :cleanup}}
      assert_receive {^live_ref, :shape_rotation}
      refute_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, @shape_handle2}
    end

    test "consumer crashing stops affected consumer", ctx do
      ref1 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle1))
      ref2 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle2))

      expect_shape_status(remove_shape: {fn _, @shape_handle1, _ -> :ok end, at_least: 1})

      GenServer.cast(Consumer.whereis(ctx.stack_id, @shape_handle1), :unexpected_cast)

      assert_shape_cleanup(@shape_handle1)

      refute_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, @shape_handle2}

      assert_receive {:DOWN, ^ref1, :process, _, _}
      refute_receive {:DOWN, ^ref2, :process, _, _}
    end

    # A request at offset `now` may hold an offset of a new shape whose snapshot never started,
    # and a snapshot taken anew under its handle would not go on from it.
    test "a retryable snapshot failure before a new shape's snapshot started deletes the shape",
         ctx do
      ref1 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle1))
      ref2 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle2))
      expect_shape_status(remove_shape: {fn _, @shape_handle3, _ -> :ok end, at_least: 1})
      ref3 = start_consumer_failing_to_register(ctx, snapshot_started?: false)

      assert_receive {:DOWN, ^ref3, :process, _, {:shutdown, :cleanup}}
      assert_shape_cleanup(@shape_handle3)
      refute_receive {:DOWN, ^ref1, :process, _, _}
      refute_receive {:DOWN, ^ref2, :process, _, _}
    end

    test "a retryable failure on a restored shape with a complete snapshot suspends it", ctx do
      # The storage marker is still set on a restored shape, and the snapshotter registers the
      # shape with the publication before it looks at that marker. A transient failure there says
      # nothing about the snapshot on disk, which is complete.
      ref = start_consumer_failing_to_register(ctx, snapshot_started?: true)

      assert_receive {:DOWN, ^ref, :process, _, {:shutdown, :suspend}}
      refute_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, @shape_handle3}
    end

    test "a non-retryable snapshot failure still deletes the shape", ctx do
      ref1 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle1))
      ref2 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle2))

      expect_shape_status(remove_shape: {fn _, @shape_handle1, _ -> :ok end, at_least: 1})

      GenServer.cast(
        Consumer.whereis(ctx.stack_id, @shape_handle1),
        {:snapshot_failed, @shape_handle1, Electric.SnapshotError.exited(:some_unexpected_crash)}
      )

      assert_receive {:DOWN, ^ref1, :process, _, {:shutdown, :cleanup}}
      assert_shape_cleanup(@shape_handle1)
      refute_receive {:DOWN, ^ref2, :process, _, _}
    end

    test "a retryable snapshot failure after the snapshot has started still deletes the shape",
         ctx do
      ref1 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle1))
      ref2 = Process.monitor(Consumer.whereis(ctx.stack_id, @shape_handle2))

      # A started-but-incomplete snapshot must not be suspended (the lazy restart would read it
      # as done and serve a snapshot that never completes). The shared setup has this consumer
      # confirm its snapshot, so it has seen the snapshot start.

      expect_shape_status(remove_shape: {fn _, @shape_handle1, _ -> :ok end, at_least: 1})

      GenServer.cast(
        Consumer.whereis(ctx.stack_id, @shape_handle1),
        {:snapshot_failed, @shape_handle1, Electric.SnapshotError.exited(:shutdown)}
      )

      assert_receive {:DOWN, ^ref1, :process, _, {:shutdown, :cleanup}}
      assert_shape_cleanup(@shape_handle1)
      refute_receive {:DOWN, ^ref2, :process, _, _}
    end
  end

  # A consumer hibernates when it goes idle, which is when it arms its suspension if it can.
  # Since OTP 28 a hibernated gen_server waits in its own loop rather than in erlang:hibernate/3.
  defp wait_until_hibernating(pid, timeout \\ ExUnit.configuration()[:assert_receive_timeout]) do
    poll_until(timeout, fn ->
      case Process.info(pid, :current_function) do
        {:current_function, {:erlang, :hibernate, 3}} -> {:ok, :ok}
        {:current_function, {:gen_server, :loop_hibernate, _}} -> {:ok, :ok}
        _ -> :retry
      end
    end)
  end

  # Starts a request waiting on the consumer's snapshot, and returns once the consumer holds it.
  defp await_snapshot_start_async(consumer_pid, stack_id, shape_handle) do
    waiter = Task.async(fn -> Consumer.await_snapshot_start(stack_id, shape_handle) end)

    assert wait_until(fn ->
             :sys.get_state(consumer_pid).initial_snapshot_state.awaiting_snapshot_start != []
           end)

    waiter
  end

  # Starts a consumer whose snapshotter fails to register the shape with the publication, as it
  # does while the publication or connection subsystem restarts, and returns a monitor on it.
  defp start_consumer_failing_to_register(ctx, snapshot_started?: snapshot_started?) do
    if snapshot_started? do
      storage =
        Support.TestStorage.wrap(ctx.storage, %{
          @shape_handle3 => [{:mark_snapshot_as_started, []}]
        })

      Electric.StackConfig.put(ctx.stack_id, Electric.ShapeCache.Storage, storage)
    end

    Repatch.patch(
      Electric.Replication.PublicationManager,
      :add_shape,
      [mode: :shared],
      fn _stack_id, @shape_handle3, _shape -> exit(:shutdown) end
    )

    Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer.Snapshotter)

    {:ok, consumer} =
      start_supervised(
        {Shapes.Consumer, %{shape_handle: @shape_handle3, stack_id: ctx.stack_id}},
        id: {Shapes.Consumer, @shape_handle3}
      )

    ref = Process.monitor(consumer)
    Shapes.Consumer.initialize_shape(consumer, @shape3, %{action: :create})
    ref
  end

  defp attach_log_bound_handler do
    test_pid = self()
    handler_id = {:log_bound_reached, make_ref()}

    :telemetry.attach(
      handler_id,
      [:electric, :shape, :log_bound_reached],
      fn _event, measurements, metadata, _ ->
        send(test_pid, {:log_bound_reached, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)
  end

  defp insert_txn(xid, lsn_int, id) do
    lsn = Lsn.from_integer(lsn_int)

    complete_txn_fragment(xid, lsn, [
      %Changes.NewRecord{
        relation: {"public", "test_table"},
        record: %{"id" => id},
        log_offset: LogOffset.new(lsn, 0)
      }
    ])
  end

  describe "transaction handling with real storage" do
    @describetag :tmp_dir

    setup do
      %{inspector: @base_inspector, pool: nil}
    end

    setup [
      :with_registry,
      :with_pure_file_storage,
      :with_shape_status,
      :with_lsn_tracker,
      :with_log_chunking,
      :with_persistent_kv,
      :with_async_deleter,
      :with_shape_cleaner,
      :with_shape_log_collector,
      :with_noop_publication_manager,
      :with_status_monitor
    ]

    setup(ctx) do
      delay_snapshot_creation? = Map.get(ctx, :delay_snapshot_creation?)
      hold_started_snapshot? = Map.get(ctx, :hold_started_snapshot?)
      test_pid = self()

      patch_snapshotter(fn parent, shape_handle, _shape, %{snapshot_fun: snapshot_fun} ->
        if delay_snapshot_creation? do
          receive do
            {^test_pid, :resume} -> :ok
          end
        end

        pg_snapshot = ctx[:pg_snapshot] || {10, 11, [10]}
        GenServer.cast(parent, {:pg_snapshot_known, shape_handle, pg_snapshot})
        GenServer.cast(parent, {:snapshot_started, shape_handle})

        if hold_started_snapshot? do
          send(test_pid, {:writing_snapshot, self()})

          receive do
            {^test_pid, :finish} -> :ok
            {^test_pid, :fail} -> raise "the snapshot failed"
          end
        end

        snapshot_fun.([])
      end)

      :ok
    end

    setup(ctx) do
      Electric.StackConfig.put(
        ctx.stack_id,
        :shape_hibernate_after,
        Map.get(ctx, :hibernate_after, 10_000)
      )

      Electric.StackConfig.put(
        ctx.stack_id,
        :shape_suspend_after,
        Map.get(ctx, :shape_suspend_after, 60_000)
      )

      :ok
    end

    setup ctx do
      %{consumer_supervisor: consumer_supervisor, shape_cache: shape_cache} =
        Support.ComponentSetup.with_shape_cache(ctx)

      %{
        consumer_supervisor: consumer_supervisor,
        shape_cache: shape_cache
      }
    end

    # The snapshot is written by its own process, which outlives a suspension of its consumer, and
    # its end has no record on disk until its syncs are done: a change that restored the consumer
    # meanwhile reopened the writer on a snapshot it could not tell from an incomplete one.
    @tag hibernate_after: 10, shape_suspend_after: 10
    @tag suspend: true, hold_started_snapshot?: true
    test "a consumer does not suspend while its snapshot is being written", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      assert_receive {:writing_snapshot, snapshotter}
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      # The consumer has gone idle with the snapshot held, and ten suspension periods pass.
      wait_until_hibernating(consumer_pid)
      refute_receive {:DOWN, ^ref, :process, ^consumer_pid, _}, 100

      # The end of the snapshot wakes the consumer, which then suspends.
      snapshotter_ref = Process.monitor(snapshotter)
      send(snapshotter, {self(), :finish})
      assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, :normal}
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}
    end

    # A suspension that came due while the snapshot was written was handled before a failure the
    # snapshot reported after it, and the consumer suspended over a snapshot it had not ended.
    @tag hibernate_after: 10
    @tag suspend: true, hold_started_snapshot?: true
    test "a snapshot that fails behind a due suspension is still cleaned up", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      assert_receive {:writing_snapshot, snapshotter}
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)
      wait_until_hibernating(consumer_pid)

      # The consumer is held while its suspension comes due and the snapshot fails after it.
      :ok = :sys.suspend(consumer_pid)
      send(consumer_pid, :suspend_timeout)
      snapshotter_ref = Process.monitor(snapshotter)
      send(snapshotter, {self(), :fail})
      assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, :normal}
      :ok = :sys.resume(consumer_pid)

      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :cleanup}}
    end

    # A consumer restored while the snapshotter that failed it still held its name could not start
    # another one, and removed the shape.
    @tag suspend: true
    test "a consumer restored before its failed snapshotter has exited snapshots again", ctx do
      test_pid = self()
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      # The consumer suspends once its snapshot is written.
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      send(consumer_pid, {:configure_suspend, 5, 5, 10})
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

      Repatch.patch(Shapes.Consumer.Snapshotter, :terminate, [mode: :shared], fn _reason, state ->
        if state.shape_handle == shape_handle do
          send(test_pid, {:snapshotter_exiting, self()})

          receive do
            {^test_pid, :exit} -> :ok
          end
        end

        :ok
      end)

      # A request restores it, and its snapshotter exits with `:shutdown` once the publication has
      # taken the shape, as it does when a subsystem it calls restarts. Past the admission, the
      # exit is a snapshot failure whatever an admission that fails reports.
      Repatch.patch(Storage, :snapshot_started?, [mode: :shared], fn storage ->
        if Process.get(:"$process_label") == {:snapshotter, shape_handle} do
          send(test_pid, {:checking_snapshot, self()})

          receive do
            {^test_pid, :fail} -> exit(:shutdown)
          end
        else
          Repatch.real(Storage.snapshot_started?(storage))
        end
      end)

      {:ok, consumer_pid} = ShapeCache.start_consumer_for_handle(shape_handle, ctx.stack_id)
      ref = Process.monitor(consumer_pid)
      assert_receive {:checking_snapshot, failed_snapshotter}
      send(failed_snapshotter, {test_pid, :fail})
      assert_receive {:snapshotter_exiting, ^failed_snapshotter}
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

      # The next request restores the consumer while the failed snapshotter is still exiting.
      # The catalog holds the first snapshot's start, so only the restored consumer tells whether
      # its own snapshotter found the snapshot.
      Repatch.restore(Storage, :snapshot_started?, 1, mode: :shared)
      {:ok, consumer_pid} = ShapeCache.start_consumer_for_handle(shape_handle, ctx.stack_id)
      ref = Process.monitor(consumer_pid)

      assert :started = GenServer.call(consumer_pid, :await_snapshot_start)
      assert_receive {:snapshotter_exiting, snapshotter}
      assert Process.alive?(failed_snapshotter)

      for pid <- [failed_snapshotter, snapshotter], do: send(pid, {test_pid, :exit})
      refute_receive {:DOWN, ^ref, :process, ^consumer_pid, _}
      assert ShapeCache.ShapeStatus.has_shape_handle?(ctx.stack_id, shape_handle)
    end

    # A held admission is retried by a snapshotter the consumer starts later, which writes the
    # snapshot. The consumer waited for the exit of its first snapshotter only, and suspended while
    # the retried one was writing.
    @tag hibernate_after: 10, shape_suspend_after: 10
    @tag suspend: true, hold_started_snapshot?: true
    test "a consumer does not suspend while the snapshot of a retried admission is written",
         ctx do
      held = :atomics.new(1, [])

      Repatch.patch(
        Electric.Replication.PublicationManager,
        :add_shape,
        [mode: :shared],
        fn _stack_id, _shape_handle, _shape ->
          if :atomics.compare_exchange(held, 1, 0, 1) == :ok,
            do: {:error, Electric.SnapshotError.publication_admission_pending()},
            else: :ok
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer.Snapshotter)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      assert_receive {:writing_snapshot, snapshotter}, 5_000
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      # Ten suspension periods pass with the retried snapshot held, and the consumer goes idle.
      refute_receive {:DOWN, ^ref, :process, ^consumer_pid, _}, 100
      wait_until_hibernating(consumer_pid)

      snapshotter_ref = Process.monitor(snapshotter)
      send(snapshotter, {self(), :finish})
      assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, :normal}
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}
    end

    # A restored shape whose snapshot started but whose snapshot position is not known suspends when
    # its admission fails, as it does when its snapshot fails, and the snapshotter that reported the
    # failure kept its name while it exited: the consumer restored meanwhile could not start its own.
    @tag suspend: true
    test "a consumer restored before the snapshotter of a failed admission has exited snapshots again",
         ctx do
      test_pid = self()
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      send(consumer_pid, {:configure_suspend, 5, 5, 10})
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

      Repatch.patch(Shapes.Consumer.Snapshotter, :terminate, [mode: :shared], fn _reason, state ->
        if state.shape_handle == shape_handle do
          send(test_pid, {:snapshotter_exiting, self()})

          receive do
            {^test_pid, :exit} -> :ok
          end
        end

        :ok
      end)

      failed = :atomics.new(1, [])

      Repatch.patch(
        Electric.Replication.PublicationManager,
        :add_shape,
        [mode: :shared],
        fn _stack_id, ^shape_handle, _shape ->
          if :atomics.compare_exchange(failed, 1, 0, 1) == :ok, do: exit(:shutdown), else: :ok
        end
      )

      Repatch.patch(Storage, :fetch_pg_snapshot, [mode: :shared], fn _storage -> {:ok, nil} end)
      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer)
      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer.Snapshotter)

      # A request restores the consumer and its admission fails, as it does when the publication
      # subsystem restarts.
      {:ok, consumer_pid} = ShapeCache.start_consumer_for_handle(shape_handle, ctx.stack_id)
      ref = Process.monitor(consumer_pid)
      assert_receive {:snapshotter_exiting, failed_snapshotter}
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

      # The next request restores it while the failed snapshotter is still exiting.
      Repatch.restore(Storage, :fetch_pg_snapshot, 1, mode: :shared)
      {:ok, consumer_pid} = ShapeCache.start_consumer_for_handle(shape_handle, ctx.stack_id)
      ref = Process.monitor(consumer_pid)

      assert :started = GenServer.call(consumer_pid, :await_snapshot_start)
      assert_receive {:snapshotter_exiting, snapshotter}
      assert Process.alive?(failed_snapshotter)

      for pid <- [failed_snapshotter, snapshotter], do: send(pid, {test_pid, :exit})
      refute_receive {:DOWN, ^ref, :process, ^consumer_pid, _}
      assert ShapeCache.ShapeStatus.has_shape_handle?(ctx.stack_id, shape_handle)
    end

    test "duplicate transaction handling is idempotent", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      xid = 11
      lsn = Lsn.from_integer(10)

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(lsn, 0)
          },
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "2"},
            log_offset: LogOffset.new(lsn, 2)
          }
        ])

      consumer_pid = Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
      shape_storage = Storage.for_shape(shape_handle, ctx.storage)
      enable_storage_tracer_for(consumer_pid)

      # The event is a transaction fragment containing the entire transaction, therefore
      # we expect a single Storage.append_to_log!() call for it.
      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      assert [
               {Storage, :append_to_log!,
                [
                  [
                    {_, ~s'"public"."test_table"/"1"', :insert, _},
                    {_, ~s'"public"."test_table"/"2"', :insert, _}
                  ],
                  _
                ]}
             ] = Support.Trace.collect_traced_calls()

      last_log_offset = LogOffset.new(lsn, 2)
      assert_receive {^ref, :new_changes, ^last_log_offset}

      assert [op1, op2] =
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      # If we encounter & store the same transaction, no new storage calls are expected.
      # In fact, ShapeLogCollector will simply drop this txn since it's already seen its offset before.
      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      assert [] == Support.Trace.collect_traced_calls()

      # We should not re-process the same transaction
      refute_receive {^ref, :new_changes, _}

      assert [op1, op2] ==
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)
    end

    test "skips an already-applied transaction replayed past a fresh log collector", ctx do
      # Simulates a restart: the persistent replication slot replays a transaction
      # the consumer has already applied and persisted. A freshly-started
      # ShapeLogCollector hasn't seen the offset, so (unlike the test above) it
      # won't drop it — the consumer itself must skip it, because its restored
      # `latest_offset` is already at/past the transaction. Otherwise the fragment
      # is re-written to the log (duplicating ops) and re-notified to dependent
      # materializers, which re-apply it and crash.
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      xid = 11
      lsn = Lsn.from_integer(10)

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(lsn, 0)
          }
        ])

      consumer_pid = Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      # First delivery: applied normally, advancing the consumer's latest_offset.
      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
      last_log_offset = LogOffset.new(lsn, 0)
      assert_receive {^ref, :new_changes, ^last_log_offset}

      assert [op1] =
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      # Replay the same, already-applied transaction straight to the consumer,
      # bypassing the collector's own offset de-dup (as happens on restart with a
      # fresh collector). The consumer must skip it: no storage write, no
      # notification, log unchanged.
      enable_storage_tracer_for(consumer_pid)

      assert :ok =
               GenServer.call(
                 Shapes.Consumer.name(ctx.stack_id, shape_handle),
                 {:handle_event, txn, Electric.Telemetry.OpenTelemetry.get_current_context()},
                 :infinity
               )

      assert [] == Support.Trace.collect_traced_calls()
      refute_receive {^ref, :new_changes, _}

      assert [op1] ==
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)
    end

    test "duplicate txn fragment handling is idempotent", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      xid = 11
      lsn = Lsn.from_integer(10)

      [f1, f2, f3, f4] =
        txn_fragments(xid, lsn, [
          %{
            has_begin?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "1"},
                log_offset: LogOffset.new(lsn, 0)
              },
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "2"},
                log_offset: LogOffset.new(lsn, 2)
              }
            ]
          },
          %{
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "3"},
                log_offset: LogOffset.new(lsn, 4)
              }
            ]
          },
          %{
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "4"},
                log_offset: LogOffset.new(lsn, 6)
              }
            ]
          },
          %{
            has_commit?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "5"},
                log_offset: LogOffset.new(lsn, 8)
              }
            ]
          }
        ])

      consumer_pid = Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
      enable_storage_tracer_for(consumer_pid)

      assert :ok = ShapeLogCollector.handle_event(f1, ctx.stack_id)

      assert [
               {Storage, :append_fragment_to_log!,
                [
                  [
                    {_, ~s'"public"."test_table"/"1"', :insert, _},
                    {_, ~s'"public"."test_table"/"2"', :insert, _}
                  ],
                  _
                ]}
             ] = Support.Trace.collect_traced_calls()

      # Repeat and observe idempotency
      assert :ok = ShapeLogCollector.handle_event(f1, ctx.stack_id)
      assert [] == Support.Trace.collect_traced_calls()

      assert :ok = ShapeLogCollector.handle_event(f2, ctx.stack_id)
      assert :ok = ShapeLogCollector.handle_event(f3, ctx.stack_id)

      assert [
               {Storage, :append_fragment_to_log!,
                [[{_, ~s'"public"."test_table"/"3"', :insert, _}], _]},
               {Storage, :append_fragment_to_log!,
                [[{_, ~s'"public"."test_table"/"4"', :insert, _}], _]}
             ] = Support.Trace.collect_traced_calls()

      # Repeat and observe idempotency
      assert :ok = ShapeLogCollector.handle_event(f2, ctx.stack_id)
      assert :ok = ShapeLogCollector.handle_event(f3, ctx.stack_id)
      assert [] == Support.Trace.collect_traced_calls()

      assert :ok = ShapeLogCollector.handle_event(f4, ctx.stack_id)

      assert [
               {Storage, :append_fragment_to_log!,
                [[{_, ~s'"public"."test_table"/"5"', :insert, _}], _]},
               {Storage, :signal_txn_commit!, [^xid, _]}
             ] = Support.Trace.collect_traced_calls()

      last_log_offset = LogOffset.new(lsn, 8)
      assert_receive {^ref, :new_changes, ^last_log_offset}

      # Repeat and observe idempotency
      assert :ok = ShapeLogCollector.handle_event(f4, ctx.stack_id)
      assert [] == Support.Trace.collect_traced_calls()
      refute_receive {^ref, :new_changes, _}
    end

    test "skips an already-applied multi-fragment transaction replayed past a fresh log collector",
         ctx do
      # Multi-fragment variant of "skips an already-applied transaction replayed
      # past a fresh log collector". On restart the persistent slot can replay a
      # multi-statement transaction the consumer has already applied. This drives
      # the offset-dedup on the multi-fragment path (BEGIN / middle / COMMIT
      # fragments), not the single-fragment fast path — the consumer must skip
      # every fragment without re-writing or re-notifying.
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      xid = 11
      lsn = Lsn.from_integer(10)

      [f1, f2, f3] =
        txn_fragments(xid, lsn, [
          %{
            has_begin?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "1"},
                log_offset: LogOffset.new(lsn, 0)
              }
            ]
          },
          %{
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "2"},
                log_offset: LogOffset.new(lsn, 2)
              }
            ]
          },
          %{
            has_commit?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "3"},
                log_offset: LogOffset.new(lsn, 4)
              }
            ]
          }
        ])

      consumer_pid = Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      # First delivery via the collector: applied normally, advancing latest_offset
      # to the commit offset.
      Enum.each([f1, f2, f3], &assert(:ok = ShapeLogCollector.handle_event(&1, ctx.stack_id)))

      commit_offset = LogOffset.new(lsn, 4)
      assert_receive {^ref, :new_changes, ^commit_offset}

      assert [_, _, _] =
               ops =
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      # Replay every fragment straight to the consumer, bypassing the collector's
      # offset de-dup (as on restart with a fresh collector). The consumer's restored
      # latest_offset is already at the commit, so all fragments — including the
      # BEGIN fragment, which now skips without ever setting up `pending_txn` — must
      # be skipped: no storage writes, no notification, log unchanged.
      enable_storage_tracer_for(consumer_pid)

      Enum.each([f1, f2, f3], fn f ->
        assert :ok =
                 GenServer.call(
                   Shapes.Consumer.name(ctx.stack_id, shape_handle),
                   {:handle_event, f, Electric.Telemetry.OpenTelemetry.get_current_context()},
                   :infinity
                 )
      end)

      assert [] == Support.Trace.collect_traced_calls()
      refute_receive {^ref, :new_changes, _}

      assert ops ==
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)
    end

    test "skips a replayed transaction whose last change for the shape is in an earlier fragment",
         ctx do
      # The shape's offset after a transaction is its own last change in it, not the
      # transaction's last offset. When that change sits in an early fragment of a large
      # transaction, a replay ends that fragment at or below the offset and the later ones
      # above it. Every fragment must still be skipped, and the consumer must not crash.
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape3, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      xid = 11
      lsn = Lsn.from_integer(10)

      fragments =
        txn_fragments(xid, lsn, [
          %{
            has_begin?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "1"},
                log_offset: LogOffset.new(lsn, 0)
              }
            ]
          },
          %{
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "2"},
                log_offset: LogOffset.new(lsn, 2)
              }
            ]
          },
          %{
            has_commit?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "3"},
                log_offset: LogOffset.new(lsn, 4)
              }
            ]
          }
        ])

      consumer_pid = Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      Enum.each(fragments, &assert(:ok = ShapeLogCollector.handle_event(&1, ctx.stack_id)))

      # only the first fragment's change matches `id = 1`
      shape_offset = LogOffset.new(lsn, 0)
      assert_receive {^ref, :new_changes, ^shape_offset}
      assert {:ok, ^shape_offset} = Storage.fetch_latest_offset(shape_storage)

      assert [_] =
               ops =
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      enable_storage_tracer_for(consumer_pid)

      Enum.each(fragments, fn f ->
        assert :ok =
                 GenServer.call(
                   Shapes.Consumer.name(ctx.stack_id, shape_handle),
                   {:handle_event, f, Electric.Telemetry.OpenTelemetry.get_current_context()},
                   :infinity
                 )
      end)

      assert [] == Support.Trace.collect_traced_calls()
      refute_receive {^ref, :new_changes, _}

      assert ops ==
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)
    end

    @tag pg_snapshot: {10, 13, [10, 12]},
         delay_snapshot_creation?: true,
         with_pure_file_storage_opts: [flush_period: 1]
    test "transactions are buffered until snapshot xmin is known", ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      assert_receive {:snapshot, ^shape_handle, snapshotter_pid}

      lsn1 = Lsn.from_integer(9)
      lsn2 = Lsn.from_integer(10)
      lsn3 = Lsn.from_integer(11)
      lsn4 = Lsn.from_integer(12)
      lsn5 = Lsn.from_integer(13)

      # This transaction will be considered flushed because its xid < snapshot's xmin
      txn1 =
        complete_txn_fragment(9, lsn1, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(lsn1, 0)
          },
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "2"},
            log_offset: LogOffset.new(lsn1, 2)
          }
        ])

      # This transaction will be written to storage because its xid is in snapshot's xip_list
      txn2 =
        complete_txn_fragment(10, lsn2, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "3"},
            log_offset: LogOffset.new(lsn2, 0)
          },
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "4"},
            log_offset: LogOffset.new(lsn2, 2)
          }
        ])

      # This transaction will be considered flushed because its xid > snapshot's xmin but it's not in xip_list
      txn3 =
        complete_txn_fragment(11, lsn3, [
          %Changes.UpdatedRecord{
            key: ~s'"public"."test_table"/"1"',
            relation: {"public", "test_table"},
            old_record: %{"id" => "1"},
            record: %{"id" => "1", "ha" => "ha"},
            log_offset: LogOffset.new(lsn3, 0)
          }
        ])

      # This transaction will be written to storage because its xid is in snapshot's xip_list
      txn4 =
        complete_txn_fragment(12, lsn4, [
          %Changes.DeletedRecord{
            relation: {"public", "test_table"},
            old_record: %{"id" => "3"},
            log_offset: LogOffset.new(lsn4, 0)
          }
        ])

      # This transaction will be written to storage (with no filtering applied) because its xid >= snapshot's xmax
      txn5 =
        complete_txn_fragment(13, lsn5, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "5"},
            log_offset: LogOffset.new(lsn5, 0)
          }
        ])

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      consumer_pid = Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
      enable_storage_tracer_for(consumer_pid)

      Enum.each([txn1, txn2, txn3, txn4, txn5], fn txn ->
        assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
      end)

      # No storage calls and no new changes at this point because the consumer process does not yet have snapshot info.
      assert [] == Support.Trace.collect_traced_calls()
      refute_receive {^ref, :new_changes, _}
      refute_receive {:flush_boundary_updated, _}

      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      assert [] ==
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      # Make the actual snapshot
      send(snapshotter_pid, {self(), :resume})
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      # Verify storage calls and new change notifications
      last_log_offset_txn2 = LogOffset.new(lsn2, 2)
      assert_receive {^ref, :new_changes, ^last_log_offset_txn2}
      last_log_offset_txn4 = LogOffset.new(lsn4, 0)
      assert_receive {^ref, :new_changes, ^last_log_offset_txn4}
      last_log_offset_txn5 = LogOffset.new(lsn5, 0)
      assert_receive {^ref, :new_changes, ^last_log_offset_txn5}
      refute_receive {^ref, :new_changes, _}

      assert [
               {Storage, :append_to_log!, [log_items_txn2, _]},
               {Storage, :append_to_log!, [log_items_txn4, _]},
               {Storage, :append_to_log!, [log_items_txn5, _]}
             ] = Support.Trace.collect_traced_calls()

      traced_log_items =
        Stream.concat([log_items_txn2, log_items_txn4, log_items_txn5])
        |> Enum.map(fn {_log_offset, _key, _op, json} -> Jason.decode!(json) end)

      assert 4 == length(traced_log_items)

      assert traced_log_items ==
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      # Verify that the last transaction is successfully flushed and the replication client can confirm its offset
      tx_offset = last_log_offset_txn5.tx_offset
      assert_receive {:flush_boundary_updated, ^tx_offset}
    end

    @tag delay_snapshot_creation?: true,
         with_pure_file_storage_opts: [flush_period: 1]
    test "transaction fragments are buffered until snapshot xmin is known", ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      assert_receive {:snapshot, ^shape_handle, snapshotter_pid}

      xid1 = 90
      lsn1 = Lsn.from_integer(9)

      xid2 = 100
      lsn2 = Lsn.from_integer(10)

      txn1_fragments =
        txn_fragments(xid1, lsn1, [
          %{
            has_begin?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "1"},
                log_offset: LogOffset.new(lsn1, 0)
              },
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "2"},
                log_offset: LogOffset.new(lsn1, 2)
              }
            ]
          },
          %{
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "3"},
                log_offset: LogOffset.new(lsn1, 4)
              }
            ]
          },
          %{
            has_commit?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "4"},
                log_offset: LogOffset.new(lsn1, 6)
              }
            ]
          }
        ])

      txn2_fragments =
        txn_fragments(xid2, lsn2, [
          %{
            has_begin?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "5"},
                log_offset: LogOffset.new(lsn2, 0)
              },
              %Changes.UpdatedRecord{
                relation: {"public", "test_table"},
                old_record: %{"id" => "1"},
                record: %{"id" => "1", "foo" => "bar"},
                log_offset: LogOffset.new(lsn2, 2),
                changed_columns: MapSet.new(["foo"])
              }
            ]
          },
          %{
            changes: [
              %Changes.UpdatedRecord{
                relation: {"public", "test_table"},
                old_record: %{"id" => "3"},
                record: %{"id" => "3", "another" => "update"},
                log_offset: LogOffset.new(lsn2, 4),
                changed_columns: MapSet.new(["another"])
              }
            ]
          },
          %{
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "6"},
                log_offset: LogOffset.new(lsn2, 6)
              }
            ]
          },
          %{
            has_commit?: true,
            changes: [
              %Changes.DeletedRecord{
                relation: {"public", "test_table"},
                old_record: %{"id" => "2"},
                log_offset: LogOffset.new(lsn2, 8)
              }
            ]
          }
        ])

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      consumer_pid = Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
      enable_storage_tracer_for(consumer_pid)

      Enum.each(txn1_fragments, fn fragment ->
        assert :ok = ShapeLogCollector.handle_event(fragment, ctx.stack_id)
      end)

      [txn2_f1, txn2_f2, txn2_f3, txn2_f4] = txn2_fragments
      assert :ok = ShapeLogCollector.handle_event(txn2_f1, ctx.stack_id)
      assert :ok = ShapeLogCollector.handle_event(txn2_f2, ctx.stack_id)

      # No storage calls and no new changes at this point because the consumer process does not yet have snapshot info.
      assert [] == Support.Trace.collect_traced_calls()

      refute_receive {^ref, :new_changes, _}
      refute_receive {:flush_boundary_updated, _}

      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      assert [] ==
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      # The latest storage offset is the initial value since no snapshot has been written yet
      assert {:ok, LogOffset.last_before_real_offsets()} ==
               Storage.fetch_latest_offset(shape_storage)

      # Make the actual snapshot
      send(snapshotter_pid, {self(), :resume})
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      # Observe that the first txn gets written to storage and flushed, but the second one is still in progress.
      last_log_offset = LogOffset.new(lsn1, 6)
      assert_receive {^ref, :new_changes, ^last_log_offset}

      assert [
               # 1st txn
               {Storage, :append_fragment_to_log!,
                [
                  [
                    {_, ~s'"public"."test_table"/"1"', :insert, _},
                    {_, ~s'"public"."test_table"/"2"', :insert, _}
                  ] = log_items1,
                  _
                ]},
               {Storage, :append_fragment_to_log!,
                [[{_, ~s'"public"."test_table"/"3"', :insert, _}] = log_items2, _]},
               {Storage, :append_fragment_to_log!,
                [[{_, ~s'"public"."test_table"/"4"', :insert, _}] = log_items3, _]},
               {Storage, :signal_txn_commit!, [^xid1, _]},
               # 2nd txn, incomplete
               {Storage, :append_fragment_to_log!,
                [
                  [
                    {_, ~s'"public"."test_table"/"5"', :insert, _},
                    {_, ~s'"public"."test_table"/"1"', :update, _}
                  ] = log_items_txn2_1,
                  _
                ]},
               {Storage, :append_fragment_to_log!,
                [[{_, ~s'"public"."test_table"/"3"', :update, _}] = log_items_txn2_2, _]}
             ] = Support.Trace.collect_traced_calls()

      traced_log_items =
        Stream.concat([log_items1, log_items2, log_items3])
        |> Enum.map(fn {_log_offset, _key, _op, json} -> Jason.decode!(json) end)

      assert 4 == length(traced_log_items)

      assert traced_log_items ==
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      assert {:ok, last_log_offset} == Storage.fetch_latest_offset(shape_storage)

      # Feed the remaining txn2 fragments to the consumer and observe the 2nd transaction getting flushed
      assert :ok = ShapeLogCollector.handle_event(txn2_f3, ctx.stack_id)

      # 2nd txn is still not visible in storage
      assert [] == get_log_items_from_storage(last_log_offset, shape_storage)

      assert :ok = ShapeLogCollector.handle_event(txn2_f4, ctx.stack_id)

      last_log_offset = LogOffset.new(lsn2, 8)
      assert_receive {^ref, :new_changes, ^last_log_offset}

      tx_offset = last_log_offset.tx_offset
      assert_receive {:flush_boundary_updated, ^tx_offset}

      assert [
               {Storage, :append_fragment_to_log!,
                [[{_, ~s'"public"."test_table"/"6"', :insert, _}] = log_items_txn2_3, _]},
               {Storage, :append_fragment_to_log!,
                [[{_, ~s'"public"."test_table"/"2"', :delete, _}] = log_items_txn2_4, _]},
               {Storage, :signal_txn_commit!, [^xid2, _]}
             ] = Support.Trace.collect_traced_calls()

      traced_log_items =
        Stream.concat([log_items_txn2_1, log_items_txn2_2, log_items_txn2_3, log_items_txn2_4])
        |> Enum.map(fn {_log_offset, _key, _op, json} -> Jason.decode!(json) end)

      assert 5 == length(traced_log_items)

      assert traced_log_items ==
               get_log_items_from_storage(LogOffset.new(lsn1, 6), shape_storage)

      assert {:ok, last_log_offset} == Storage.fetch_latest_offset(shape_storage)
    end

    @tag pg_snapshot: {10, 13, [10]},
         with_pure_file_storage_opts: [flush_period: 1]
    test "fragments that belong to transactions already included in the snapshot are skipped",
         ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      lsn1 = Lsn.from_integer(9)
      lsn2 = Lsn.from_integer(10)
      lsn3 = Lsn.from_integer(11)

      # Txn 1 (xid=9 < xmin=10): will be considered flushed, all fragments skipped
      txn1_fragments =
        txn_fragments(9, lsn1, [
          %{
            has_begin?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "1"},
                log_offset: LogOffset.new(lsn1, 0)
              },
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "2"},
                log_offset: LogOffset.new(lsn1, 2)
              }
            ]
          },
          %{
            has_commit?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "3"},
                log_offset: LogOffset.new(lsn1, 4)
              }
            ]
          }
        ])

      # Txn 2 (xid=10 in xip_list): will be written to storage
      txn2_fragments =
        txn_fragments(10, lsn2, [
          %{
            has_begin?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "10"},
                log_offset: LogOffset.new(lsn2, 0)
              }
            ]
          },
          %{
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "11"},
                log_offset: LogOffset.new(lsn2, 2)
              }
            ]
          },
          %{
            has_commit?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "12"},
                log_offset: LogOffset.new(lsn2, 4)
              }
            ]
          }
        ])

      # Txn 3 (xid=11, >= xmin but not in xip_list): will be considered flushed
      txn3_fragments =
        txn_fragments(11, lsn3, [
          %{
            has_begin?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "20"},
                log_offset: LogOffset.new(lsn3, 0)
              }
            ]
          },
          %{
            has_commit?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "21"},
                log_offset: LogOffset.new(lsn3, 2)
              }
            ]
          }
        ])

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      consumer_pid = Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
      enable_storage_tracer_for(consumer_pid)

      # Send all fragments before snapshot is known - they should be buffered
      Enum.each(txn1_fragments ++ txn2_fragments ++ txn3_fragments, fn frag ->
        assert :ok = ShapeLogCollector.handle_event(frag, ctx.stack_id)
      end)

      # Verify storage calls
      # Only txn2 (xid=10, in xip_list) should be written to storage
      # txn1 (xid=9 < xmin) and txn3 (xid=11, not in xip_list) should be skipped
      txn2_offset1 = LogOffset.new(lsn2, 0)
      txn2_offset2 = LogOffset.new(lsn2, 2)
      txn2_offset3 = LogOffset.new(lsn2, 4)

      assert [
               {Storage, :append_fragment_to_log!,
                [[{^txn2_offset1, ~s'"public"."test_table"/"10"', :insert, _}], _]},
               {Storage, :append_fragment_to_log!,
                [[{^txn2_offset2, ~s'"public"."test_table"/"11"', :insert, _}], _]},
               {Storage, :append_fragment_to_log!,
                [[{^txn2_offset3, ~s'"public"."test_table"/"12"', :insert, _}], _]},
               {Storage, :signal_txn_commit!, [10, _]}
             ] = Support.Trace.collect_traced_calls()

      last_log_offset = txn2_offset3
      assert_receive {^ref, :new_changes, ^last_log_offset}
      refute_receive {^ref, :new_changes, _}

      # Verify the shape log only contains txn2's records
      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      assert [
               %{"key" => ~s'"public"."test_table"/"10"', "value" => %{"id" => "10"}},
               %{"key" => ~s'"public"."test_table"/"11"', "value" => %{"id" => "11"}},
               %{
                 "key" => ~s'"public"."test_table"/"12"',
                 "value" => %{"id" => "12"},
                 "headers" => %{"last" => true}
               }
             ] = get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      # Verify flush boundary is updated to the last transaction's offset
      # txn3 (lsn3) is the last transaction processed, even though it was skipped
      tx_offset = Lsn.to_integer(lsn3)
      assert_receive {:flush_boundary_updated, ^tx_offset}
    end

    test "restarting a consumer doesn't lower the last known offset when only snapshot is present",
         ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      assert {_, offset1} = ShapeCache.resolve_shape_handle(shape_handle, @shape1, ctx.stack_id)
      assert offset1 == LogOffset.last_before_real_offsets()

      ref = ctx.consumer_supervisor |> GenServer.whereis() |> Process.monitor()
      # Stop the consumer and the shape cache server to simulate a restart
      stop_supervised!(ctx.consumer_supervisor)
      assert_receive {:DOWN, ^ref, :process, _pid, _reason}

      shape_cache_pid = ctx.stack_id |> ShapeCache.name() |> GenServer.whereis()
      assert is_pid(shape_cache_pid)
      ref = Process.monitor(shape_cache_pid)
      stop_supervised!(ctx.shape_cache)
      assert_receive {:DOWN, ^ref, :process, _pid, _reason}

      stop_supervised!("shape_task_supervisor")

      # Restart the shape cache and the consumers
      Support.ComponentSetup.with_shape_cache(ctx)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)
      assert {_, offset2} = ShapeCache.resolve_shape_handle(shape_handle, @shape1, ctx.stack_id)

      assert LogOffset.compare(offset2, offset1) != :lt
    end

    @tag with_pure_file_storage_opts: [flush_period: 50]
    test "should correctly normalize a flush boundary to txn", ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape3, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      lsn = Lsn.from_integer(10)

      txn =
        complete_txn_fragment(10, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(lsn, 2)
          },
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "21"},
            log_offset: LogOffset.new(lsn, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      assert_receive {:flush_boundary_updated, 10}
    end

    test "acks a transaction ending in a key change once its insert half is durable", ctx do
      register_as_replication_client(ctx.stack_id)
      shape = Shape.new!("public.test_table", inspector: @base_inspector, replica: :full)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(shape, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)
      large = String.duplicate("x", 80_000)

      insert =
        complete_txn_fragment(20, Lsn.from_integer(300), [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "2", "value" => large},
            log_offset: LogOffset.new(300, 0)
          }
        ])

      key_change =
        complete_txn_fragment(21, Lsn.from_integer(400), [
          %Changes.UpdatedRecord{
            relation: {"public", "test_table"},
            old_record: %{"id" => "2", "value" => large},
            record: %{"id" => "3", "value" => "moved"},
            changed_columns: MapSet.new(["id", "value"]),
            log_offset: LogOffset.new(400, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(insert, ctx.stack_id)
      assert_receive {:flush_boundary_updated, 300}

      assert :ok = ShapeLogCollector.handle_event(key_change, ctx.stack_id)
      refute_receive {:flush_boundary_updated, 400}
      assert_receive {:flush_boundary_updated, 400}
    end

    @tag pg_snapshot: {10, 15, [12]}
    test "should notify txns skipped because of xmin/xip as flushed", ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      lsn1 = Lsn.from_integer(300)
      lsn2 = Lsn.from_integer(301)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      txn =
        complete_txn_fragment(2, lsn1, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "21"},
            log_offset: LogOffset.new(lsn1, 0)
          }
        ])

      txn2 =
        complete_txn_fragment(11, lsn2, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "21"},
            log_offset: LogOffset.new(lsn2, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
      assert :ok = ShapeLogCollector.handle_event(txn2, ctx.stack_id)

      assert_receive {:flush_boundary_updated, 300}
      assert_receive {:flush_boundary_updated, 301}
    end

    # A removal whose catalog write a crash lost leaves the catalog with the shape and its storage
    # without it, as does a crash that takes the directory before it is synced. A directory
    # removed under the running stack leaves the snapshot cached over it as well.
    for {loss, message} <- [
          cleanup: "has a started snapshot in the catalog and none in storage",
          directory_removed: "has lost its files while its snapshot is still cached"
        ] do
      @tag hibernate_after: 10, shape_suspend_after: 10
      @tag suspend: true
      test "a restored shape whose storage is gone (#{loss}) is removed, not rebuilt under its handle",
           ctx do
        register_as_replication_client(ctx.stack_id)
        {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
        consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
        ref = Process.monitor(consumer_pid)
        assert_receive {:snapshot, ^shape_handle, snapshotter}
        snapshotter_ref = Process.monitor(snapshotter)
        :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

        # Gone, so the restart below cannot fail on its name.
        assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, reason}
                       when reason in [:normal, :noproc]

        assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

        case unquote(loss) do
          :cleanup ->
            :ok = Storage.cleanup!(ctx.storage, shape_handle)

          :directory_removed ->
            ctx.stack_id
            |> Storage.opt_for_stack(:base_path)
            |> Electric.ShapeCache.PureFileStorage.shape_data_dir(shape_handle)
            |> File.rm_rf!()
        end

        # A transaction for the shape restores its consumer.
        lsn = Lsn.from_integer(300)

        log =
          ExUnit.CaptureLog.capture_log(fn ->
            assert :ok =
                     ShapeLogCollector.handle_event(
                       complete_txn_fragment(2, lsn, [
                         %Changes.NewRecord{
                           relation: {"public", "test_table"},
                           record: %{"id" => "21"},
                           log_offset: LogOffset.new(lsn, 0)
                         }
                       ]),
                       ctx.stack_id
                     )

            assert_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
          end)

        assert log =~ unquote(message)
      end
    end

    # A removal, an expiry say, that takes the row after a restore read it finds no consumer to
    # stop and removes the files. The restore must not create the storage anew under the handle.
    @tag hibernate_after: 10, shape_suspend_after: 10
    @tag suspend: true
    test "a shape removed while a restore starts its consumer is not created anew", ctx do
      register_as_replication_client(ctx.stack_id)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      assert_receive {:snapshot, ^shape_handle, snapshotter}
      snapshotter_ref = Process.monitor(snapshotter)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      # Gone, so the restart below cannot fail on its name.
      assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, reason}
                     when reason in [:normal, :noproc]

      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

      shape_dir =
        ctx.stack_id
        |> Storage.opt_for_stack(:base_path)
        |> Electric.ShapeCache.PureFileStorage.shape_data_dir(shape_handle)

      assert File.dir?(shape_dir)
      stack_id = ctx.stack_id
      removed = :atomics.new(1, [])

      Repatch.patch(
        Electric.ShapeCache.ShapeStatus,
        :fetch_shape_by_handle,
        [mode: :shared],
        fn ^stack_id, ^shape_handle = handle ->
          read =
            Repatch.real(Electric.ShapeCache.ShapeStatus.fetch_shape_by_handle(stack_id, handle))

          if :atomics.compare_exchange(removed, 1, 0, 1) == :ok do
            Electric.ShapeCache.ShapeCleaner.remove_shape(stack_id, handle)
          end

          read
        end
      )

      Repatch.allow(self(), GenServer.whereis(ShapeCache.name(ctx.stack_id)))
      test_pid = self()
      held = :atomics.new(1, [])

      # Held as it starts, before any check, until the test monitors it: a consumer that exited
      # first left the monitor `:noproc`, which hid the reason it exited with.
      Repatch.patch(Storage, :for_stack, [mode: :shared], fn stack ->
        if Process.get(:"$initial_call") == {Electric.Shapes.Consumer, :init, 1} and
             :atomics.compare_exchange(held, 1, 0, 1) == :ok do
          send(test_pid, {:restoring, self()})
          receive(do: (:go -> :ok))
        end

        Repatch.real(Storage.for_stack(stack))
      end)

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer)

      assert {:ok, restored_pid} = ShapeCache.start_consumer_for_handle(shape_handle, stack_id)
      restored_ref = Process.monitor(restored_pid)
      assert_receive {:restoring, ^restored_pid}
      send(restored_pid, :go)

      assert_receive {:DOWN, ^restored_ref, :process, ^restored_pid, {:shutdown, :cleanup}}

      refute_receive {:snapshot, ^shape_handle, _snapshotter}
      refute File.exists?(shape_dir)
    end

    # The stack restarts the owner of its table of shapes, and every consumer with it. A consumer
    # restoring its shape for a change meanwhile can find the table gone, before its first look at
    # it or between its two. That says nothing of the shape, whose row and files a crash's cleanup
    # would remove, and the cleanup outlives the restart. Nor may the restore stop: the collector
    # takes a stop for a teardown and lets the change be acknowledged, which the shape never wrote.
    for {moment, between?, removed?} <- [
          {"before its looks", false, false},
          {"between its looks", true, false},
          {"and the shape out of the catalog", false, true}
        ] do
      @tag hibernate_after: 10, shape_suspend_after: 10
      @tag suspend: true
      @tag with_pure_file_storage_opts: [flush_period: 1]
      test "a restore for a change that finds the table of shapes gone #{moment}", ctx do
        alias Electric.ShapeCache.ShapeStatus
        alias Electric.ShapeCache.ShapeStatus.ShapeDb

        register_as_replication_client(ctx.stack_id)
        {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
        consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
        ref = Process.monitor(consumer_pid)
        assert_receive {:snapshot, ^shape_handle, snapshotter}
        snapshotter_ref = Process.monitor(snapshotter)
        :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

        # Gone, so the restart below cannot fail on its name.
        assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, reason}
                       when reason in [:normal, :noproc]

        assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

        # The restored consumer would suspend as soon as it has flushed the change, and its exit
        # below would read as a removal.
        Electric.StackConfig.put(ctx.stack_id, :shape_enable_suspend?, false)

        shape_dir =
          ctx.stack_id
          |> Storage.opt_for_stack(:base_path)
          |> Electric.ShapeCache.PureFileStorage.shape_data_dir(shape_handle)

        assert File.dir?(shape_dir)
        test_pid = self()
        held = :atomics.new(1, [])

        hold = fn ->
          if Process.get(:"$initial_call") == {Electric.Shapes.Consumer, :init, 1} and
               :atomics.compare_exchange(held, 1, 0, 1) == :ok do
            send(test_pid, {:restoring, self()})
            receive(do: (:go -> :ok))
          end
        end

        if unquote(between?) do
          Repatch.patch(ShapeStatus, :has_shape_handle?, [mode: :shared], fn stack, handle ->
            found = Repatch.real(ShapeStatus.has_shape_handle?(stack, handle))
            hold.()
            found
          end)
        else
          Repatch.patch(Storage, :for_stack, [mode: :shared], fn stack ->
            hold.()
            Repatch.real(Storage.for_stack(stack))
          end)
        end

        Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer)

        lsn = Lsn.from_integer(300)

        txn =
          complete_txn_fragment(100, lsn, [
            %Changes.NewRecord{
              relation: {"public", "test_table"},
              record: %{"id" => "21"},
              log_offset: LogOffset.new(lsn, 0)
            }
          ])

        routing = Task.async(fn -> ShapeLogCollector.handle_event(txn, ctx.stack_id) end)
        assert_receive {:restoring, restored_pid}
        restored_ref = Process.monitor(restored_pid)
        if unquote(removed?), do: :ok = ShapeDb.remove_shape(ctx.stack_id, shape_handle)
        stop_supervised!(ctx.shape_status_owner)
        refute ShapeStatus.available?(ctx.stack_id)

        # The LSN tracker's table goes with the same owner, and the collector fails on it before it
        # acknowledges the change. Kept here, so the collector goes on as it would with that table
        # anywhere else.
        :ok = Electric.LsnTracker.initialize(ctx.stack_id)
        send(restored_pid, :go)
        assert :ok = Task.await(routing)

        if unquote(removed?) do
          assert_receive {:DOWN, ^restored_ref, :process, ^restored_pid, {:shutdown, :cleanup}}
        else
          assert_receive {:flush_boundary_updated, 300}

          assert [%{"key" => ~s'"public"."test_table"/"21"'}] =
                   get_log_items_from_storage(
                     LogOffset.last_before_real_offsets(),
                     Storage.for_shape(shape_handle, ctx.storage)
                   )

          refute_received {:DOWN, ^restored_ref, :process, ^restored_pid, _reason}
          refute_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
          assert ShapeDb.handle_exists?(ctx.stack_id, shape_handle)
          assert File.dir?(shape_dir)
        end
      end
    end

    # A consumer told its snapshot started marks it in the stack's table of shapes, which goes with
    # its owner while the stack restarts it, and every consumer with it. The mark then says nothing
    # of the shape, whose row and files a crash's cleanup would remove, and the cleanup outlives
    # the restart.
    @tag delay_snapshot_creation?: true
    test "a snapshot start told while the table of shapes is gone keeps the shape", ctx do
      alias Electric.ShapeCache.ShapeStatus
      alias Electric.ShapeCache.ShapeStatus.ShapeDb

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      assert_receive {:snapshot, ^shape_handle, snapshotter}
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      snapshotter_ref = Process.monitor(snapshotter)

      shape_dir =
        ctx.stack_id
        |> Storage.opt_for_stack(:base_path)
        |> Electric.ShapeCache.PureFileStorage.shape_data_dir(shape_handle)

      stop_supervised!(ctx.shape_status_owner)
      refute ShapeStatus.available?(ctx.stack_id)
      send(snapshotter, {self(), :resume})

      assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, reason}
                     when reason in [:normal, :noproc]

      # The casts the snapshotter sent before it exited are handled by the time this call is.
      assert %{} = :sys.get_state(consumer_pid)
      refute_receive {:DOWN, ^ref, :process, ^consumer_pid, _reason}
      refute_received {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
      assert ShapeDb.handle_exists?(ctx.stack_id, shape_handle)
      assert File.dir?(shape_dir)
    end

    # A refresh rebuilds the stack's table from SQLite, which the write buffer lags, and sweeps the
    # rows the rebuild did not write, so a shape the catalog holds can miss its row there. The
    # restore takes such a shape for removed only once the catalog says so: from the write buffer
    # while it holds the shape, from SQLite once flushed. A walk of every shape can hold an
    # exclusive-mode store's one connection past the read's deadline, and a read can meet another
    # connection's lock: neither says anything of the shape. The read holds the routing of the
    # change that restores the shape, so it waits for a connection one second at most, and a read
    # that met a lock gives the connection back to the pool, which in exclusive mode is the only one.
    # Nor does a catalog the stack is restarting say anything of the shape: its pool, or the
    # registry that names it, is gone until it is back.
    for {catalog, read} <- [
          {"its write buffer", :buffer},
          {"SQLite", :sqlite},
          {"a store too busy to answer", :busy},
          {"a store whose read meets another connection's lock", :locked},
          {"a store whose pool is gone", :pool_gone},
          {"a store whose pool registry is gone", :registry_gone}
        ] do
      @tag hibernate_after: 10, shape_suspend_after: 10
      @tag suspend: true
      # A rollback journal, the one exclusive mode uses, lets another connection's lock stop a read.
      @tag shape_db_opts: if(read == :locked, do: [exclusive_mode: true], else: [])
      test "a restored shape the stack's table misses is kept, the catalog read from #{catalog}",
           ctx do
        register_as_replication_client(ctx.stack_id)
        {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
        consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
        ref = Process.monitor(consumer_pid)
        assert_receive {:snapshot, ^shape_handle, snapshotter}
        snapshotter_ref = Process.monitor(snapshotter)
        :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

        # Gone, so the restart below cannot fail on its name.
        assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, reason}
                       when reason in [:normal, :noproc]

        assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}
        alias Electric.ShapeCache.ShapeStatus.ShapeDb

        if unquote(read) == :buffer do
          assert ShapeDb.WriteBuffer.has_handle?(ctx.stack_id, shape_handle) == true
        else
          :ok = ShapeDb.WriteBuffer.flush_sync(ctx.stack_id)
          assert ShapeDb.WriteBuffer.has_handle?(ctx.stack_id, shape_handle) == :unknown
        end

        test_pid = self()
        held = :atomics.new(1, [])
        connection = ShapeDb.Connection.checkout!(ctx.stack_id, :connection, & &1)

        # Held as it starts, before any check, until the test monitors it: a consumer that exited
        # first left the monitor `:noproc`, which hid the reason it exited with.
        Repatch.patch(Storage, :for_stack, [mode: :shared], fn stack ->
          if Process.get(:"$initial_call") == {Electric.Shapes.Consumer, :init, 1} and
               :atomics.compare_exchange(held, 1, 0, 1) == :ok do
            send(test_pid, {:restoring, self()})
            receive(do: (:go -> :ok))
          end

          Repatch.real(Storage.for_stack(stack))
        end)

        if unquote(read) in [:busy, :locked, :pool_gone, :registry_gone] do
          {:ok, db_path} = ShapeDb.Connection.db_path(storage_dir: ctx.tmp_dir)

          Repatch.patch(ShapeDb.Connection, :checkout!, [mode: :shared], fn stack,
                                                                            label,
                                                                            fun,
                                                                            timeout ->
            if label == :handle_exists? and
                 Process.get(:"$initial_call") == {Electric.Shapes.Consumer, :init, 1} do
              send(test_pid, {:catalog_read, self(), timeout})

              case unquote(read) do
                # Report the deadline failure without racing the consumer stop timeout.
                :busy ->
                  exit({:timeout, {NimblePool, :checkout, [label]}})

                # Another instance sharing the storage holds the file for a commit.
                :locked ->
                  {:ok, holder} = ShapeDb.Sqlite3.open(db_path, [])
                  :ok = ShapeDb.Connection.execute(holder, "BEGIN EXCLUSIVE")

                  try do
                    Repatch.real(ShapeDb.Connection.checkout!(stack, label, fun, timeout))
                  after
                    :ok = ShapeDb.Connection.execute(holder, "ROLLBACK")
                    :ok = ShapeDb.Connection.close(holder)
                  end

                # What `NimblePool.checkout!/4` exits with when its pool is not registered, or
                # stops during the checkout.
                :pool_gone ->
                  exit({:noproc, {NimblePool, :checkout, [label]}})

                # What the pool registry's name lookup raises once its table is gone.
                :registry_gone ->
                  :ets.lookup_element(:"#{stack}:shape_db_registry_gone", :read, 2, nil)
              end
            else
              Repatch.real(ShapeDb.Connection.checkout!(stack, label, fun, timeout))
            end
          end)
        end

        Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer)

        :ets.delete(:"shape_meta_table:#{ctx.stack_id}", shape_handle)
        refute Electric.ShapeCache.ShapeStatus.has_shape_handle?(ctx.stack_id, shape_handle)

        log =
          ExUnit.CaptureLog.capture_log(fn ->
            assert {:ok, restored_pid} =
                     ShapeCache.start_consumer_for_handle(shape_handle, ctx.stack_id)

            restored_ref = Process.monitor(restored_pid)
            assert_receive {:restoring, ^restored_pid}
            send(restored_pid, :go)

            assert_receive {:DOWN, ^restored_ref, :process, ^restored_pid, {:shutdown, :suspend}}

            if unquote(read) not in [:buffer, :sqlite] do
              assert_received {:catalog_read, ^restored_pid, timeout}
              assert timeout <= 1_000
            end
          end)

        if unquote(read) not in [:buffer, :sqlite],
          do: assert(log =~ "without confirming it in the catalog, which did not answer")

        if unquote(read) == :locked do
          assert ShapeDb.Connection.checkout!(ctx.stack_id, :connection, & &1) == connection
          assert log =~ "ShapeDb handle_exists? failed: 5"
        end

        refute_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
        assert ShapeDb.handle_exists?(ctx.stack_id, shape_handle)

        shape_dir =
          ctx.stack_id
          |> Storage.opt_for_stack(:base_path)
          |> Electric.ShapeCache.PureFileStorage.shape_data_dir(shape_handle)

        assert File.exists?(Path.join([shape_dir, "metadata", "last_snapshot_chunk.bin"]))
      end
    end

    # A read can fail for another reason than a lock, an I/O error that SQLite recovers from say,
    # and that says nothing of the shape either: a removal on it would delete a shape the catalog
    # still holds, files and all, once SQLite recovered. Nor does it say anything of the file: the
    # store's only connection, reopened, would rerun the boot's integrity check, which deletes the
    # store when the same fault fails it.
    @tag hibernate_after: 10, shape_suspend_after: 10
    @tag suspend: true
    @tag shape_db_opts: [exclusive_mode: true]
    test "a restored shape the stack's table misses is kept on a catalog read that fails", ctx do
      register_as_replication_client(ctx.stack_id)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      assert_receive {:snapshot, ^shape_handle, snapshotter}
      snapshotter_ref = Process.monitor(snapshotter)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, reason}
                     when reason in [:normal, :noproc]

      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}
      alias Electric.ShapeCache.ShapeStatus.ShapeDb
      :ok = ShapeDb.WriteBuffer.flush_sync(ctx.stack_id)
      connection = ShapeDb.Connection.checkout!(ctx.stack_id, :connection, & &1)

      # SQLITE_IOERR_READ, which says nothing of a lock, from the read's step on the pool's own
      # connection: the checkout runs its function in the consumer.
      Repatch.patch(ShapeDb.Connection, :checkout!, [mode: :shared], fn stack,
                                                                        label,
                                                                        fun,
                                                                        timeout ->
        if label == :handle_exists? and
             Process.get(:"$initial_call") == {Electric.Shapes.Consumer, :init, 1} do
          Process.put(:fault_step, true)

          # Not `Repatch.real/1`, which leaves every call under it unpatched, the step too.
          try do
            Repatch.super(ShapeDb.Connection.checkout!(stack, label, fun, timeout))
          after
            Process.delete(:fault_step)
          end
        else
          Repatch.real(ShapeDb.Connection.checkout!(stack, label, fun, timeout))
        end
      end)

      Repatch.patch(ShapeDb.Sqlite3, :step, [mode: :shared], fn conn, stmt ->
        if Process.get(:fault_step),
          do: {:error, 266},
          else: Repatch.real(ShapeDb.Sqlite3.step(conn, stmt))
      end)

      test_pid = self()
      held = :atomics.new(1, [])

      # Held as it starts, until the test monitors it, so the monitor sees the reason it exits with.
      Repatch.patch(Storage, :for_stack, [mode: :shared], fn stack ->
        if Process.get(:"$initial_call") == {Electric.Shapes.Consumer, :init, 1} and
             :atomics.compare_exchange(held, 1, 0, 1) == :ok do
          send(test_pid, {:restoring, self()})
          receive(do: (:go -> :ok))
        end

        Repatch.real(Storage.for_stack(stack))
      end)

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer)
      :ets.delete(:"shape_meta_table:#{ctx.stack_id}", shape_handle)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, restored_pid} =
                   ShapeCache.start_consumer_for_handle(shape_handle, ctx.stack_id)

          restored_ref = Process.monitor(restored_pid)
          assert_receive {:restoring, ^restored_pid}
          send(restored_pid, :go)

          assert_receive {:DOWN, ^restored_ref, :process, ^restored_pid, {:shutdown, :suspend}}
        end)

      assert log =~
               "Restoring shape #{shape_handle} without confirming it in the catalog, which " <>
                 "did not answer: ShapeDb handle_exists? failed: 266"

      assert ShapeDb.Connection.checkout!(ctx.stack_id, :connection, & &1) == connection
      refute_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
      assert ShapeDb.handle_exists?(ctx.stack_id, shape_handle)

      shape_dir =
        ctx.stack_id
        |> Storage.opt_for_stack(:base_path)
        |> Electric.ShapeCache.PureFileStorage.shape_data_dir(shape_handle)

      assert File.exists?(Path.join([shape_dir, "metadata", "last_snapshot_chunk.bin"]))
    end

    # Two removals of one shape after the restore's check: the second finds the catalog row gone
    # and asks the log collector to drop the shape, which takes the consumer out of the registry,
    # so the first finds no consumer to stop and removes the files. The restore must not create the
    # storage anew under the handle.
    @tag hibernate_after: 10, shape_suspend_after: 10
    @tag suspend: true
    test "a restore two removals overtake after its check creates no storage", ctx do
      register_as_replication_client(ctx.stack_id)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      assert_receive {:snapshot, ^shape_handle, snapshotter}
      snapshotter_ref = Process.monitor(snapshotter)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      # Gone, so the restart below cannot fail on its name.
      assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, reason}
                     when reason in [:normal, :noproc]

      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

      shape_dir =
        ctx.stack_id
        |> Storage.opt_for_stack(:base_path)
        |> Electric.ShapeCache.PureFileStorage.shape_data_dir(shape_handle)

      assert File.dir?(shape_dir)
      stack_id = ctx.stack_id
      raced = :atomics.new(1, [])

      Repatch.patch(
        Electric.ShapeCache.ShapeStatus,
        :has_shape_handle?,
        [mode: :shared],
        fn stack, handle ->
          held? = Repatch.real(Electric.ShapeCache.ShapeStatus.has_shape_handle?(stack, handle))

          # The restored consumer's check, once it passed.
          if held? and handle == shape_handle and
               Process.get(:"$initial_call") == {Electric.Shapes.Consumer, :init, 1} and
               :atomics.compare_exchange(raced, 1, 0, 1) == :ok do
            Electric.Shapes.ConsumerRegistry.remove_consumer(handle, stack_id)

            Task.async(fn -> Electric.ShapeCache.ShapeCleaner.remove_shape(stack_id, handle) end)
            |> Task.await()
          end

          held?
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, restored_pid} =
                   ShapeCache.start_consumer_for_handle(shape_handle, stack_id)

          restored_ref = Process.monitor(restored_pid)

          assert_receive {:DOWN, ^restored_ref, :process, ^restored_pid, reason}
                         when reason != {:shutdown, :suspend}

          refute_receive {:snapshot, ^shape_handle, _snapshotter}
        end)

      assert :atomics.get(raced, 1) == 1
      refute File.exists?(shape_dir)
      assert log =~ "has no storage to restore"
    end

    # A connection-subsystem restart fails the publication registration of every shape it
    # restores. A restored shape reads its snapshot marker from disk, as after a restart, and its
    # complete snapshot keeps it and its handle while its consumer tries the admission again.
    @tag hibernate_after: 10, shape_suspend_after: 10
    @tag suspend: true
    test "a restored shape with a complete snapshot, its storage cache cold, keeps its handle through a retryable failure",
         ctx do
      register_as_replication_client(ctx.stack_id)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      assert_receive {:snapshot, ^shape_handle, snapshotter}
      snapshotter_ref = Process.monitor(snapshotter)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      # Gone, so the restart below cannot fail on its name.
      assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, reason}
                     when reason in [:normal, :noproc]

      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

      {Electric.ShapeCache.PureFileStorage, shape_opts} =
        Storage.for_shape(shape_handle, ctx.storage)

      :ets.delete(shape_opts.stack_ets, shape_handle)
      test_pid = self()

      # Held until the test monitors the restored consumer, which tries the admission again.
      Repatch.patch(
        Electric.Replication.PublicationManager,
        :add_shape,
        [mode: :shared],
        fn _stack_id, ^shape_handle, _shape ->
          send(test_pid, {:add_shape, self()})

          receive do
            :fail -> exit(:shutdown)
            :admit -> :ok
          end
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer.Snapshotter)

      assert {:ok, restored_pid} =
               ShapeCache.start_consumer_for_handle(shape_handle, ctx.stack_id)

      restored_ref = Process.monitor(restored_pid)
      assert_receive {:add_shape, snapshotter}
      send(snapshotter, :fail)

      assert_receive {:add_shape, retried_snapshotter}, 5_000
      assert Process.alive?(restored_pid)
      send(retried_snapshotter, :admit)

      # Once admitted, the consumer goes idle and suspends.
      assert_receive {:DOWN, ^restored_ref, :process, ^restored_pid, {:shutdown, :suspend}}
      refute_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
      assert Electric.ShapeCache.ShapeStatus.has_shape_handle?(ctx.stack_id, shape_handle)

      shape_dir =
        ctx.stack_id
        |> Storage.opt_for_stack(:base_path)
        |> Electric.ShapeCache.PureFileStorage.shape_data_dir(shape_handle)

      assert File.exists?(Path.join([shape_dir, "metadata", "last_snapshot_chunk.bin"]))
    end

    # A request at offset `now` takes the shape's latest offset without waiting for the snapshot,
    # so a client may hold an offset of a shape whose snapshot never started. A snapshot taken anew
    # under the same handle would not go on from it.
    test "a shape whose snapshot failed before it started is removed, not suspended", ctx do
      register_as_replication_client(ctx.stack_id)
      test_pid = self()
      failed = :atomics.new(1, [])

      Repatch.patch(
        Electric.Replication.PublicationManager,
        :add_shape,
        [mode: :shared],
        fn _stack_id, _shape_handle, _shape ->
          if :atomics.compare_exchange(failed, 1, 0, 1) == :ok do
            send(test_pid, {:add_shape, self()})
            receive(do: (:fail -> exit(:shutdown)))
          else
            :ok
          end
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer.Snapshotter)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      assert_receive {:add_shape, snapshotter}
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      snapshotter_ref = Process.monitor(snapshotter)
      send(snapshotter, :fail)
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :cleanup}}
      assert_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
      assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, :normal}
    end

    # A snapshotter killed while the publication took the shape reported nothing, and the consumer
    # read its exit as the end of the attempt: the requests waiting on the snapshot waited for a
    # snapshotter that was gone, and so did every request after them.
    test "a snapshotter killed while the publication takes a new shape fails the attempt", ctx do
      register_as_replication_client(ctx.stack_id)
      test_pid = self()

      Repatch.patch(
        Electric.Replication.PublicationManager,
        :add_shape,
        [mode: :shared],
        fn _stack_id, _shape_handle, _shape ->
          send(test_pid, {:add_shape, self()})
          receive(do: (:admit -> :ok))
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer.Snapshotter)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      assert_receive {:add_shape, snapshotter}
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      waiter = await_snapshot_start_async(consumer_pid, ctx.stack_id, shape_handle)

      Process.exit(snapshotter, :kill)

      assert {:error, %Electric.SnapshotError{type: :shutdown}} = Task.await(waiter)
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :cleanup}}
      assert_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
    end

    # The snapshot of a restored shape is complete on disk, so an admission its snapshotter did not
    # live to report is retried, as one it reports failed is.
    @tag hibernate_after: 10, shape_suspend_after: 10
    @tag suspend: true
    test "a snapshotter killed while the publication takes a restored shape is retried", ctx do
      register_as_replication_client(ctx.stack_id)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      assert_receive {:snapshot, ^shape_handle, snapshotter}
      snapshotter_ref = Process.monitor(snapshotter)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      assert_receive {:DOWN, ^snapshotter_ref, :process, ^snapshotter, reason}
                     when reason in [:normal, :noproc]

      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}
      test_pid = self()

      Repatch.patch(
        Electric.Replication.PublicationManager,
        :add_shape,
        [mode: :shared],
        fn _stack_id, ^shape_handle, _shape ->
          send(test_pid, {:add_shape, self()})
          receive(do: (:admit -> :ok))
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer.Snapshotter)
      {:ok, consumer_pid} = ShapeCache.start_consumer_for_handle(shape_handle, ctx.stack_id)
      ref = Process.monitor(consumer_pid)
      assert_receive {:add_shape, snapshotter}
      waiter = await_snapshot_start_async(consumer_pid, ctx.stack_id, shape_handle)

      Process.exit(snapshotter, :kill)

      assert {:error, %Electric.SnapshotError{type: :shutdown}} = Task.await(waiter)
      assert_receive {:add_shape, retried_snapshotter}
      waiter = await_snapshot_start_async(consumer_pid, ctx.stack_id, shape_handle)
      send(retried_snapshotter, :admit)
      assert :started = Task.await(waiter)
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}
      refute_received {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
    end

    # The task that writes the snapshot was not linked to its snapshotter, and wrote on after the
    # snapshotter was killed, while the consumer kept the shape as started.
    test "a snapshotter killed while its task writes the snapshot takes the task down", ctx do
      test_pid = self()

      Repatch.restore(Shapes.Consumer.Snapshotter, :start_streaming_snapshot_from_db, 4,
        mode: :shared
      )

      write_snapshot = fn _snapshotter, consumer, shape_handle, _shape, _ctx ->
        GenServer.cast(consumer, {:pg_snapshot_known, shape_handle, {10, 11, [10]}})
        GenServer.cast(consumer, {:snapshot_started, shape_handle})
        send(test_pid, {:writing_snapshot, self()})
        receive(do: (:finish -> :ok))
      end

      Electric.StackConfig.put(ctx.stack_id, :create_snapshot_fn, write_snapshot)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      assert_receive {:writing_snapshot, task}
      task_ref = Process.monitor(task)
      assert :started = Consumer.await_snapshot_start(ctx.stack_id, shape_handle)

      ctx.stack_id
      |> Shapes.Consumer.Snapshotter.name(shape_handle)
      |> GenServer.whereis()
      |> Process.exit(:kill)

      assert_receive {:DOWN, ^task_ref, :process, ^task, :killed}
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :cleanup}}
      assert_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
    end

    # The start of the snapshot comes from its task, and may reach the consumer after the exit of
    # the snapshotter that waited for the task: that exit ends an attempt, it does not fail one.
    test "a snapshotter that exits before its task's report has not failed the attempt", ctx do
      test_pid = self()

      Repatch.patch(
        Shapes.Consumer.Snapshotter,
        :start_streaming_snapshot_from_db,
        [mode: :shared, force: true],
        fn consumer, shape_handle, _shape, _ctx ->
          reporter =
            spawn(fn ->
              receive(do: (:report -> :ok))
              GenServer.cast(consumer, {:pg_snapshot_known, shape_handle, {10, 11, [10]}})
              GenServer.cast(consumer, {:snapshot_started, shape_handle})
            end)

          send(test_pid, {:writing_snapshot, self(), reporter})
          receive(do: (:written -> :ok))
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer.Snapshotter)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert_receive {:writing_snapshot, snapshotter, reporter}
      waiter = await_snapshot_start_async(consumer_pid, ctx.stack_id, shape_handle)

      send(snapshotter, :written)
      assert wait_until(fn -> is_nil(:sys.get_state(consumer_pid).snapshotter) end)

      send(reporter, :report)
      assert :started = Task.await(waiter)
    end

    # A snapshotter killed after it reported a held admission has not cut its attempt short: the
    # admission is retried once, and the new shape is not removed for the kill.
    test "a snapshotter killed after its report does not fail the attempt again", ctx do
      test_pid = self()
      held = :atomics.new(1, [])
      exits = :atomics.new(1, [])

      Repatch.patch(
        Electric.Replication.PublicationManager,
        :add_shape,
        [mode: :shared],
        fn _stack_id, _shape_handle, _shape ->
          if :atomics.compare_exchange(held, 1, 0, 1) == :ok,
            do: {:error, Electric.SnapshotError.publication_admission_pending()},
            else: :ok
        end
      )

      Repatch.patch(Shapes.Consumer.Snapshotter, :terminate, [mode: :shared], fn _reason, _ ->
        if :atomics.add_get(exits, 1, 1) == 1 do
          send(test_pid, {:snapshotter_exiting, self()})
          receive(do: (:exit -> :ok))
        end

        :ok
      end)

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer.Snapshotter)
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Process.monitor(consumer_pid)
      assert_receive {:snapshotter_exiting, snapshotter}
      assert wait_until(fn -> :sys.get_state(consumer_pid).snapshotter_reported? end)

      Process.exit(snapshotter, :kill)

      assert :started = Consumer.await_snapshot_start(ctx.stack_id, shape_handle)
      refute_received {:DOWN, ^ref, :process, ^consumer_pid, _}
    end

    @tag hibernate_after: 10, shape_suspend_after: 20
    @tag with_pure_file_storage_opts: [flush_period: 1]
    @tag suspend: true
    test "should suspend after hibernate_after + shape_suspend_after ms", ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      lsn1 = Lsn.from_integer(300)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert is_pid(consumer_pid)
      ref = Process.monitor(consumer_pid)

      txn =
        complete_txn_fragment(2, lsn1, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "21"},
            log_offset: LogOffset.new(lsn1, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      assert_receive {:flush_boundary_updated, 300}

      # The consumer hibernates, then suspends shape_suspend_after later;
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

      refute Consumer.whereis(ctx.stack_id, shape_handle)
    end

    @tag hibernate_after: 10, shape_suspend_after: 10
    @tag with_pure_file_storage_opts: [flush_period: 1]
    @tag suspend: true
    test "should hibernate not suspend if has dependencies", ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} =
        ShapeCache.get_or_create_shape_handle(@shape_with_subquery, ctx.stack_id)

      lsn1 = Lsn.from_integer(300)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert is_pid(consumer_pid)

      assert {:ok, shape} = Electric.Shapes.fetch_shape_by_handle(ctx.stack_id, shape_handle)

      assert [dependent_shape_handle] = shape.shape_dependencies_handles

      txn =
        complete_txn_fragment(2, lsn1, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "21"},
            log_offset: LogOffset.new(lsn1, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      assert_receive {:flush_boundary_updated, 300}

      # A shape with dependencies hibernates but never arms a suspend timer
      # (consumer_can_suspend? is false), so it can never suspend. Observing a
      # nil suspend_timer once hibernated proves this deterministically.
      assert is_nil(await_hibernation(consumer_pid))

      dependent_consumer_pid = Consumer.whereis(ctx.stack_id, dependent_shape_handle)
      assert is_nil(await_hibernation(dependent_consumer_pid))

      assert is_pid(Consumer.whereis(ctx.stack_id, shape_handle))
    end

    @tag hibernate_after: 10,
         shape_suspend_after: 20,
         with_pure_file_storage_opts: [flush_period: 1]
    @tag suspend: true
    test "should hibernate not suspend while a multi-fragment transaction is pending", ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      lsn1 = Lsn.from_integer(300)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert is_pid(consumer_pid)
      ref = Process.monitor(consumer_pid)

      # The begin fragment of a multi-fragment transaction leaves the consumer
      # holding a pending_txn until the matching commit fragment arrives.
      begin_fragment =
        txn_fragment(
          2,
          lsn1,
          [
            %Changes.NewRecord{
              relation: {"public", "test_table"},
              record: %{"id" => "21"},
              log_offset: LogOffset.new(lsn1, 0)
            }
          ],
          has_begin?: true,
          has_commit?: false
        )

      assert :ok = ShapeLogCollector.handle_event(begin_fragment, ctx.stack_id)

      # The idle timer (hibernate_after: 10ms) fires, but with a transaction still
      # pending the consumer must hibernate rather than suspend, so it survives to
      # receive the rest of the transaction. Suspending here would drop pending_txn
      # and crash on the next fragment (issue #4501).
      refute_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}, 400

      assert {:current_function, {:gen_server, :loop_hibernate, 4}} =
               Process.info(consumer_pid, :current_function)

      assert is_pid(Consumer.whereis(ctx.stack_id, shape_handle))

      # Completing the transaction clears pending_txn, so the consumer is free to
      # suspend on the next idle timeout.
      commit_fragment =
        txn_fragment(
          2,
          lsn1,
          [
            %Changes.NewRecord{
              relation: {"public", "test_table"},
              record: %{"id" => "22"},
              log_offset: LogOffset.new(lsn1, 1)
            }
          ],
          has_begin?: false,
          has_commit?: true
        )

      assert :ok = ShapeLogCollector.handle_event(commit_fragment, ctx.stack_id)

      assert_receive {:flush_boundary_updated, 300}

      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

      refute Consumer.whereis(ctx.stack_id, shape_handle)
    end

    @tag with_pure_file_storage_opts: [flush_period: 1]
    @tag suspend: false
    test "ConsumerRegistry.enable_suspend should suspend hibernated consumers", ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      lsn1 = Lsn.from_integer(300)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert is_pid(consumer_pid)
      ref = Process.monitor(consumer_pid)

      txn =
        complete_txn_fragment(2, lsn1, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "21"},
            log_offset: LogOffset.new(lsn1, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      assert_receive {:flush_boundary_updated, 300}

      # Suspend is disabled (@tag suspend: false), so the consumer never suspends
      # on its own and stays alive.
      refute_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}, 100
      assert Consumer.whereis(ctx.stack_id, shape_handle)

      # hibernate_after=5, shape_suspend_after=5, jitter_period=10
      Shapes.ConsumerRegistry.enable_suspend(ctx.stack_id, 5, 5, 10)

      # Enabling suspend on the live consumer makes it suspend on the next cycle.
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}
      refute Consumer.whereis(ctx.stack_id, shape_handle)
    end

    @tag hibernate_after: 10,
         shape_suspend_after: 150,
         with_pure_file_storage_opts: [flush_period: 1]
    @tag suspend: true
    test "should hibernate first then suspend after shape_suspend_after ms", ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      lsn1 = Lsn.from_integer(300)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert is_pid(consumer_pid)
      ref = Process.monitor(consumer_pid)

      txn =
        complete_txn_fragment(2, lsn1, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "21"},
            log_offset: LogOffset.new(lsn1, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      assert_receive {:flush_boundary_updated, 300}

      # The consumer hibernates first (for GC) and arms a suspend timer rather
      # than suspending directly. Observing an armed timer while hibernated
      # proves the "hibernate, then suspend" ordering without racing the clock.
      assert is_reference(await_hibernation(consumer_pid))
      assert Process.alive?(consumer_pid)

      # It then suspends once shape_suspend_after elapses.
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}

      refute Consumer.whereis(ctx.stack_id, shape_handle)
    end

    @tag hibernate_after: 10,
         shape_suspend_after: 200,
         with_pure_file_storage_opts: [flush_period: 1]
    @tag suspend: true
    test "activity during hibernation cancels pending suspend", ctx do
      register_as_replication_client(ctx.stack_id)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      lsn1 = Lsn.from_integer(300)
      lsn2 = Lsn.from_integer(301)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert is_pid(consumer_pid)
      ref = Process.monitor(consumer_pid)

      txn1 =
        complete_txn_fragment(2, lsn1, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "21"},
            log_offset: LogOffset.new(lsn1, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn1, ctx.stack_id)
      assert_receive {:flush_boundary_updated, 300}

      # Once hibernated, a suspend timer is armed.
      ref1 = await_hibernation(consumer_pid)
      assert is_reference(ref1)

      # Activity (a new transaction) must cancel that timer.
      txn2 =
        complete_txn_fragment(3, lsn2, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "22"},
            log_offset: LogOffset.new(lsn2, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn2, ctx.stack_id)
      assert_receive {:flush_boundary_updated, 301}

      # After re-hibernating, a *fresh* timer is armed and the original one reads
      # as cancelled - proving the activity reset the suspend cycle rather than
      # letting the original timer fire.
      ref2 = await_hibernation(consumer_pid)
      assert is_reference(ref2)
      assert ref2 != ref1
      assert :erlang.read_timer(ref1) == false

      # No suspend happened.
      refute_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}, 0

      # Process should still be alive (hibernated again)
      assert Process.alive?(consumer_pid)
    end

    @tag hibernate_after: 10, shape_suspend_after: 300
    @tag suspend: true
    test "should not suspend while a written txn is not yet flush-notified", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert is_pid(consumer_pid)
      ref = Process.monitor(consumer_pid)

      # Once hibernated, a suspend timer is armed.
      assert is_reference(await_hibernation(consumer_pid))

      # Inject un-notified txn state, as if a write had not yet been confirmed flushed.
      offset = LogOffset.new(Lsn.from_integer(300), 0)

      :sys.replace_state(consumer_pid, fn state ->
        %{state | txn_offset_mapping: :queue.from_list([{offset, offset}])}
      end)

      # The armed suspend timer fires but the consumer must refuse to suspend while
      # a flush notification is outstanding.
      refute_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}, 500
      assert Process.alive?(consumer_pid)

      # Once the flush is confirmed and notified, the next suspend cycle goes through.
      :sys.replace_state(consumer_pid, fn state ->
        %{state | txn_offset_mapping: :queue.new()}
      end)

      send(consumer_pid, {:configure_suspend, 5, 5, 10})

      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}
    end

    @tag hibernate_after: 10, shape_suspend_after: 300
    @tag suspend: true
    test "should not suspend while a deferred flush notification is pending", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert is_pid(consumer_pid)
      ref = Process.monitor(consumer_pid)

      # Once hibernated, a suspend timer is armed.
      assert is_reference(await_hibernation(consumer_pid))

      # Inject a deferred flush notification, as if a flush had been signalled in the
      # middle of a multi-fragment transaction.
      offset = LogOffset.new(Lsn.from_integer(300), 0)

      :sys.replace_state(consumer_pid, fn state -> %{state | pending_flush_offset: offset} end)

      # The armed suspend timer fires but the consumer must refuse to suspend while
      # the deferred notification has not been delivered.
      refute_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}, 500
      assert Process.alive?(consumer_pid)

      # Once the deferred notification is delivered, the next suspend cycle goes through.
      :sys.replace_state(consumer_pid, fn state -> %{state | pending_flush_offset: nil} end)
      send(consumer_pid, {:configure_suspend, 5, 5, 10})

      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}
    end

    @tag with_pure_file_storage_opts: [compaction_period: 5, keep_complete_chunks: 133]
    test "compaction is scheduled and invoked for a shape that has compaction enabled", ctx do
      parent = self()
      ref = make_ref()

      fun = fn _shape_opts, 133 ->
        send(parent, {:consumer_did_invoke_compact, ref})
        :ok
      end

      Repatch.patch(Electric.ShapeCache.PureFileStorage, :compact, [mode: :shared], fun)
      Support.TestUtils.activate_mocks_for_descendant_procs(Consumer)

      {_shape_handle, _} =
        ShapeCache.get_or_create_shape_handle(@shape_with_compaction, ctx.stack_id)

      assert_receive {:consumer_did_invoke_compact, ^ref}
    end

    test "terminating the consumers cleans up its entry from Storage ETS", ctx do
      import Electric.ShapeCache.PureFileStorage.SharedRecords, only: [storage_meta: 2]

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      assert {_, offset1} = ShapeCache.resolve_shape_handle(shape_handle, @shape1, ctx.stack_id)
      assert offset1 == LogOffset.last_before_real_offsets()

      table = Electric.ShapeCache.PureFileStorage.stack_ets(ctx.stack_id)

      assert [shape_meta] = :ets.tab2list(table)
      assert storage_meta(shape_meta, :shape_handle) == shape_handle
      assert storage_meta(shape_meta, :last_persisted_offset) == offset1

      assert :ok == Consumer.stop(ctx.stack_id, shape_handle, "reason")

      assert_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}

      assert [] == :ets.tab2list(table)
    end

    test "materializer subscribing mid-transaction sees the whole transaction", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert %{pending_txn: nil, write_unit: :txn_fragment} = :sys.get_state(consumer_pid)

      xid = 11
      lsn = Lsn.from_integer(10)

      new_record = fn id, offset ->
        %Changes.NewRecord{
          relation: {"public", "test_table"},
          record: %{"id" => id},
          log_offset: offset
        }
      end

      begin_fragment =
        txn_fragment(xid, lsn, [new_record.("1", LogOffset.new(lsn, 0))], has_begin?: true)

      assert :ok = ShapeLogCollector.handle_event(begin_fragment, ctx.stack_id)
      assert %{pending_txn: %{}, write_unit: :txn_fragment} = :sys.get_state(consumer_pid)

      materializer_opts = %{stack_id: ctx.stack_id, shape_handle: shape_handle}

      materializer_pid =
        start_link_supervised!(
          {Materializer,
           Map.merge(materializer_opts, %{
             storage: ctx.storage,
             columns: ["id"],
             materialized_type: {:array, :int8}
           })}
        )

      # The subscription is parked until the in-flight transaction commits.
      assert wait_until(fn ->
               match?(
                 %{deferred_materializer_subscription: {^materializer_pid, _}},
                 :sys.get_state(consumer_pid)
               )
             end)

      assert %{materializer_subscribed?: false, write_unit: :txn_fragment} =
               :sys.get_state(consumer_pid)

      commit_fragment =
        txn_fragment(xid, lsn, [new_record.("2", LogOffset.new(lsn, 1))], has_commit?: true)

      assert :ok = ShapeLogCollector.handle_event(commit_fragment, ctx.stack_id)

      assert %{
               pending_txn: nil,
               write_unit: :txn,
               materializer_subscribed?: true,
               deferred_materializer_subscription: nil
             } = :sys.get_state(consumer_pid)

      assert :ok = Materializer.wait_until_ready(materializer_opts)
      assert Materializer.get_link_values(materializer_opts) == MapSet.new([1, 2])
    end

    test "delivers live committed changes to subscribed materializer in memory without reading storage",
         ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      materializer_opts = %{stack_id: ctx.stack_id, shape_handle: shape_handle}

      materializer_pid =
        start_link_supervised!(
          {Materializer,
           Map.merge(materializer_opts, %{
             storage: ctx.storage,
             columns: ["id"],
             materialized_type: {:array, :int8}
           })}
        )

      assert :ok = Materializer.wait_until_ready(materializer_opts)

      test_pid = self()

      Repatch.patch(
        Electric.ShapeCache.Storage,
        :get_log_stream,
        [mode: :shared],
        fn min_offset, max_offset, opts ->
          send(test_pid, {:storage_get_log_stream, min_offset, max_offset})
          Repatch.super(Electric.ShapeCache.Storage.get_log_stream(min_offset, max_offset, opts))
        end
      )

      Repatch.allow(self(), materializer_pid)

      lsn = Lsn.from_integer(20)

      txn =
        complete_txn_fragment(12, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "42"},
            log_offset: LogOffset.new(lsn, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      assert Materializer.get_link_values(materializer_opts) == MapSet.new([42])
      refute_received {:storage_get_log_stream, _, _}
    end

    test "a shape holding whole transactions is removed when one goes over the buffer limit",
         ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      :sys.replace_state(consumer_pid, &%{&1 | write_unit: :txn, txn_buffer_max_changes: 2})
      monitor = Process.monitor(consumer_pid)

      xid = 11
      lsn = Lsn.from_integer(10)

      new_record = fn id, offset ->
        %Changes.NewRecord{
          relation: {"public", "test_table"},
          record: %{"id" => id},
          log_offset: offset
        }
      end

      begin_fragment =
        txn_fragment(
          xid,
          lsn,
          [new_record.("1", LogOffset.new(lsn, 0)), new_record.("2", LogOffset.new(lsn, 2))],
          has_begin?: true
        )

      assert :ok = ShapeLogCollector.handle_event(begin_fragment, ctx.stack_id)

      # Two buffered changes are within the limit.
      assert %{terminating?: false} = :sys.get_state(consumer_pid)

      middle_fragment = txn_fragment(xid, lsn, [new_record.("3", LogOffset.new(lsn, 4))], [])

      assert :ok = ShapeLogCollector.handle_event(middle_fragment, ctx.stack_id)

      assert_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
      assert_receive {:DOWN, ^monitor, :process, ^consumer_pid, _}

      # The rest of the transaction still goes through.
      commit_fragment =
        txn_fragment(xid, lsn, [new_record.("4", LogOffset.new(lsn, 6))], has_commit?: true)

      assert :ok = ShapeLogCollector.handle_event(commit_fragment, ctx.stack_id)
    end

    @tag delay_snapshot_creation?: true
    test "a shape waiting for its snapshot is removed when its buffer goes over the limit",
         ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      assert_receive {:snapshot, ^shape_handle, _snapshotter_pid}

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      :sys.replace_state(consumer_pid, &%{&1 | txn_buffer_max_changes: 2})
      monitor = Process.monitor(consumer_pid)

      xid = 11
      lsn = Lsn.from_integer(10)

      new_record = fn id, offset ->
        %Changes.NewRecord{
          relation: {"public", "test_table"},
          record: %{"id" => id},
          log_offset: offset
        }
      end

      begin_fragment =
        txn_fragment(
          xid,
          lsn,
          [new_record.("1", LogOffset.new(lsn, 0)), new_record.("2", LogOffset.new(lsn, 2))],
          has_begin?: true
        )

      assert :ok = ShapeLogCollector.handle_event(begin_fragment, ctx.stack_id)

      # An ordinary shape, still waiting for its snapshot, within the limit.
      assert %{
               write_unit: :txn_fragment,
               buffering?: true,
               buffered_changes: 2,
               terminating?: false
             } = :sys.get_state(consumer_pid)

      middle_fragment = txn_fragment(xid, lsn, [new_record.("3", LogOffset.new(lsn, 4))], [])

      assert :ok = ShapeLogCollector.handle_event(middle_fragment, ctx.stack_id)

      assert_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
      assert_receive {:DOWN, ^monitor, :process, ^consumer_pid, _}
    end

    test "a shape whose log goes over the bound is removed in enforce mode", ctx do
      attach_log_bound_handler()
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)

      :sys.replace_state(
        consumer_pid,
        &%{&1 | shape_log_max_bytes: 1, shape_log_bound_mode: :enforce}
      )

      monitor = Process.monitor(consumer_pid)

      assert :ok = ShapeLogCollector.handle_event(insert_txn(11, 10, "1"), ctx.stack_id)

      assert_receive {:log_bound_reached, %{count: 1, bytes: bytes}, %{action: :remove}}
      assert bytes > 1
      assert_receive {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
      assert_receive {:DOWN, ^monitor, :process, ^consumer_pid, _}
    end

    test "a shape whose log stays within the bound keeps its handle", ctx do
      attach_log_bound_handler()
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)

      :sys.replace_state(
        consumer_pid,
        &%{&1 | shape_log_max_bytes: 1_000_000, shape_log_bound_mode: :enforce}
      )

      assert :ok = ShapeLogCollector.handle_event(insert_txn(11, 10, "1"), ctx.stack_id)

      assert %{terminating?: false, log_bound_reached?: false} = :sys.get_state(consumer_pid)
      refute_received {:log_bound_reached, _, _}
      refute_received {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
    end

    test "report mode keeps a shape over the bound and reports it once", ctx do
      attach_log_bound_handler()
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)

      :sys.replace_state(
        consumer_pid,
        &%{&1 | shape_log_max_bytes: 1, shape_log_bound_mode: :report}
      )

      assert :ok = ShapeLogCollector.handle_event(insert_txn(11, 10, "1"), ctx.stack_id)
      assert :ok = ShapeLogCollector.handle_event(insert_txn(12, 20, "2"), ctx.stack_id)

      assert %{terminating?: false, log_bound_reached?: true} = :sys.get_state(consumer_pid)
      assert_received {:log_bound_reached, %{count: 1}, %{action: :report}}
      refute_received {:log_bound_reached, _, _}
      refute_received {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
    end

    test "an inner shape over the bound is only reported in enforce mode", ctx do
      attach_log_bound_handler()
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      materializer_opts = %{stack_id: ctx.stack_id, shape_handle: shape_handle}

      start_link_supervised!(
        {Materializer,
         Map.merge(materializer_opts, %{
           storage: ctx.storage,
           columns: ["id"],
           materialized_type: {:array, :int8}
         })}
      )

      assert :ok = Materializer.wait_until_ready(materializer_opts)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)

      :sys.replace_state(
        consumer_pid,
        &%{&1 | shape_log_max_bytes: 1, shape_log_bound_mode: :enforce}
      )

      assert :ok = ShapeLogCollector.handle_event(insert_txn(11, 10, "1"), ctx.stack_id)

      assert_receive {:log_bound_reached, %{count: 1}, %{action: :report}}
      assert %{terminating?: false, log_bound_reached?: true} = :sys.get_state(consumer_pid)
      refute_received {Electric.ShapeCache.ShapeCleaner, :cleanup, ^shape_handle}
    end

    @tag with_pure_file_storage_opts: [flush_period: 1]
    test "writes txn fragments to storage immediately but keeps txn boundaries when flushing",
         ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      register_as_replication_client(ctx.stack_id)

      xid = 11
      lsn = Lsn.from_integer(10)

      fragments =
        txn_fragments(xid, lsn, [
          %{
            has_begin?: true,
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "1"},
                log_offset: LogOffset.new(lsn, 0)
              },
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "2"},
                log_offset: LogOffset.new(lsn, 2)
              }
            ]
          },
          %{
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "3"},
                log_offset: LogOffset.new(lsn, 4)
              }
            ]
          },
          %{
            changes: [
              %Changes.NewRecord{
                relation: {"public", "test_table"},
                record: %{"id" => "4"},
                log_offset: LogOffset.new(lsn, 6)
              }
            ]
          }
        ])

      expected_log_items = [
        [
          {LogOffset.new(lsn, 0), ~s'"public"."test_table"/"1"', :insert},
          {LogOffset.new(lsn, 2), ~s'"public"."test_table"/"2"', :insert}
        ],
        [{LogOffset.new(lsn, 4), ~s'"public"."test_table"/"3"', :insert}],
        [{LogOffset.new(lsn, 6), ~s'"public"."test_table"/"4"', :insert}]
      ]

      consumer_pid = Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
      shape_storage = Storage.for_shape(shape_handle, ctx.storage)
      enable_storage_tracer_for(consumer_pid)

      Enum.zip(fragments, expected_log_items)
      |> Enum.each(fn {fragment, expected_log_items} ->
        assert :ok = ShapeLogCollector.handle_event(fragment, ctx.stack_id)

        assert [{Storage, :append_fragment_to_log!, [log_items, _]}] =
                 Support.Trace.collect_traced_calls()

        assert expected_log_items ==
                 Enum.map(log_items, fn {log_offset, key, op, _json} -> {log_offset, key, op} end)
      end)

      # Nothing should be returned from the shape log until a fragment containing Commit is stored
      assert [] ==
               get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      # The latest storage offset corresponds to the only persisted snapshot chunk
      assert {:ok, LogOffset.new(0, 0)} == Storage.fetch_latest_offset(shape_storage)

      refute_receive {^ref, :new_changes, _}
      refute_receive {:flush_boundary_updated, _}

      commit_fragment =
        txn_fragment(
          xid,
          lsn,
          [
            %Changes.NewRecord{
              relation: {"public", "test_table"},
              record: %{"id" => "5"},
              log_offset: LogOffset.new(lsn, 8)
            }
          ],
          has_commit?: true
        )

      assert :ok = ShapeLogCollector.handle_event(commit_fragment, ctx.stack_id)

      last_log_offset = LogOffset.new(lsn, 8)

      assert [
               {Storage, :append_fragment_to_log!,
                [[{^last_log_offset, ~s'"public"."test_table"/"5"', :insert, _json}], _]},
               {Storage, :signal_txn_commit!, [^xid, _]}
             ] = Support.Trace.collect_traced_calls()

      assert [
               %{"key" => ~s'"public"."test_table"/"1"', "value" => %{"id" => "1"}},
               %{"key" => ~s'"public"."test_table"/"2"', "value" => %{"id" => "2"}},
               %{"key" => ~s'"public"."test_table"/"3"', "value" => %{"id" => "3"}},
               %{"key" => ~s'"public"."test_table"/"4"', "value" => %{"id" => "4"}},
               %{
                 "key" => ~s'"public"."test_table"/"5"',
                 "value" => %{"id" => "5"},
                 "headers" => %{"last" => true}
               }
             ] = get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)

      assert {:ok, last_log_offset} == Storage.fetch_latest_offset(shape_storage)

      assert_receive {^ref, :new_changes, ^last_log_offset}

      offset = last_log_offset.tx_offset
      assert_receive {:flush_boundary_updated, ^offset}
    end

    @tag with_pure_file_storage_opts: [flush_period: 1]
    test "flush notification for multi-fragment txn is not lost when storage flushes before commit fragment",
         %{stack_id: stack_id} = ctx do
      # Regression test for https://github.com/electric-sql/electric/issues/3985
      # Updated for deferred flush notification fix (#4063).
      #
      # When a multi-fragment transaction's non-commit fragments are flushed to disk
      # before the commit fragment is processed by ShapeLogCollector, the flush
      # notification was lost because FlushTracker wasn't tracking the shape's offsets.
      # This caused the shape to be stuck in the FlushTracker, blocking
      # the global flush offset from advancing.
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, stack_id)

      ref = Shapes.Consumer.register_for_changes(stack_id, shape_handle)

      register_as_replication_client(stack_id)

      xid = 11
      lsn = Lsn.from_integer(10)

      # Create non-commit fragments with matching changes
      fragment1 =
        txn_fragment(
          xid,
          lsn,
          [
            %Changes.NewRecord{
              relation: {"public", "test_table"},
              record: %{"id" => "1"},
              log_offset: LogOffset.new(lsn, 0)
            },
            %Changes.NewRecord{
              relation: {"public", "test_table"},
              record: %{"id" => "2"},
              log_offset: LogOffset.new(lsn, 2)
            }
          ],
          has_begin?: true
        )

      fragment2 =
        txn_fragment(
          xid,
          lsn,
          [
            %Changes.NewRecord{
              relation: {"public", "test_table"},
              record: %{"id" => "3"},
              log_offset: LogOffset.new(lsn, 4)
            }
          ],
          []
        )

      Support.Trace.trace_shape_log_collector_calls(
        pid: Shapes.Consumer.whereis(stack_id, shape_handle),
        functions: [:notify_flushed]
      )

      # Send non-commit fragments. With flush_period: 1ms, the storage will flush
      # almost immediately after writing.
      assert :ok = ShapeLogCollector.handle_event(fragment1, stack_id)
      assert :ok = ShapeLogCollector.handle_event(fragment2, stack_id)

      # With deferred flush notifications, notify_flushed is NOT called
      # after non-commit fragments. The flush is deferred until the commit.
      assert [] == Support.Trace.collect_traced_calls()

      # Now send the commit fragment. The commit fragment itself has NO matching
      # changes for the shape — all changes were in earlier fragments.
      commit_fragment =
        txn_fragment(
          xid,
          lsn,
          [
            %Changes.NewRecord{
              relation: {"public", "other_table"},
              record: %{"id" => "99"},
              log_offset: LogOffset.new(lsn, 6)
            }
          ],
          has_commit?: true
        )

      assert :ok = ShapeLogCollector.handle_event(commit_fragment, ctx.stack_id)
      assert_receive {^ref, :new_changes, _}, @receive_timeout

      # The deferred flush notification is sent after the commit. The exact
      # offset depends on alignment with txn_offset_mapping, so we only
      # verify that notify_flushed was called for this shape.
      assert [{ShapeLogCollector, :notify_flushed, [^stack_id, ^shape_handle, _offset]}] =
               Support.Trace.collect_traced_calls()

      # Flush boundary advances.
      tx_offset = commit_fragment.last_log_offset.tx_offset
      assert_receive {:flush_boundary_updated, ^tx_offset}, @receive_timeout
    end

    @tag with_pure_file_storage_opts: [flush_period: 10_000]
    test "flush notification offset is aligned when storage flushes before commit arrives at consumer",
         %{stack_id: stack_id} do
      # Regression test for https://github.com/electric-sql/electric/issues/4063
      #
      # When a non-commit fragment has enough data to trigger a buffer-size
      # flush (>= 64KB), the flushed offset predates the commit fragment's offset. The
      # FlushTracker used to keep the shape in the "pending" state forever, with no
      # follow-up notification from the consumer to unblock it.
      #
      # A buffer-size flush only writes; the datasync — and with it the :flushed
      # notification — comes from the commit, which advances the durable boundary over
      # everything the fragment wrote. The flush_period is set past the test's own
      # timeouts so the commit is the only thing that can produce that notification.

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, stack_id)

      ref = Shapes.Consumer.register_for_changes(stack_id, shape_handle)
      register_as_replication_client(stack_id)

      xid = 11
      lsn = Lsn.from_integer(10)
      relevant_change_offset = LogOffset.new(lsn, 0)

      # The fragment has a large shape-relevant record (>64KB) that triggers a
      # buffer-size flush during write, PLUS a non-matching record at a higher
      # offset. This means the source fragment's last_log_offset is higher than
      # the shape's last written offset — just like in production where
      # transactions touch multiple tables.
      padding = String.duplicate("x", 70_000)

      non_commit_fragment =
        txn_fragment(
          xid,
          lsn,
          [
            %Changes.NewRecord{
              relation: {"public", "test_table"},
              record: %{"id" => "1", "value" => padding},
              log_offset: relevant_change_offset
            },
            # This change does NOT match shape1 (test_table) but raises the
            # fragment's last_log_offset above the shape's written offset.
            %Changes.NewRecord{
              relation: {"public", "other_table"},
              record: %{"id" => "2"},
              log_offset: LogOffset.new(lsn, 50)
            }
          ],
          has_begin?: true
        )

      # Commit fragment has only a change for a different table. The consumer
      # writes nothing for it but still finalises the pending transaction,
      # populating txn_offset_mapping.
      commit_fragment =
        txn_fragment(
          xid,
          lsn,
          [
            %Changes.NewRecord{
              relation: {"public", "other_table"},
              record: %{"id" => "99"},
              log_offset: LogOffset.new(lsn, 100)
            }
          ],
          has_commit?: true
        )

      Support.Trace.trace_shape_log_collector_calls(
        pid: Shapes.Consumer.whereis(stack_id, shape_handle),
        functions: [:notify_flushed]
      )

      assert :ok = ShapeLogCollector.handle_event(non_commit_fragment, stack_id)

      # The buffer-size flush wrote the large record but did not sync it, so nothing
      # notifies the collector mid-transaction.
      assert [] == Support.Trace.collect_traced_calls()

      # Send the commit fragment to finalize the transaction.
      assert :ok = ShapeLogCollector.handle_event(commit_fragment, stack_id)

      # Consumer has processed the relevant change...
      assert_receive {^ref, :new_changes, ^relevant_change_offset}, @receive_timeout

      # ...and the commit's sync advances the flush boundary.
      tx_offset = commit_fragment.last_log_offset.tx_offset
      assert_receive {:flush_boundary_updated, ^tx_offset}, @receive_timeout

      # The deferred flush notification carried the aligned offset (the commit fragment's
      # last_log_offset), not the mid-transaction offset of the buffer-size flush.
      commit_last_log_offset = commit_fragment.last_log_offset

      assert [
               {ShapeLogCollector, :notify_flushed,
                [^stack_id, ^shape_handle, ^commit_last_log_offset]}
             ] = Support.Trace.collect_traced_calls()
    end

    @tag with_pure_file_storage_opts: [flush_period: 1]
    test "dead consumer holds the flush boundary only until the stall check removes its shape",
         ctx do
      {shape_handle1, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      {shape_handle2, _} = ShapeCache.get_or_create_shape_handle(@shape2, ctx.stack_id)
      ref1 = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle1)
      ref2 = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle2)

      :started = ShapeCache.await_snapshot_start(shape_handle1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle2, ctx.stack_id)

      register_as_replication_client(ctx.stack_id)

      lsn1 = Lsn.from_integer(10)

      # First txn affects both shapes
      txn1 =
        complete_txn_fragment(11, lsn1, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(lsn1, 0)
          },
          %Changes.NewRecord{
            relation: {"public", "other_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(lsn1, 2)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn1, ctx.stack_id)
      assert_receive {^ref1, :new_changes, _}, @receive_timeout
      assert_receive {^ref2, :new_changes, _}, @receive_timeout

      # Both consumers flush. We get two flush boundary notifications because
      # at the time of the first consumer flush FlushTracker didn't yet have a real
      # last_global_flushed_offset, so it eagerly confirms that a "virtual previous txn" with
      # offset (10 - 1) - 1 has definitely been flushed.
      # When the second consumer's flush arrives at it, it can see that there are no more
      # pending flushes for lsn=10 and so it has definitely been flushed now.
      assert_receive {:flush_boundary_updated, 8}, @receive_timeout
      assert_receive {:flush_boundary_updated, 10}, @receive_timeout

      # Terminate the consumer for shape2. Using :shutdown as the exit reason
      # means ShapeCleaner.handle_writer_termination/3 does NOT remove the shape
      # or its registry entry: the shape stays valid, with a dead consumer.
      dead_consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle2)
      dead_ref = Process.monitor(dead_consumer_pid)
      Process.exit(dead_consumer_pid, :shutdown)
      assert_receive {:DOWN, ^dead_ref, :process, ^dead_consumer_pid, :shutdown}

      lsn2 = Lsn.from_integer(20)

      # Second txn affects both shapes, but the dead consumer won't flush
      txn2 =
        complete_txn_fragment(12, lsn2, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "2"},
            log_offset: LogOffset.new(lsn2, 0)
          },
          %Changes.NewRecord{
            relation: {"public", "other_table"},
            record: %{"id" => "2"},
            log_offset: LogOffset.new(lsn2, 2)
          }
        ])

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert :ok = ShapeLogCollector.handle_event(txn2, ctx.stack_id)
        end)

      assert log =~
               ~s'Consumer processes crashed or missing during broadcast: %{#{inspect(shape_handle2)} => :noproc}'

      assert_receive {^ref1, :new_changes, _}, @receive_timeout

      # shape2 is still valid and never received txn2, so the boundary must not pass it yet.
      refute_receive {:flush_boundary_updated, 20}

      # The stall check removes the shape, and only then does the boundary move.
      Electric.StackConfig.put(ctx.stack_id, :flush_stall_grace_period, 20)
      Electric.StackConfig.put(ctx.stack_id, :flush_stall_boot_grace, 0)
      Process.sleep(50)

      ctx.stack_id
      |> ShapeLogCollector.name()
      |> GenServer.whereis()
      |> send(:check_stalled_flushes)

      assert_receive {:flush_boundary_updated, 20}, @receive_timeout
      assert :error = Shapes.fetch_shape_by_handle(ctx.stack_id, shape_handle2)

      lsn3 = Lsn.from_integer(30)

      # Third txn affects only the live shape
      txn3 =
        complete_txn_fragment(13, lsn3, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "3"},
            log_offset: LogOffset.new(lsn3, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn3, ctx.stack_id)
      assert_receive {^ref1, :new_changes, _}, @receive_timeout

      # shape1 has flushed all the way through lsn 30 so that's what we expect FlushTracker to
      # advance its confirmed offset to.
      assert_receive {:flush_boundary_updated, 30}, @receive_timeout
    end

    for busy_catalog? <- [false, true] do
      @tag with_pure_file_storage_opts: [flush_period: 1]
      test "a consumer that crashes on a commit loses its shape before the boundary passes it#{if busy_catalog?, do: ", the catalog busy past its deadline"}",
           ctx do
        {shape_handle1, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
        {shape_handle2, _} = ShapeCache.get_or_create_shape_handle(@shape2, ctx.stack_id)
        ref1 = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle1)

        :started = ShapeCache.await_snapshot_start(shape_handle1, ctx.stack_id)
        :started = ShapeCache.await_snapshot_start(shape_handle2, ctx.stack_id)

        register_as_replication_client(ctx.stack_id)

        collector = ctx.stack_id |> ShapeLogCollector.name() |> GenServer.whereis()
        crashing_consumer = Consumer.whereis(ctx.stack_id, shape_handle2)
        crash_ref = Process.monitor(crashing_consumer)
        parent = self()

        # The real removal chain runs inside the collector here, not a stub: the consumer for
        # shape2 raises while it writes the commit, and its own async termination cleanup is
        # gated so only the collector's synchronous removal can clear the still-present shape.
        Repatch.patch(
          ShapeCache.ShapeCleaner,
          :handle_writer_termination,
          [mode: :shared],
          fn stack_id, handle, reason ->
            if handle == shape_handle2,
              do: :ok,
              else:
                Repatch.real(
                  ShapeCache.ShapeCleaner.handle_writer_termination(stack_id, handle, reason)
                )
          end
        )

        Repatch.patch(ShapeCache.Storage, :append_to_log!, [mode: :shared], fn items, writer ->
          if self() == crashing_consumer,
            do: raise("write failed"),
            else: Repatch.real(ShapeCache.Storage.append_to_log!(items, writer))
        end)

        Repatch.patch(ShapeCache.Storage, :append_fragment_to_log!, [mode: :shared], fn items,
                                                                                        writer ->
          if self() == crashing_consumer,
            do: raise("write failed"),
            else: Repatch.real(ShapeCache.Storage.append_fragment_to_log!(items, writer))
        end)

        Repatch.allow(self(), crashing_consumer)

        collector_calls = :atomics.new(1, [])

        Repatch.patch(ShapeCache.ShapeStatus, :remove_shape, [mode: :shared], fn stack_id,
                                                                                 handle,
                                                                                 timeout ->
          if self() == collector and handle == shape_handle2 do
            attempt = :atomics.add_get(collector_calls, 1, 1)

            if unquote(busy_catalog?) and attempt == 1 do
              # The collector's first catalog write meets a connection held past its checkout
              # deadline, as a storm of shape requests can hold it.
              exit({:timeout, {NimblePool, :checkout, [:shape_db]}})
            else
              result =
                Repatch.real(ShapeCache.ShapeStatus.remove_shape(stack_id, handle, timeout))

              send(parent, {:collector_remove_shape, attempt, result})
              result
            end
          else
            Repatch.real(ShapeCache.ShapeStatus.remove_shape(stack_id, handle, timeout))
          end
        end)

        Repatch.allow(self(), collector)

        lsn = Lsn.from_integer(10)

        txn =
          complete_txn_fragment(11, lsn, [
            %Changes.NewRecord{
              relation: {"public", "test_table"},
              record: %{"id" => "1"},
              log_offset: LogOffset.new(lsn, 0)
            },
            %Changes.NewRecord{
              relation: {"public", "other_table"},
              record: %{"id" => "1"},
              log_offset: LogOffset.new(lsn, 2)
            }
          ])

        ExUnit.CaptureLog.capture_log(fn ->
          assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
        end)

        assert_receive {:DOWN, ^crash_ref, :process, ^crashing_consumer, {%RuntimeError{}, _}},
                       @receive_timeout

        # Removed by the collector itself (still present when its call ran), and the collector
        # survived doing it. In the busy-catalog variant, the collector retried past the timeout.
        expected_attempt = if unquote(busy_catalog?), do: 2, else: 1
        assert_received {:collector_remove_shape, ^expected_attempt, :ok}
        assert :atomics.get(collector_calls, 1) >= expected_attempt
        assert :error = Shapes.fetch_shape_by_handle(ctx.stack_id, shape_handle2)
        assert collector == ctx.stack_id |> ShapeLogCollector.name() |> GenServer.whereis()

        assert_receive {^ref1, :new_changes, _}, @receive_timeout
        assert_receive {:flush_boundary_updated, 10}, @receive_timeout
      end
    end

    test "UPDATE during pending move-in is converted to INSERT and query result skips duplicate key",
         ctx do
      # This test exposes an edge case where:
      # 1. A move-in query starts (snapshot xmin = 90)
      # 2. An UPDATE (xid = 100) arrives and is converted to INSERT
      # 3. Move-in query completes with the same key
      # 4. EXPECTED: Query result should skip the key (already processed at xid 100 > snapshot xmin 90)
      # 5. ACTUAL BUG: Query result creates a duplicate INSERT

      parent = self()

      # Mock query_move_in_async to simulate a query without hitting the database
      Repatch.patch(
        Electric.Shapes.Consumer.Effects,
        :query_move_in_async,
        [mode: :shared],
        fn _task_sup, _consumer_state, _buffering_state, consumer_pid ->
          send(parent, {:query_requested, consumer_pid})

          :ok
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Consumer)

      {shape_handle, _} =
        ShapeCache.get_or_create_shape_handle(@shape_with_subquery, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      {:ok, shape} = Electric.Shapes.fetch_shape_by_handle(ctx.stack_id, shape_handle)
      [_dep_handle] = shape.shape_dependencies_handles

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      ShapeLogCollector.handle_event(
        complete_txn_fragment(100, Lsn.from_integer(50), [
          %Changes.NewRecord{
            relation: {"public", "other_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(Lsn.from_integer(50), 0)
          }
        ]),
        ctx.stack_id
      )

      assert_receive {:query_requested, ^consumer_pid}

      # Snapshot here is intentionally before the update to make sure the update is considered shadowing
      send(consumer_pid, {:pg_snapshot_known, {90, 95, []}})

      # Now send an UPDATE (xid = 100) before move-in query completes
      # This should be converted to INSERT
      lsn = Lsn.from_integer(100)
      xid = 100

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.UpdatedRecord{
            relation: {"public", "test_table"},
            old_record: %{"id" => "1"},
            key: ~s'"public"."test_table"/"1"',
            record: %{"id" => "1", "value" => "updated"},
            log_offset: LogOffset.new(lsn, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      send_stored_move_in_complete(
        consumer_pid,
        shape_storage,
        [
          [
            ~s'"public"."test_table"/"1"',
            [],
            Jason.encode!(%{
              "key" => ~s'"public"."test_table"/"1"',
              "value" => %{"id" => "1", "value" => "old"},
              "headers" => %{
                "operation" => "insert",
                "relation" => ["public", "test_table"]
              }
            })
          ]
        ],
        Lsn.from_integer(100)
      )

      assert_receive {^ref, :new_changes, _offset}, @receive_timeout

      # Check storage for operations
      assert [
               %{"headers" => %{"event" => "move-in"}},
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => ~s'"public"."test_table"/"1"',
                 "value" => %{"id" => "1", "value" => "old"}
               },
               %{
                 "headers" => %{
                   "control" => "snapshot-end",
                   "xmin" => "90",
                   "xmax" => "95",
                   "xip_list" => []
                 }
               },
               %{
                 "headers" => %{"operation" => "update", "txids" => [100]},
                 "key" => ~s'"public"."test_table"/"1"'
               }
             ] = get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)
    end

    test "consumer splices a pending move-in on global_last_seen_lsn broadcast", ctx do
      parent = self()

      Repatch.patch(
        Electric.Shapes.Consumer.Effects,
        :query_move_in_async,
        [mode: :shared],
        fn _task_sup, _consumer_state, _buffering_state, consumer_pid ->
          send(parent, {:query_requested, consumer_pid})
          :ok
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Consumer)

      {shape_handle, _} =
        ShapeCache.get_or_create_shape_handle(@shape_with_subquery, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      ShapeLogCollector.handle_event(
        complete_txn_fragment(100, Lsn.from_integer(50), [
          %Changes.NewRecord{
            relation: {"public", "other_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(Lsn.from_integer(50), 0)
          }
        ]),
        ctx.stack_id
      )

      assert_receive {:query_requested, ^consumer_pid}

      send(consumer_pid, {:pg_snapshot_known, {100, 300, []}})

      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      send_stored_move_in_complete(
        consumer_pid,
        shape_storage,
        [
          [
            ~s'"public"."test_table"/"1"',
            [],
            Jason.encode!(%{
              "key" => ~s'"public"."test_table"/"1"',
              "value" => %{"id" => "1", "value" => "old"},
              "headers" => %{
                "operation" => "insert",
                "relation" => ["public", "test_table"]
              }
            })
          ]
        ],
        Lsn.from_integer(100)
      )

      refute_receive {^ref, :new_changes, _}, 100

      assert :ok = LsnTracker.broadcast_last_seen_lsn(ctx.stack_id, 100)
      assert_receive {^ref, :new_changes, _offset}, @receive_timeout

      assert [
               %{"headers" => %{"event" => "move-in"}},
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => ~s'"public"."test_table"/"1"',
                 "value" => %{"id" => "1", "value" => "old"}
               },
               %{
                 "headers" => %{
                   "control" => "snapshot-end",
                   "xmin" => "100",
                   "xmax" => "300",
                   "xip_list" => []
                 }
               }
             ] = get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)
    end

    test "consumer replays the latest broadcast when subscribing for a move-in", ctx do
      parent = self()

      Repatch.patch(
        Electric.Shapes.Consumer.Effects,
        :query_move_in_async,
        [mode: :shared],
        fn _task_sup, _consumer_state, _buffering_state, consumer_pid ->
          send(parent, {:query_requested, consumer_pid})
          :ok
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Consumer)

      {shape_handle, _} =
        ShapeCache.get_or_create_shape_handle(@shape_with_subquery, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      {:ok, shape} = Electric.Shapes.fetch_shape_by_handle(ctx.stack_id, shape_handle)
      [dep_handle] = shape.shape_dependencies_handles

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      assert :ok = LsnTracker.broadcast_last_seen_lsn(ctx.stack_id, 100)

      send(
        consumer_pid,
        {:materializer_changes, dep_handle,
         %{
           move_in: [{1, "1"}],
           move_out: []
         }}
      )

      assert_receive {:query_requested, ^consumer_pid}

      send(consumer_pid, {:pg_snapshot_known, {100, 300, []}})

      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      send_stored_move_in_complete(
        consumer_pid,
        shape_storage,
        [
          [
            ~s'"public"."test_table"/"1"',
            [],
            Jason.encode!(%{
              "key" => ~s'"public"."test_table"/"1"',
              "value" => %{"id" => "1", "value" => "old"},
              "headers" => %{
                "operation" => "insert",
                "relation" => ["public", "test_table"]
              }
            })
          ]
        ],
        Lsn.from_integer(100)
      )

      assert_receive {^ref, :new_changes, _offset}, @receive_timeout

      assert [
               %{"headers" => %{"event" => "move-in"}},
               %{
                 "headers" => %{"operation" => "insert"},
                 "key" => ~s'"public"."test_table"/"1"',
                 "value" => %{"id" => "1", "value" => "old"}
               },
               %{
                 "headers" => %{
                   "control" => "snapshot-end",
                   "xmin" => "100",
                   "xmax" => "300",
                   "xip_list" => []
                 }
               }
             ] = get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)
    end

    test "consumer closes an empty move-in with a snapshot-end", ctx do
      parent = self()

      Repatch.patch(
        Electric.Shapes.Consumer.Effects,
        :query_move_in_async,
        [mode: :shared],
        fn _task_sup, _consumer_state, _buffering_state, consumer_pid ->
          send(parent, {:query_requested, consumer_pid})
          :ok
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Consumer)

      {shape_handle, _} =
        ShapeCache.get_or_create_shape_handle(@shape_with_subquery, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      {:ok, shape} = Electric.Shapes.fetch_shape_by_handle(ctx.stack_id, shape_handle)
      [dep_handle] = shape.shape_dependencies_handles

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      assert :ok = LsnTracker.broadcast_last_seen_lsn(ctx.stack_id, 100)

      send(
        consumer_pid,
        {:materializer_changes, dep_handle, %{move_in: [{1, "1"}], move_out: []}}
      )

      assert_receive {:query_requested, ^consumer_pid}

      send(consumer_pid, {:pg_snapshot_known, {100, 300, []}})

      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      # The move-in query found no rows.
      send_stored_move_in_complete(consumer_pid, shape_storage, [], Lsn.from_integer(100))

      assert_receive {^ref, :new_changes, _offset}, @receive_timeout

      assert [
               %{"headers" => %{"event" => "move-in"}},
               %{
                 "headers" => %{
                   "control" => "snapshot-end",
                   "xmin" => "100",
                   "xmax" => "300",
                   "xip_list" => []
                 }
               }
             ] = get_log_items_from_storage(LogOffset.last_before_real_offsets(), shape_storage)
    end

    test "consumer startup seeds the stack-scoped subquery index", ctx do
      alias Electric.Shapes.Filter.Indexes.SubqueryIndex

      {shape_handle, _} =
        ShapeCache.get_or_create_shape_handle(@shape_with_subquery, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      # The consumer should have seeded the SubqueryIndex during initialization
      index = SubqueryIndex.for_stack(ctx.stack_id)
      assert index != nil

      # The shape should be registered with positions (by Filter.add_shape)
      assert SubqueryIndex.has_positions?(index, shape_handle)

      # The shape should be marked ready (no longer in fallback) once
      # the consumer has seeded the index. After await_snapshot_start returns
      # the consumer has completed initialization including subquery seeding.
      {:ok, _shape} = Electric.Shapes.fetch_shape_by_handle(ctx.stack_id, shape_handle)

      # The consumer seeds the index via SubqueryIndex.for_stack, but the
      # index is also modified by the Filter (which runs in the
      # ShapeLogCollector process). Check that the shape has positions
      # and that membership entries are correct (empty views for a fresh shape).
      positions = SubqueryIndex.positions_for_shape(index, shape_handle)
      assert length(positions) > 0

      # Verify the index is accessible and has retained node registrations.
      assert positions == SubqueryIndex.positions_for_shape(index, shape_handle)
    end

    test "consumer steady dependency move_in adds value to the subquery index", ctx do
      alias Electric.Shapes.Filter.Indexes.SubqueryIndex

      parent = self()

      Repatch.patch(
        Electric.Shapes.Consumer.Effects,
        :query_move_in_async,
        [mode: :shared],
        fn _task_sup, _consumer_state, _buffering_state, consumer_pid ->
          send(parent, {:query_requested, consumer_pid})
          :ok
        end
      )

      Support.TestUtils.activate_mocks_for_descendant_procs(Consumer)

      {shape_handle, _} =
        ShapeCache.get_or_create_shape_handle(@shape_with_subquery, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      index = SubqueryIndex.for_stack(ctx.stack_id)
      {:ok, _shape} = Electric.Shapes.fetch_shape_by_handle(ctx.stack_id, shape_handle)

      # Before any dependency changes, the index has empty membership
      refute SubqueryIndex.member?(index, shape_handle, ["$sublink", "0"], 1)

      # Send a new record for the dependency table to trigger a move_in
      ShapeLogCollector.handle_event(
        complete_txn_fragment(100, Lsn.from_integer(50), [
          %Changes.NewRecord{
            relation: {"public", "other_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(Lsn.from_integer(50), 0)
          }
        ]),
        ctx.stack_id
      )

      # Wait for the consumer to process the event and request a move_in query
      assert_receive {:query_requested, consumer_pid}

      # During buffering, the value should have been added to the index
      # (union for positive dependency: before ∪ after)
      assert SubqueryIndex.member?(index, shape_handle, ["$sublink", "0"], 1)

      # Complete the move_in query to transition back to steady state
      send(consumer_pid, {:pg_snapshot_known, {100, 300, []}})

      shape_storage = Storage.for_shape(shape_handle, ctx.storage)

      send_stored_move_in_complete(
        consumer_pid,
        shape_storage,
        [
          [
            ~s'"public"."test_table"/"1"',
            [],
            Jason.encode!(%{
              "key" => ~s'"public"."test_table"/"1"',
              "value" => %{"id" => "1", "value" => "val"},
              "headers" => %{
                "operation" => "insert",
                "relation" => ["public", "test_table"]
              }
            })
          ]
        ],
        Lsn.from_integer(100)
      )

      # Allow the consumer to process the completion
      assert :ok = LsnTracker.broadcast_last_seen_lsn(ctx.stack_id, 100)
      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)
      assert_receive {^ref, :new_changes, _offset}, @receive_timeout

      # After move_in completes, value should still be in the index (now steady state)
      assert SubqueryIndex.member?(index, shape_handle, ["$sublink", "0"], 1)
    end

    test "consumer cleanup removes shape rows from the subquery index", ctx do
      alias Electric.Shapes.Filter.Indexes.SubqueryIndex

      {shape_handle, _} =
        ShapeCache.get_or_create_shape_handle(@shape_with_subquery, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      index = SubqueryIndex.for_stack(ctx.stack_id)
      assert SubqueryIndex.has_positions?(index, shape_handle)

      # Monitor the consumer so we know when cleanup finishes
      consumer_name = Shapes.Consumer.name(ctx.stack_id, shape_handle)
      consumer_pid = GenServer.whereis(consumer_name)
      ref = Process.monitor(consumer_pid)

      expect_shape_status(remove_shape: fn _, ^shape_handle, _ -> :ok end)
      ShapeCache.clean_shape(shape_handle, ctx.stack_id)

      # Wait for consumer to shut down, flushing any other messages first
      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, _reason}, 5000

      # The ShapeLogCollector removes the shape from the filter asynchronously, so after
      # cleanup the shape's rows leave the index shortly after the consumer is gone.
      assert wait_until(fn -> not SubqueryIndex.has_positions?(index, shape_handle) end)
    end

    test "dependency consumer survives a :noproc from its materializer without removing the shape",
         ctx do
      # During a stack shutdown, a dependency consumer's inline call into its
      # materializer can race the materializer's death and exit with :noproc.
      # notify_materializer_of_new_changes/3 absorbs that exit so the pending
      # monitored :DOWN drives a clean stop, rather than the consumer exiting
      # with a non-shutdown reason that routes through handle_writer_termination
      # and removes the shape from disk.

      # Make the dependency consumer's notification call into the materializer
      # exit exactly as a GenServer.call to an already-dead process would.
      Repatch.patch(Consumer.Materializer, :new_changes, [mode: :shared], fn _, _, _ ->
        exit({:noproc, {GenServer, :call, [:materializer, :new_changes, 5000]}})
      end)

      Support.TestUtils.activate_mocks_for_descendant_procs(Consumer)

      # The consumer must stay alive and never remove the shape, so fail
      # loudly if remove_shape is called.
      patch_shape_status(
        remove_shape: fn _, handle, _ ->
          raise "Unexpected remove_shape for #{handle}"
        end
      )

      {shape_handle, _} =
        ShapeCache.get_or_create_shape_handle(@shape_with_subquery, ctx.stack_id)

      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      {:ok, shape} = Electric.Shapes.fetch_shape_by_handle(ctx.stack_id, shape_handle)
      [dep_handle] = shape.shape_dependencies_handles

      dep_consumer = Consumer.whereis(ctx.stack_id, dep_handle)
      assert is_pid(dep_consumer)
      ref = Process.monitor(dep_consumer)

      # A change to the dependency table makes the dependency consumer notify
      # its materializer — hitting the patched, exiting call.
      ShapeLogCollector.handle_event(
        complete_txn_fragment(100, Lsn.from_integer(50), [
          %Changes.NewRecord{
            relation: {"public", "other_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(Lsn.from_integer(50), 0)
          }
        ]),
        ctx.stack_id
      )

      # The dependency consumer absorbs the :noproc, stays alive, and the
      # shape is not removed.
      refute_receive {:DOWN, ^ref, :process, _, _}, 500
      assert Consumer.whereis(ctx.stack_id, dep_handle) == dep_consumer
    end

    test "logs both handles and cleans up when a dependency materializer exits during subscribe",
         ctx do
      parent = self()

      Repatch.patch(Consumer.Materializer, :subscribe, [mode: :shared], fn pid ->
        [{Consumer.Materializer, dep_handle}] =
          Registry.keys(Electric.ProcessRegistry.registry_name(ctx.stack_id), pid)

        send(parent, {:subscribing_to, dep_handle})
        exit({:noproc, {GenServer, :call, [pid, :subscribe, :infinity]}})
      end)

      Support.TestUtils.activate_mocks_for_descendant_procs(Consumer)

      log =
        ExUnit.CaptureLog.capture_log([level: :warning], fn ->
          {shape_handle, _} =
            ShapeCache.get_or_create_shape_handle(@shape_with_subquery, ctx.stack_id)

          assert_receive {:subscribing_to, dep_handle}, @receive_timeout
          send(parent, {:handles, shape_handle, dep_handle})

          assert wait_until(fn ->
                   Consumer.whereis(ctx.stack_id, shape_handle) == nil and
                     Shapes.fetch_shape_by_handle(ctx.stack_id, shape_handle) == :error
                 end)
        end)

      assert_receive {:handles, shape_handle, dep_handle}
      assert log =~ "Materializer for shape is not alive, invalidating shape #{shape_handle}"
      assert log =~ dep_handle
      refute log =~ "terminating"
    end

    test "logs both handles and cleans up when a dependency materializer is missing", ctx do
      dep_handle = "missing-dependency-handle"
      shape_handle = "outer-missing-dep-handle"
      shape = %{@shape_with_subquery | shape_dependencies_handles: [dep_handle]}

      log =
        ExUnit.CaptureLog.capture_log([level: :warning], fn ->
          {:ok, consumer_pid} =
            Shapes.DynamicConsumerSupervisor.start_shape_consumer(ctx.stack_id, %{
              stack_id: ctx.stack_id,
              shape_handle: shape_handle,
              shape: shape,
              opts: %{action: :create}
            })

          ref = Process.monitor(consumer_pid)

          assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :cleanup}},
                         @receive_timeout
        end)

      assert log =~ "Materializer for shape is not alive, invalidating shape #{shape_handle}"
      assert log =~ dep_handle
      refute log =~ "terminating"
    end

    test "stopping a consumer with a tagged cleanup reason logs a notice and no error", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert is_pid(consumer_pid)
      ref = Process.monitor(consumer_pid)
      reason = ShapeCache.ShapeCleaner.consumer_cleanup_reason("shape_generation_gc")

      log =
        ExUnit.CaptureLog.capture_log([level: :notice], fn ->
          assert :ok =
                   ShapeCache.ShapeCleaner.remove_shapes(ctx.stack_id, [shape_handle], reason)

          assert_receive {:DOWN, ^ref, :process, ^consumer_pid, ^reason}, @receive_timeout
        end)

      assert log =~ "Removing shape #{inspect(shape_handle)}: shape_generation_gc"
      refute log =~ "terminating"
      refute log =~ "abnormal shutdown"
    end
  end

  defp refute_storage_calls_for_txn_fragment(shape_handle) do
    refute_receive {Support.TestStorage, :append_to_log!, ^shape_handle, _}
    refute_receive {Support.TestStorage, :append_fragment_to_log!, ^shape_handle, _}
    refute_receive {Support.TestStorage, :signal_txn_commit!, ^shape_handle, _}
  end

  defp assert_consumer_shutdown(stack_id, shape_handle, fun, timeout \\ 5000) do
    # The snapshotter may finish independently as soon as the snapshot exists.
    # Let that exit complete before observing the shutdown caused by the truncate.
    if snapshotter = GenServer.whereis(Shapes.Consumer.Snapshotter.name(stack_id, shape_handle)) do
      ref = Process.monitor(snapshotter)

      assert_receive {:DOWN, ^ref, :process, ^snapshotter, reason}
                     when reason in [:normal, :noproc],
                     timeout
    end

    pid = Shapes.Consumer.whereis(stack_id, shape_handle)
    ref = Process.monitor(pid)
    fun.()

    assert_receive {:DOWN, ^ref, :process, ^pid, reason}
                   when reason in [:shutdown, {:shutdown, :cleanup}],
                   timeout
  end

  defp enable_storage_tracer_for(consumer_pid) do
    Support.Trace.trace_storage_calls(
      pid: consumer_pid,
      functions: [:append_to_log!, :append_fragment_to_log!, :signal_txn_commit!]
    )
  end

  describe "process gc configuration" do
    setup [
      :with_registry,
      :with_in_memory_storage,
      :with_shape_status,
      :with_lsn_tracker,
      :with_persistent_kv,
      :with_status_monitor,
      :with_dynamic_consumer_supervisor,
      :with_noop_publication_manager,
      :with_shape_cleaner
    ]

    setup ctx do
      start_link_supervised!({
        ShapeLogCollector.Supervisor,
        stack_id: ctx.stack_id, persistent_kv: ctx.persistent_kv, inspector: @base_inspector
      })

      ShapeLogCollector.mark_as_ready(ctx.stack_id)
      [shape_position: @shape_position]
    end

    @tag process_spawn_opts: %{consumer: [fullsweep_after: 4, priority: :high]}
    test "spawn_opts are correctly passed to consumer process", ctx do
      support_test_storage_wrap(ctx, @shape_handle1, @shape1)

      {:ok, consumer} =
        start_supervised(
          {Consumer,
           %{
             shape_handle: @shape_handle1,
             stack_id: ctx.stack_id
           }},
          id: {Consumer, @shape_handle1}
        )

      Consumer.initialize_shape(consumer, @shape1, %{action: :create})
      assert_receive {Support.TestStorage, :init_writer!, @shape_handle1, @shape1}
      :started = Consumer.await_snapshot_start(ctx.stack_id, @shape_handle1)

      info = Process.info(consumer)

      assert info[:priority] == :high
      assert info[:garbage_collection][:fullsweep_after] == 4
    end
  end

  defp support_test_storage_wrap(ctx, shape_handle, shape) do
    %{snapshot_xmin: xmin} = shape_status(shape_handle, ctx)
    shapes = %{shape_handle => shape}

    storage =
      Support.TestStorage.wrap(ctx.storage, %{
        shape_handle => [
          {:mark_snapshot_as_started, []},
          {:set_pg_snapshot, [%{xmin: xmin, xmax: xmin + 1, xip_list: [xmin]}]}
        ]
      })

    Electric.StackConfig.put(ctx.stack_id, Electric.ShapeCache.Storage, storage)
    Electric.StackConfig.put(ctx.stack_id, :inspector, @base_inspector)

    patch_shape_status(fetch_shape_by_handle: fn _, sh -> Map.fetch(shapes, sh) end)

    Support.TestUtils.activate_mocks_for_descendant_procs(Consumer)
    Support.TestUtils.activate_mocks_for_descendant_procs(Electric.ShapeCache.ShapeCleaner)
    :ok
  end

  describe "should_force_gc?/5" do
    # All tests pass explicit now_ms / last_gc_at / min_interval_ms so they are
    # fully deterministic and do not depend on wall-clock time.

    test "false when threshold is nil (adaptive GC disabled)" do
      refute Electric.Shapes.Consumer.should_force_gc?(1_000_000, nil, nil, 5_000, 1_000)
    end

    test "true when heap over threshold and consumer has never forced a GC (last_gc_at nil)" do
      # 1_000 bytes > threshold of 1 byte
      assert Electric.Shapes.Consumer.should_force_gc?(1_000, 1, nil, 5_000, 1_000)
    end

    test "false when heap over threshold but interval has not elapsed" do
      # last_gc_at=4_500, now=5_000 → delta=500 < min_interval=1_000 → no GC
      refute Electric.Shapes.Consumer.should_force_gc?(1_000, 1, 4_500, 5_000, 1_000)
    end

    test "true when heap over threshold and interval has elapsed" do
      # last_gc_at=3_000, now=5_000 → delta=2_000 >= min_interval=1_000 → GC
      assert Electric.Shapes.Consumer.should_force_gc?(1_000, 1, 3_000, 5_000, 1_000)
    end

    test "true at exactly the min interval boundary" do
      # last_gc_at=4_000, now=5_000 → delta=1_000 == min_interval=1_000 → GC
      assert Electric.Shapes.Consumer.should_force_gc?(1_000, 1, 4_000, 5_000, 1_000)
    end

    test "false when heap is under threshold regardless of timing" do
      # heap=1 byte; threshold=1_000 bytes → under
      refute Electric.Shapes.Consumer.should_force_gc?(1, 1_000, nil, 5_000, 1_000)
    end

    test "false when heap is under threshold even if interval would have elapsed" do
      refute Electric.Shapes.Consumer.should_force_gc?(1, 1_000, 0, 5_000, 1_000)
    end

    test "false when heap exactly equals threshold (strict comparison)" do
      refute Electric.Shapes.Consumer.should_force_gc?(1_000, 1_000, nil, 5_000, 1_000)
    end
  end

  describe "adaptive GC after fragment processing" do
    @describetag :tmp_dir

    setup do
      %{inspector: @base_inspector, pool: nil}
    end

    setup [
      :with_registry,
      :with_pure_file_storage,
      :with_shape_status,
      :with_lsn_tracker,
      :with_log_chunking,
      :with_persistent_kv,
      :with_async_deleter,
      :with_shape_cleaner,
      :with_shape_log_collector,
      :with_noop_publication_manager,
      :with_status_monitor
    ]

    setup(ctx) do
      delay_snapshot_creation? = Map.get(ctx, :delay_snapshot_creation?)
      test_pid = self()

      patch_snapshotter(fn parent, shape_handle, _shape, %{snapshot_fun: snapshot_fun} ->
        if delay_snapshot_creation? do
          receive do
            {^test_pid, :resume} -> :ok
          end
        end

        pg_snapshot = {10, 11, [10]}
        GenServer.cast(parent, {:pg_snapshot_known, shape_handle, pg_snapshot})
        GenServer.cast(parent, {:snapshot_started, shape_handle})
        snapshot_fun.([])
      end)

      Electric.StackConfig.put(ctx.stack_id, :shape_hibernate_after, 10_000)
      :ok
    end

    setup ctx do
      %{consumer_supervisor: consumer_supervisor, shape_cache: shape_cache} =
        Support.ComponentSetup.with_shape_cache(ctx)

      %{
        consumer_supervisor: consumer_supervisor,
        shape_cache: shape_cache
      }
    end

    test "GC runs when heap exceeds tiny threshold", ctx do
      Electric.StackConfig.put(ctx.stack_id, :consumer_gc_heap_threshold, 1)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      xid = 11
      lsn = Lsn.from_integer(10)
      large_binary = :binary.copy(<<0>>, 200_000)

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1", "value" => large_binary},
            log_offset: LogOffset.new(lsn, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
      assert_receive {^ref, :new_changes, _}, @receive_timeout

      # GC runs in the deferred {:continue, :maybe_gc} after the reply. A synchronous
      # call is queued behind the pending continue, so :sys.get_state returns only
      # once the GC has run — and lets us read last_forced_gc_at, which the consumer
      # stamps iff it forced a sweep. That is a direct signal of our decision,
      # immune to natural BEAM GCs and heap-size timing.
      assert %{last_forced_gc_at: forced_at} = :sys.get_state(consumer_pid)

      refute is_nil(forced_at),
             "threshold=1 keeps the heap over threshold, so a forced GC should be recorded"
    end

    test "GC does not run when threshold is very large", ctx do
      # 1 GB threshold — the consumer heap will never reach this, so GC must NOT fire.
      Electric.StackConfig.put(ctx.stack_id, :consumer_gc_heap_threshold, 1_000_000_000)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      xid = 11
      lsn = Lsn.from_integer(10)
      large_binary = :binary.copy(<<0>>, 200_000)

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1", "value" => large_binary},
            log_offset: LogOffset.new(lsn, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
      assert_receive {^ref, :new_changes, _}, @receive_timeout

      # Flush the deferred :maybe_gc continue and read the state. The heap stays well
      # under the 1 GB threshold, so the consumer must not have forced a sweep.
      assert %{last_forced_gc_at: forced_at} = :sys.get_state(consumer_pid)

      assert is_nil(forced_at),
             "no forced GC should be recorded while under threshold, got #{inspect(forced_at)}"
    end

    test "no GC by default (threshold=nil)", ctx do
      # Ensure no threshold is set (default behaviour)
      assert nil == Electric.StackConfig.lookup(ctx.stack_id, :consumer_gc_heap_threshold, nil)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)

      xid = 11
      lsn = Lsn.from_integer(10)

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1"},
            log_offset: LogOffset.new(lsn, 0)
          }
        ])

      # Should process without error even when no GC threshold is configured
      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)
      assert_receive {^ref, :new_changes, _}, @receive_timeout
    end

    @tag delay_snapshot_creation?: true
    test "GC runs during buffered-fragment drain when heap exceeds threshold", ctx do
      # threshold=1 forces a GC once the buffered fragments are drained. The consumer
      # starts with buffering?=true; fragments sent before pg_snapshot_known land in the
      # buffer. When we unblock the snapshotter it fires pg_snapshot_known which triggers
      # :consume_buffer → drains the buffer → {:continue, :maybe_gc} runs the GC once.
      Electric.StackConfig.put(ctx.stack_id, :consumer_gc_heap_threshold, 1)

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)

      # The snapshotter is now running but blocked on `receive {^test_pid, :resume}`.
      assert_receive {:snapshot, ^shape_handle, snapshotter_pid}

      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)

      # Send a large-payload fragment while buffering?=true — it goes into the buffer.
      large_binary = :binary.copy(<<0>>, 200_000)
      xid = 11
      lsn = Lsn.from_integer(10)

      txn =
        complete_txn_fragment(xid, lsn, [
          %Changes.NewRecord{
            relation: {"public", "test_table"},
            record: %{"id" => "1", "value" => large_binary},
            log_offset: LogOffset.new(lsn, 0)
          }
        ])

      assert :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

      # Unblock the snapshotter: fires pg_snapshot_known → :consume_buffer → drains the
      # buffer, then defers a single GC via {:continue, :maybe_gc}.
      send(snapshotter_pid, {self(), :resume})

      ref = Shapes.Consumer.register_for_changes(ctx.stack_id, shape_handle)
      assert_receive {^ref, :new_changes, _}, @receive_timeout

      # The deferred GC runs in the :maybe_gc continue after the drain. Flush it with a
      # synchronous call (queued behind the continue), then check last_forced_gc_at —
      # the consumer stamps it iff it forced a sweep for the drained fragment.
      assert %{last_forced_gc_at: forced_at} = :sys.get_state(consumer_pid)

      refute is_nil(forced_at),
             "expected a forced GC to be recorded after the buffered-fragment drain"
    end
  end

  describe "stall challenge response" do
    # with_stack_id_from_test (line 87) already starts ProcessRegistry + StackConfig
    # for ctx.stack_id; the GenServer callbacks are invoked directly with a synthetic
    # state, with the test process registered under the ShapeLogCollector's name to
    # receive the consumer's casts.

    setup ctx do
      {:via, Registry, {registry_name, key}} = ShapeLogCollector.name(ctx.stack_id)
      {:ok, _} = Registry.register(registry_name, key, nil)
      :ok
    end

    test "challenge is answered while buffering ahead of PG snapshot info", ctx do
      state = Consumer.State.new(ctx.stack_id, "deferring-shape")
      assert state.buffering?

      assert {:noreply, ^state, _} = Consumer.handle_info(:verify_flush_progress, state)

      assert_receive {:"$gen_cast", {:writer_flush_deferred, "deferring-shape"}}
    end

    test "a subquery move-in buffering phase counts as deferring", ctx do
      handler = %Consumer.EventHandler.Subqueries.Buffering{
        shape_info: nil,
        queue: nil,
        active_move: nil
      }

      state = %{
        Consumer.State.new(ctx.stack_id, "move-in-shape")
        | buffering?: false,
          event_handler: handler
      }

      assert {:noreply, ^state, _} = Consumer.handle_info(:verify_flush_progress, state)

      assert_receive {:"$gen_cast", {:writer_flush_deferred, "move-in-shape"}}
    end

    test "challenge is left unanswered when the consumer is not deferring", ctx do
      state = %{Consumer.State.new(ctx.stack_id, "steady-shape") | buffering?: false}

      assert {:noreply, ^state, _} = Consumer.handle_info(:verify_flush_progress, state)

      refute_receive {:"$gen_cast", _}, 100
    end
  end

  describe "set_gc_heap_threshold helpers" do
    # with_stack_id_from_test (line 87) already starts ProcessRegistry + StackConfig
    # for ctx.stack_id — no heavier setup is needed for these pure-config tests.

    test "set_gc_heap_threshold/2 writes the value into StackConfig", ctx do
      assert :ok = Electric.Shapes.Consumer.set_gc_heap_threshold(ctx.stack_id, 2_000_000)

      assert 2_000_000 ==
               Electric.StackConfig.lookup(ctx.stack_id, :consumer_gc_heap_threshold, nil)
    end

    test "set_gc_heap_threshold/2 accepts nil to disable", ctx do
      Electric.Shapes.Consumer.set_gc_heap_threshold(ctx.stack_id, 123)
      assert :ok = Electric.Shapes.Consumer.set_gc_heap_threshold(ctx.stack_id, nil)
      assert nil == Electric.StackConfig.lookup(ctx.stack_id, :consumer_gc_heap_threshold, nil)
    end
  end

  describe "restored consumer skipping ephemeral Snapshotter" do
    @describetag :tmp_dir

    setup do
      %{inspector: @base_inspector, pool: nil}
    end

    setup [
      :with_registry,
      :with_pure_file_storage,
      :with_shape_status,
      :with_lsn_tracker,
      :with_log_chunking,
      :with_persistent_kv,
      :with_async_deleter,
      :with_shape_cleaner,
      :with_shape_log_collector,
      :with_status_monitor
    ]

    setup ctx do
      alias Electric.Replication.PublicationManager.{Configurator, RelationTracker}

      Repatch.patch(
        Configurator,
        :configure_publication,
        [mode: :shared],
        fn stack_id, {_rev, filters} ->
          for oid_rel <- filters do
            RelationTracker.notify_relation_configuration_result(
              oid_rel,
              {:ok, :configured},
              stack_id: stack_id
            )
          end

          :ok
        end
      )

      start_supervised!(%{
        id: RelationTracker,
        start:
          {RelationTracker, :start_link,
           [
             [
               stack_id: ctx.stack_id,
               publication_name: "skip_snapshotter_test_pub",
               persistent_kv: ctx.persistent_kv,
               refresh_period: 60_000
             ]
           ]},
        restart: :temporary
      })

      Repatch.allow(self(), RelationTracker.name(ctx.stack_id))

      patch_snapshotter(fn parent, shape_handle, _shape, %{snapshot_fun: snapshot_fun} ->
        GenServer.cast(parent, {:pg_snapshot_known, shape_handle, {10, 11, [10]}})
        GenServer.cast(parent, {:snapshot_started, shape_handle})
        snapshot_fun.([])
      end)

      Support.ComponentSetup.with_shape_cache(ctx)
    end

    test "skips spawning Snapshotter when shape is already admitted, and falls back when not",
         ctx do
      alias Electric.Replication.PublicationManager.RelationTracker

      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape1, ctx.stack_id)
      assert :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      # Wait for the initial Snapshotter to exit, then suspend the consumer.
      consumer_pid = Consumer.whereis(ctx.stack_id, shape_handle)
      assert wait_until(fn -> is_nil(:sys.get_state(consumer_pid).snapshotter) end)

      ref = Process.monitor(consumer_pid)

      :ok =
        Consumer.stop(
          ctx.stack_id,
          shape_handle,
          Electric.ShapeCache.ShapeCleaner.consumer_suspend_reason()
        )

      assert_receive {:DOWN, ^ref, :process, ^consumer_pid, {:shutdown, :suspend}}
      assert wait_until(fn -> is_nil(Consumer.whereis(ctx.stack_id, shape_handle)) end)

      test_pid = self()

      Support.TestUtils.activate_mocks_for_descendant_procs(Electric.Shapes.Consumer)

      Repatch.patch(
        Shapes.DynamicConsumerSupervisor,
        :start_snapshotter,
        [mode: :shared],
        fn stack_id, config ->
          send(test_pid, {:snapshotter_started, config.shape_handle})
          Repatch.real(Shapes.DynamicConsumerSupervisor.start_snapshotter(stack_id, config))
        end
      )

      # Relation is already committed and handle is tracked -> skip Snapshotter on restore!
      {:ok, restored_pid} = ShapeCache.start_consumer_for_handle(shape_handle, ctx.stack_id)
      assert :started = GenServer.call(restored_pid, :await_snapshot_start)
      refute_receive {:snapshotter_started, ^shape_handle}
      assert is_nil(:sys.get_state(restored_pid).snapshotter)

      # Now revoke readiness (table out of publication), suspend, and restore -> MUST spawn Snapshotter!
      RelationTracker.take_relations_out_of_publication(
        [{@shape1.root_table_id, @shape1.root_table}],
        stack_id: ctx.stack_id
      )

      ref2 = Process.monitor(restored_pid)

      :ok =
        Consumer.stop(
          ctx.stack_id,
          shape_handle,
          Electric.ShapeCache.ShapeCleaner.consumer_suspend_reason()
        )

      assert_receive {:DOWN, ^ref2, :process, ^restored_pid, {:shutdown, :suspend}}
      assert wait_until(fn -> is_nil(Consumer.whereis(ctx.stack_id, shape_handle)) end)

      {:ok, restored_pid2} = ShapeCache.start_consumer_for_handle(shape_handle, ctx.stack_id)
      assert_receive {:snapshotter_started, ^shape_handle}
      assert :started = GenServer.call(restored_pid2, :await_snapshot_start)
    end
  end

  defp get_log_items_from_storage(offset, shape_storage) do
    Storage.get_log_stream(offset, shape_storage) |> Enum.map(&Jason.decode!/1)
  end

  defp send_stored_move_in_complete(consumer_pid, shape_storage, rows, lsn) do
    snapshot_name = Electric.Utils.uuid4()
    row_bytes = Enum.reduce(rows, 0, fn [_, _, json], acc -> acc + IO.iodata_length(json) end)

    Storage.write_move_in_snapshot!(rows, snapshot_name, shape_storage)

    send(
      consumer_pid,
      {:query_move_in_complete, snapshot_name, length(rows), row_bytes, lsn, nil}
    )
  end
end
