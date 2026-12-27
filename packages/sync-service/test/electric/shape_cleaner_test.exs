defmodule Electric.ShapeCleanerTest do
  use ExUnit.Case, async: true
  use Repatch.ExUnit, assert_expectations: true

  import ExUnit.CaptureLog
  import Support.ComponentSetup
  import Support.TestUtils

  alias Electric.ShapeCache
  alias Electric.ShapeCache.Storage
  alias Electric.ShapeCache.ShapeCleaner
  alias Electric.ShapeCache.ShapeStatus.ShapeDb
  alias Electric.Replication.LogOffset
  alias Electric.ShapeCache.PureFileStorage

  @stub_inspector Support.StubInspector.new(
                    tables: [{1, {"public", "items"}}],
                    columns: [
                      %{name: "id", type: "text", type_id: {25, 1}, is_generated: false},
                      %{name: "value", type: "text", type_id: {25, 1}, is_generated: false}
                    ]
                  )

  @shape Electric.Shapes.Shape.new!("items", inspector: @stub_inspector)
  @zero_offset LogOffset.last_before_real_offsets()
  @pg_snapshot_xmin_10 {10, 11, [10]}

  @moduletag :tmp_dir

  # Provide an inspector for downstream setup helpers (shape log collector, etc.)
  setup do
    %{inspector: @stub_inspector, pool: nil}
  end

  setup [
    :with_persistent_kv,
    :with_stack_id_from_test,
    :with_async_deleter,
    :with_pure_file_storage,
    :with_shape_status,
    :with_lsn_tracker,
    :with_shape_cleaner,
    :with_status_monitor
  ]

  for {cleanup_fn, suite_title} <- [
        {&ShapeCleaner.remove_shape/2, "remove_shape/2"},
        {&ShapeCleaner.remove_shape_async/2, "remove_shape_async/2"}
      ] do
    @cleanup_fn cleanup_fn

    describe "#{suite_title}" do
      setup(ctx) do
        %{stack_id: stack_id} = ctx
        existing_shapes = Map.get(ctx, :restore_shapes, [])

        # The boot restore folds reduce_encoded_shapes/3; list_shapes/1 stays stubbed for paths
        # that read it.
        patch_shape_status(
          list_shapes: fn ^stack_id -> existing_shapes end,
          reduce_encoded_shapes: fn
            ^stack_id, acc, fun ->
              existing_shapes
              |> Enum.map(fn {handle, shape} -> {handle, shape.root_table_id, shape} end)
              |> Enum.reduce(acc, fun)

            other_stack_id, acc, fun ->
              Repatch.real(
                Electric.ShapeCache.ShapeStatus.reduce_encoded_shapes(other_stack_id, acc, fun)
              )
          end
        )

        Support.TestUtils.activate_mocks_for_descendant_procs(
          Electric.Replication.ShapeLogCollector
        )

        parent = self()

        patch_calls(
          Electric.StatusMonitor,
          mark_shape_log_collector_ready: fn _, _ ->
            send(parent, :shape_log_collector_ready)
            :ok
          end
        )

        existing_shape_map = Map.new(existing_shapes)

        if map_size(existing_shape_map) > 0 do
          patch_calls(Electric.ShapeCache.ShapeStatus,
            remove_shape: fn _stack_id, handle, _timeout ->
              if Map.get(existing_shape_map, handle) do
                :ok
              else
                {:error, "invalid shape #{handle}"}
              end
            end
          )
        end

        :ok
      end

      setup [
        :with_log_chunking,
        :with_registry,
        :with_shape_log_collector,
        :with_noop_publication_manager
      ]

      setup(ctx) do
        Electric.Replication.ShapeLogCollector.mark_as_ready(ctx.stack_id)

        assert_receive :shape_log_collector_ready

        # don't suspend consumers in this test -- we don want them terminating
        # themselves before we clean them up
        Electric.StackConfig.put(ctx.stack_id, :shape_enable_suspend?, false)

        :ok
      end

      test "cleans up shape data and rotates the shape handle", ctx do
        Support.TestUtils.patch_snapshotter(fn parent,
                                               shape_handle,
                                               _shape,
                                               %{snapshot_fun: snapshot_fun} ->
          GenServer.cast(parent, {:pg_snapshot_known, shape_handle, @pg_snapshot_xmin_10})
          snapshot_fun.([["test"]])
          GenServer.cast(parent, {:snapshot_started, shape_handle})
        end)

        with_shape_cache(ctx)

        {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape, ctx.stack_id)
        assert :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

        consumer_ref =
          Electric.Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
          |> Process.monitor()

        {_, storage_opts} = ctx.storage
        storage = Storage.for_shape(shape_handle, ctx.storage)
        writer = Storage.init_writer!(storage, @shape)

        Storage.append_to_log!(
          changes_to_log_items([
            %Electric.Replication.Changes.NewRecord{
              relation: {"public", "items"},
              record: %{"id" => "1", "value" => "Alice"},
              log_offset: LogOffset.new(Electric.Postgres.Lsn.from_integer(1000), 0)
            }
          ]),
          writer
        )

        assert Storage.snapshot_started?(storage)
        assert File.exists?(PureFileStorage.shape_data_dir(storage_opts.base_path, shape_handle))

        assert Enum.count(Storage.get_log_stream(LogOffset.last_before_real_offsets(), storage)) ==
                 1

        registry_ref = make_ref()
        Registry.register(ctx.registry, shape_handle, registry_ref)

        expect_calls(Electric.Replication.PublicationManager,
          remove_shape: fn _, ^shape_handle -> :ok end
        )

        expect_calls(Electric.Replication.ShapeLogCollector,
          remove_shape: fn _, ^shape_handle -> :ok end
        )

        :ok = @cleanup_fn.(ctx.stack_id, shape_handle)

        assert_shape_cleanup(shape_handle)

        assert_receive {:DOWN, ^consumer_ref, :process, _pid, {:shutdown, :cleanup}}

        assert_receive {^registry_ref, :shape_rotation}

        refute File.exists?(Path.join(storage_opts.base_path, shape_handle))

        {shape_handle2, _} = ShapeCache.get_or_create_shape_handle(@shape, ctx.stack_id)

        assert :started = ShapeCache.await_snapshot_start(shape_handle2, ctx.stack_id)
        assert shape_handle != shape_handle2
      end

      @tag restore_shapes: [{"my-shape", @shape}]
      test "removes shape handle from shape log collector if no consumer runnning", ctx do
        assert ["my-shape"] = Electric.Replication.ShapeLogCollector.active_shapes(ctx.stack_id)

        :ok = ShapeCleaner.remove_shape(ctx.stack_id, "my-shape")

        assert_shape_cleanup("my-shape")
        assert_shape_log_collector_active_shapes(ctx, [])
      end

      test "remove_shape swallows error if no shape to clean up", ctx do
        shape_handle = "foo"

        Support.TestUtils.patch_snapshotter(fn parent,
                                               shape_handle,
                                               _shape,
                                               %{snapshot_fun: snapshot_fun} ->
          GenServer.cast(parent, {:pg_snapshot_known, shape_handle, @pg_snapshot_xmin_10})
          snapshot_fun.([["test"]])
          GenServer.cast(parent, {:snapshot_started, shape_handle})
        end)

        with_shape_cache(ctx)

        {:ok, _} =
          with_log(fn -> ShapeCleaner.remove_shape(ctx.stack_id, shape_handle) end)
      end

      # An earlier removal chain may have died between the ShapeStatus removal and
      # the SLC removal, leaving the shape's flush entry pinned. A retry must not
      # short-circuit past the SLC removal just because ShapeStatus already errors.
      test "re-issues the SLC removal when the shape is already gone from ShapeStatus", ctx do
        parent = self()

        patch_calls(Electric.Replication.ShapeLogCollector,
          remove_shape: fn _stack_id, handle ->
            send(parent, {:slc_remove_shape, handle})
            :ok
          end
        )

        :ok = @cleanup_fn.(ctx.stack_id, "already-gone")

        assert_receive {:slc_remove_shape, "already-gone"}
      end
    end
  end

  describe "remove_shapes_for_relations/2" do
    setup [
      :with_log_chunking,
      :with_registry,
      :with_shape_log_collector,
      :with_noop_publication_manager
    ]

    setup ctx do
      Support.TestUtils.patch_snapshotter(fn parent,
                                             shape_handle,
                                             _shape,
                                             %{snapshot_fun: snapshot_fun} ->
        GenServer.cast(parent, {:pg_snapshot_known, shape_handle, @pg_snapshot_xmin_10})
        snapshot_fun.([["test"]])
        GenServer.cast(parent, {:snapshot_started, shape_handle})
      end)

      with_shape_cache(ctx)
    end

    test "cleans up shape data for relevant shapes", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape, ctx.stack_id)
      assert :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_ref =
        Electric.Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
        |> Process.monitor()

      storage = Storage.for_shape(shape_handle, ctx.storage)
      writer = Storage.init_writer!(storage, @shape)

      Storage.append_to_log!(
        changes_to_log_items([
          %Electric.Replication.Changes.NewRecord{
            relation: {"public", "items"},
            record: %{"id" => "1", "value" => "Alice"},
            log_offset: LogOffset.new(Electric.Postgres.Lsn.from_integer(1000), 0)
          }
        ]),
        writer
      )

      assert Storage.snapshot_started?(storage)

      assert Enum.count(Storage.get_log_stream(LogOffset.last_before_real_offsets(), storage)) ==
               1

      # Cleaning unrelated relations should not affect the shape
      :ok =
        ShapeCleaner.remove_shapes_for_relations(
          ctx.stack_id,
          [{@shape.root_table_id + 1, {"public", "different"}}]
        )

      refute_receive {:DOWN, ^consumer_ref, :process, _pid, {:shutdown, :cleanup}}, 100

      # Shouldn't raise
      assert :ok = Stream.run(Storage.get_log_stream(@zero_offset, storage))

      :ok =
        ShapeCleaner.remove_shapes_for_relations(
          ctx.stack_id,
          [{@shape.root_table_id, {"public", "items"}}]
        )

      assert_shape_cleanup(shape_handle)

      # Allow asynchronous queued removal to complete
      assert_receive {:DOWN, ^consumer_ref, :process, _pid, {:shutdown, :cleanup}}

      {shape_handle2, _} = ShapeCache.get_or_create_shape_handle(@shape, ctx.stack_id)
      assert :started = ShapeCache.await_snapshot_start(shape_handle2, ctx.stack_id)
      assert shape_handle != shape_handle2
    end

    test "lists the shapes again when the shape db connection stays busy past its deadline",
         ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape, ctx.stack_id)
      assert :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_ref =
        Electric.Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
        |> Process.monitor()

      calls = :atomics.new(1, [])
      Support.TestUtils.activate_mocks_for_descendant_procs(ShapeCleaner)

      patch_shape_status(
        list_shape_handles_for_relations: fn stack_id, relations ->
          if :atomics.add_get(calls, 1, 1) == 1 do
            exit({:timeout, {NimblePool, :checkout, [:shape_db]}})
          end

          Repatch.real(
            Electric.ShapeCache.ShapeStatus.list_shape_handles_for_relations(stack_id, relations)
          )
        end
      )

      :ok =
        ShapeCleaner.remove_shapes_for_relations(
          ctx.stack_id,
          [{@shape.root_table_id, {"public", "items"}}]
        )

      assert_shape_cleanup(shape_handle)
      assert_receive {:DOWN, ^consumer_ref, :process, _pid, {:shutdown, :cleanup}}
      assert 2 = :atomics.get(calls, 1)
    end

    test "removes the shape again when the shape db connection stays busy past its deadline",
         ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape, ctx.stack_id)
      assert :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      consumer_ref =
        Electric.Shapes.Consumer.whereis(ctx.stack_id, shape_handle)
        |> Process.monitor()

      calls = :atomics.new(1, [])
      Support.TestUtils.activate_mocks_for_descendant_procs(ShapeCleaner)

      patch_shape_status(
        remove_shape: fn stack_id, handle, timeout ->
          if :atomics.add_get(calls, 1, 1) == 1 do
            exit({:timeout, {NimblePool, :checkout, [:shape_db]}})
          end

          Repatch.real(Electric.ShapeCache.ShapeStatus.remove_shape(stack_id, handle, timeout))
        end
      )

      :ok =
        ShapeCleaner.remove_shapes_for_relations(
          ctx.stack_id,
          [{@shape.root_table_id, {"public", "items"}}]
        )

      assert_shape_cleanup(shape_handle)
      assert_receive {:DOWN, ^consumer_ref, :process, _pid, {:shutdown, :cleanup}}

      assert :error =
               Electric.ShapeCache.ShapeStatus.fetch_shape_by_handle(ctx.stack_id, shape_handle)
    end

    # In exclusive mode another connection's lock on the catalog's file fails the read that comes
    # before the removal.
    @tag shape_db_opts: [exclusive_mode: true]
    test "a waiting removal waits for another connection's lock", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape, ctx.stack_id)
      assert :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)
      :ok = ShapeDb.WriteBuffer.flush_sync(ctx.stack_id)
      parent = self()

      patch_shape_status(
        remove_shape: fn stack_id, handle, timeout ->
          try do
            Repatch.real(Electric.ShapeCache.ShapeStatus.remove_shape(stack_id, handle, timeout))
          rescue
            e in ShapeDb.Error ->
              send(parent, :met_the_lock)
              reraise e, __STACKTRACE__
          end
        end
      )

      {:ok, path} = ShapeDb.Connection.db_path(storage_dir: ctx.storage_dir)
      {:ok, holder} = ShapeDb.Sqlite3.open(path, [])
      :ok = ShapeDb.Connection.execute(holder, "BEGIN EXCLUSIVE")

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          removal =
            Task.async(fn ->
              ShapeCleaner.remove_shapes_waiting(ctx.stack_id, [shape_handle], 60_000)
            end)

          assert_receive :met_the_lock
          :ok = ShapeDb.Connection.execute(holder, "ROLLBACK")
          :ok = ShapeDb.Connection.close(holder)

          assert :ok = Task.await(removal)
        end)

      assert log =~ "waiting for the busy ShapeDb connection"

      assert :error =
               Electric.ShapeCache.ShapeStatus.fetch_shape_by_handle(ctx.stack_id, shape_handle)
    end

    # The log collector holds replication while it waits, so its wait ends.
    test "a waiting removal gives up once the shape db connection stays busy past its wait",
         ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape, ctx.stack_id)
      assert :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)

      calls = :atomics.new(1, [])

      patch_shape_status(
        remove_shape: fn _stack_id, _handle, _timeout ->
          :atomics.add_get(calls, 1, 1)
          exit({:timeout, {NimblePool, :checkout, [:shape_db]}})
        end
      )

      removal =
        Task.async(fn ->
          catch_exit(ShapeCleaner.remove_shapes_waiting(ctx.stack_id, [shape_handle], 200))
        end)

      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, {:timeout, {NimblePool, :checkout, _}}} = Task.yield(removal, 5_000)
      end)

      assert :atomics.get(calls, 1) > 1
    end

    # A checkout keeps the time it was given, so one started with more than what is left of the
    # wait would hold the collector past it.
    @tag shape_db_opts: [exclusive_mode: true]
    test "a waiting removal gives up at its deadline while a checkout is still held", ctx do
      {shape_handle, _} = ShapeCache.get_or_create_shape_handle(@shape, ctx.stack_id)
      assert :started = ShapeCache.await_snapshot_start(shape_handle, ctx.stack_id)
      :ok = ShapeDb.WriteBuffer.flush_sync(ctx.stack_id)
      parent = self()

      holder =
        Task.async(fn ->
          ShapeDb.Connection.checkout!(ctx.stack_id, :test_hold, fn _conn ->
            send(parent, :held)
            assert_receive :release, 30_000
          end)
        end)

      assert_receive :held

      ExUnit.CaptureLog.capture_log(fn ->
        removal =
          Task.async(fn ->
            catch_exit(ShapeCleaner.remove_shapes_waiting(ctx.stack_id, [shape_handle], 200))
          end)

        assert {:ok, {:timeout, {NimblePool, :checkout, _}}} = Task.yield(removal, 5_000)
      end)

      send(holder.pid, :release)
      Task.await(holder)
    end

    test "a waiting removal goes on past its deadline while the connection is free", ctx do
      handles =
        for where <- ["value = 'slow'", "value = 'late'"] do
          shape = Electric.Shapes.Shape.new!("items", where: where, inspector: @stub_inspector)
          {handle, _} = ShapeCache.get_or_create_shape_handle(shape, ctx.stack_id)
          assert :started = ShapeCache.await_snapshot_start(handle, ctx.stack_id)
          handle
        end

      :ok = ShapeDb.WriteBuffer.flush_sync(ctx.stack_id)

      patch_shape_status(
        remove_shape: fn stack_id, handle, timeout ->
          result =
            Repatch.real(Electric.ShapeCache.ShapeStatus.remove_shape(stack_id, handle, timeout))

          Process.sleep(20)
          result
        end
      )

      assert :ok = ShapeCleaner.remove_shapes_waiting(ctx.stack_id, handles, 10)

      for handle <- handles do
        assert :error =
                 Electric.ShapeCache.ShapeStatus.fetch_shape_by_handle(ctx.stack_id, handle)
      end
    end

    test "a waiting removal that gives up still tells the readers of the shapes it removed",
         ctx do
      [removed, stuck] =
        for where <- ["value = 'removed'", "value = 'stuck'"] do
          shape = Electric.Shapes.Shape.new!("items", where: where, inspector: @stub_inspector)
          {handle, _} = ShapeCache.get_or_create_shape_handle(shape, ctx.stack_id)
          assert :started = ShapeCache.await_snapshot_start(handle, ctx.stack_id)
          handle
        end

      patch_shape_status(
        remove_shape: fn stack_id, handle, timeout ->
          if handle == stuck, do: exit({:timeout, {NimblePool, :checkout, [:shape_db]}})
          Repatch.real(Electric.ShapeCache.ShapeStatus.remove_shape(stack_id, handle, timeout))
        end
      )

      ref = Electric.StackSupervisor.subscribe_to_shape_events(ctx.stack_id, removed)

      ExUnit.CaptureLog.capture_log(fn ->
        assert {:timeout, {NimblePool, :checkout, _}} =
                 catch_exit(
                   ShapeCleaner.remove_shapes_waiting(ctx.stack_id, [removed, stuck], 50)
                 )
      end)

      assert_receive {^ref, :shape_rotation}
    end
  end

  describe "remove_shape_storage_async/2" do
    test "calls Storage.cleanup! for all given handles", ctx do
      parent = self()
      handles = Enum.map(1..5, &"remove-handle-#{&1}")

      agent = start_supervised!({Agent, fn -> MapSet.new(handles) end})

      patch_calls(Storage,
        cleanup!: fn _storage, handle ->
          Agent.update(agent, &MapSet.delete(&1, handle))
          send(parent, {:cleanup, handle})
          :ok
        end
      )

      activate_mocks_for_descendant_procs(ShapeCleaner)

      ShapeCleaner.remove_shape_storage_async(ctx.stack_id, handles)

      for handle <- handles do
        assert_receive {:cleanup, ^handle}
      end

      remaining_handles = Agent.get(agent, & &1)

      assert MapSet.size(remaining_handles) == 0
    end
  end

  describe "handle_writer_termination/3" do
    test "an untagged {:shutdown, term} reason triggers shape removal", ctx do
      parent = self()

      patch_calls(Electric.ShapeCache.ShapeCleaner.CleanupTaskSupervisor,
        perform_async: fn _stack_id, _fun ->
          send(parent, :removal_scheduled)
          :ok
        end
      )

      log =
        capture_log(fn ->
          assert :removed =
                   ShapeCleaner.handle_writer_termination(
                     ctx.stack_id,
                     "some-handle",
                     {:shutdown, :arbitrary}
                   )
        end)

      assert log =~ "abnormal shutdown"
      assert_receive :removal_scheduled
    end

    test "a tagged cleanup reason logs a notice and triggers shape removal", ctx do
      parent = self()

      patch_calls(Electric.ShapeCache.ShapeCleaner.CleanupTaskSupervisor,
        perform_async: fn _stack_id, _fun ->
          send(parent, :removal_scheduled)
          :ok
        end
      )

      log =
        capture_log(fn ->
          assert :removed =
                   ShapeCleaner.handle_writer_termination(
                     ctx.stack_id,
                     "some-handle",
                     ShapeCleaner.consumer_cleanup_reason("shape_generation_gc")
                   )
        end)

      assert log =~ "Removing shape"
      assert log =~ "shape_generation_gc"
      refute log =~ "abnormal shutdown"
      assert_receive :removal_scheduled
    end

    test "benign termination reasons do not trigger removal", ctx do
      parent = self()

      patch_calls(Electric.ShapeCache.ShapeCleaner.CleanupTaskSupervisor,
        perform_async: fn _stack_id, _fun ->
          send(parent, :removal_scheduled)
          :ok
        end
      )

      for reason <- [:normal, :killed, :shutdown] do
        assert :ok = ShapeCleaner.handle_writer_termination(ctx.stack_id, "some-handle", reason)
      end

      refute_receive :removal_scheduled, 100
    end
  end

  defp assert_shape_log_collector_active_shapes(
         ctx,
         shape_handles_active,
         timeout \\ ExUnit.configuration()[:assert_receive_timeout]
       ) do
    assert shape_handles_active ==
             Electric.Replication.ShapeLogCollector.active_shapes(ctx.stack_id)
  rescue
    e in ExUnit.AssertionError ->
      if timeout <= 0 do
        reraise e, __STACKTRACE__
      else
        Process.sleep(50)
        assert_shape_log_collector_active_shapes(ctx, shape_handles_active, timeout - 50)
      end
  end
end
