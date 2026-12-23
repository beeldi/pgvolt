defmodule Electric.Replication.ShapeLogCollectorArenaReclaimTest do
  # Reclaiming payload-arena generations takes a scan of the log directory of every stored shape,
  # and the collector runs it in its init, before the stack can go active: minutes of a restart
  # with a large shape count, often with little to reclaim. A boot must not pay for the scan until
  # the generations left by earlier boots hold enough to be worth it.
  use ExUnit.Case, async: false
  use Repatch.ExUnit

  import ExUnit.CaptureLog
  import Support.ComponentSetup

  alias Electric.Replication.LogOffset
  alias Electric.Replication.ShapeLogCollector
  alias Electric.Replication.ShapeLogCollector.FlushTracker
  alias Electric.ShapeCache.PureFileStorage
  alias Electric.ShapeCache.PureFileStorage.LogFile
  alias Electric.ShapeCache.PureFileStorage.PayloadArena
  alias Electric.ShapeCache.ShapeStatus
  alias Electric.ShapeCache.ShapeStatus.ShapeDb.WriteBuffer
  alias Electric.Shapes.Shape
  alias Support.StubInspector

  @moduletag :tmp_dir

  @inspector StubInspector.new(
               tables: ["items"],
               columns: [
                 %{name: "id", type: "int8", pk_position: 0},
                 %{name: "value", type: "text"}
               ]
             )

  setup [
    :with_stack_id_from_test,
    :with_async_deleter,
    :with_persistent_kv,
    :with_pure_file_storage,
    :with_shape_db,
    :with_one_shape,
    :with_earlier_generations
  ]

  test "a boot keeps what earlier generations hold while it is under the threshold", ctx do
    log = capture_log(fn -> boot_collector(ctx) end)

    assert File.exists?(ctx.unreferenced)
    assert log =~ "Arena generation reclaim left for a later boot"
  end

  test "a boot under the threshold still prunes the generations that hold nothing", ctx do
    boot_collector(ctx)

    refute File.exists?(ctx.empty)
  end

  test "a boot reclaims an unreferenced generation once the threshold is reached", ctx do
    boot_collector(ctx, payload_arena_reclaim_min_bytes: 1)

    refute File.exists?(ctx.unreferenced)
    refute File.exists?(ctx.empty)
  end

  test "a threshold of zero reclaims on every boot", ctx do
    boot_collector(ctx, payload_arena_reclaim_min_bytes: 0)

    refute File.exists?(ctx.unreferenced)
  end

  # A response begun before a restart still reads a removed shape's log, and resolves its refs. A
  # cleanup that moves a shape away after the scan listed it fails the scan, and the boot prunes
  # only the empty generations. Whichever shape the scan reads first, the cleanup removes the other
  # during that read.
  test "a boot keeps the generation of a shape a cleanup removes during its scan", ctx do
    {first_dir, first_gen} = write_ref_shape(ctx, "first-shape-handle", 3)
    {second_dir, second_gen} = write_ref_shape(ctx, "second-shape-handle", 4)
    test_pid = self()

    Repatch.patch(LogFile, :arena_generations_in_log, [mode: :shared], fn path ->
      for dir <- [first_dir, second_dir],
          not String.starts_with?(path, dir <> "/"),
          File.exists?(dir) do
        File.rm_rf!(dir)
        send(test_pid, {:removed, dir})
      end

      Repatch.real(LogFile.arena_generations_in_log(path))
    end)

    Support.TestUtils.activate_mocks_for_descendant_procs(ShapeLogCollector)

    log = capture_log(fn -> boot_collector(ctx, payload_arena_reclaim_min_bytes: 1) end)

    assert_received {:removed, removed_dir}
    refute_received {:removed, _dir}
    assert File.exists?(first_gen)
    assert File.exists?(second_gen)
    refute File.exists?(ctx.empty)

    skipped = %File.Error{
      reason: :enoent,
      action: "list directory",
      path: Path.join(removed_dir, "log")
    }

    assert log =~ "Arena generation reclaim skipped, pruning empty only: #{inspect(skipped)}"
  end

  # A remount that takes the store away leaves the directory under its mount point, empty say,
  # which lists without error. Read as a store with no shape, it gave the reclaim an empty keep set,
  # and the store back for the reclaim lost every generation a shape still reads from.
  test "a boot keeps the generations when its scan lists the store root without the arena", ctx do
    {_dir, gen} = write_ref_shape(ctx, "ref-shape-handle", 3)
    {PureFileStorage, %{base_path: base_path}} = ctx.storage

    Repatch.patch(File, :ls, [mode: :shared], fn
      ^base_path ->
        File.rename!(base_path, base_path <> ".away")
        File.mkdir!(base_path)
        listing = Repatch.real(File.ls(base_path))
        File.rmdir!(base_path)
        File.rename!(base_path <> ".away", base_path)
        listing

      path ->
        Repatch.real(File.ls(path))
    end)

    Support.TestUtils.activate_mocks_for_descendant_procs(ShapeLogCollector)

    log = capture_log(fn -> boot_collector(ctx, payload_arena_reclaim_min_bytes: 1) end)

    assert File.exists?(gen)
    refute File.exists?(ctx.empty)
    assert log =~ "Arena generation reclaim skipped, pruning empty only"
    assert log =~ "lists none of payload-arena"
  end

  test "reclaims unreferenced rolled arena generations online while protecting the active generation",
       ctx do
    with_lsn_tracker(ctx)

    Repatch.patch(
      Electric.Shapes.ConsumerRegistry,
      :publish,
      [mode: :shared],
      fn events, _state -> {%{}, Map.new(events, fn {h, _} -> {h, self()} end)} end
    )

    Support.TestUtils.activate_mocks_for_descendant_procs(ShapeLogCollector)
    {PureFileStorage, %{base_path: base_path}} = ctx.storage
    arena_dir = Path.join(base_path, "payload-arena")

    boot_collector(ctx,
      payload_arena_reclaim_min_bytes: 1,
      payload_arena_roll_bytes: 16
    )

    collector_state = :sys.get_state(ShapeLogCollector.name(ctx.stack_id))
    initial_gen = collector_state.event_router.payload_arena.gen
    assert File.exists?(Path.join(arena_dir, "#{initial_gen}.bin"))

    # Add two shapes in the same fan-out class and roll the arena on commit.
    shape1 = Shape.new!("items", inspector: @inspector, where: "id = 1")
    shape2 = Shape.new!("items", inspector: @inspector, where: "id = 1 OR id = 2")
    :ok = ShapeLogCollector.add_shape(ctx.stack_id, "h-online-1", shape1, :create)
    :ok = ShapeLogCollector.add_shape(ctx.stack_id, "h-online-2", shape2, :create)
    :ok = ShapeLogCollector.mark_as_ready(ctx.stack_id)

    lsn = Electric.Postgres.Lsn.from_integer(100)

    change = %Electric.Replication.Changes.NewRecord{
      relation: {"public", "items"},
      record: %{"id" => "1", "value" => String.duplicate("v", 64)},
      log_offset: LogOffset.new(lsn, 0)
    }

    txn = Support.TestUtils.complete_txn_fragment(10, lsn, [change])
    :ok = ShapeLogCollector.handle_event(txn, ctx.stack_id)

    after_roll = :sys.get_state(ShapeLogCollector.name(ctx.stack_id))
    active_gen = after_roll.event_router.payload_arena.gen
    assert active_gen > initial_gen
    assert File.exists?(Path.join(arena_dir, "#{initial_gen}.bin"))
    assert File.exists?(Path.join(arena_dir, "#{active_gen}.bin"))

    # Remove the shapes and advance consumer flush past the rolled LSN so online GC runs.
    :ok = ShapeLogCollector.remove_shape(ctx.stack_id, "h-online-1")
    :ok = ShapeLogCollector.remove_shape(ctx.stack_id, "h-online-2")
    ShapeLogCollector.notify_flushed(ctx.stack_id, "h-online-1", LogOffset.new(lsn, 0))
    ShapeLogCollector.notify_flushed(ctx.stack_id, "h-online-2", LogOffset.new(lsn, 0))

    # Trigger online arena reclaim check and verify closed unreferenced gen is deleted while
    # the active open generation is protected.
    send(GenServer.whereis(ShapeLogCollector.name(ctx.stack_id)), :check_stalled_flushes)

    Support.TestUtils.wait_until(fn ->
      not File.exists?(Path.join(arena_dir, "#{initial_gen}.bin"))
    end)

    assert File.exists?(Path.join(arena_dir, "#{active_gen}.bin"))
  end

  test "an online pass that finds its generations referenced runs again only once a rescan is due",
       ctx do
    with_lsn_tracker(ctx)
    {_dir, referenced_path} = write_ref_shape(ctx, "ref-shape-handle", 3)
    referenced = referenced_path |> Path.basename(".bin") |> String.to_integer()

    Repatch.patch(
      Electric.Shapes.ConsumerRegistry,
      :publish,
      [mode: :shared],
      fn events, _state -> {%{}, Map.new(events, fn {h, _} -> {h, self()} end)} end
    )

    Support.TestUtils.activate_mocks_for_descendant_procs(ShapeLogCollector)
    boot_collector(ctx, payload_arena_reclaim_min_bytes: 1, payload_arena_roll_bytes: 16)
    collector = GenServer.whereis(ShapeLogCollector.name(ctx.stack_id))
    rolled = roll_and_flush_one_generation(ctx, collector)

    :sys.replace_state(collector, fn state ->
      %{state | closed_arena_gens: [{referenced, 100} | state.closed_arena_gens]}
    end)

    assert stall_check(collector) == :scanned
    refute File.exists?(Path.join(arena_dir(ctx), "#{rolled}.bin"))
    assert File.exists?(referenced_path)

    assert stall_check(collector) == :not_scanned
    assert stall_check(collector) == :not_scanned

    :sys.replace_state(collector, fn state ->
      %{state | arena_scanned_at: state.arena_scanned_at - :timer.hours(1)}
    end)

    assert stall_check(collector) == :scanned
    assert File.exists?(referenced_path)
  end

  test "a boot scans again only for generations the last scan did not find referenced", ctx do
    {_dir, gen_path} = write_ref_shape(ctx, "ref-shape-handle", 3)
    count_arena_scans(&Repatch.real(PureFileStorage.referenced_arena_generations(&1)))
    Support.TestUtils.activate_mocks_for_descendant_procs(ShapeLogCollector)

    boot_collector(ctx, payload_arena_reclaim_min_bytes: 1)
    assert_receive :arena_scan
    refute File.exists?(ctx.unreferenced)
    assert File.exists?(gen_path)

    stop_supervised!(ShapeLogCollector.Supervisor)
    boot_collector(ctx, payload_arena_reclaim_min_bytes: 1)
    refute_received :arena_scan
    assert File.exists?(gen_path)

    writer = PayloadArena.open_writer!(base_path(ctx), 5)
    {writer, _ref} = PayloadArena.append!(writer, "orphan", ~S|{"n":5}|)
    PayloadArena.sync!(writer)

    stop_supervised!(ShapeLogCollector.Supervisor)
    boot_collector(ctx, payload_arena_reclaim_min_bytes: 1)
    assert_receive :arena_scan
    refute File.exists?(Path.join(arena_dir(ctx), "#{writer.gen}.bin"))
    assert File.exists?(gen_path)
  end

  test "PayloadArena.resolve_refs reads consecutive same-generation refs in one vectored :file.pread/2 call",
       ctx do
    {PureFileStorage, %{base_path: base_path}} = ctx.storage
    writer = PayloadArena.open_writer!(base_path, 9)

    {refs, writer} =
      Enum.map_reduce(1..10, writer, fn i, writer ->
        json = ~s|{"row":#{i}}|
        {writer, ref} = PayloadArena.append!(writer, "k-#{i}", json)
        {{ref, json}, writer}
      end)

    PayloadArena.sync!(writer)

    parent = self()

    tracer =
      spawn_link(fn ->
        collect = fn collect, vectored, single ->
          receive do
            {:trace, _, :call, {:file, :pread, [_, _]}} ->
              collect.(collect, vectored + 1, single)

            {:trace, _, :call, {:file, :pread, [_, _, _]}} ->
              collect.(collect, vectored, single + 1)

            :done ->
              send(parent, {:pread_counts, vectored, single})
          end
        end

        collect.(collect, 0, 0)
      end)

    :erlang.trace(self(), true, [:call, {:tracer, tracer}])
    :erlang.trace_pattern({:file, :pread, 2}, true, [:local])
    :erlang.trace_pattern({:file, :pread, 3}, true, [:local])

    try do
      result =
        refs
        |> Enum.map(fn {ref, _} -> {:ref, ref} end)
        |> PayloadArena.resolve_refs(base_path)
        |> Enum.to_list()

      assert result == Enum.map(refs, &elem(&1, 1))
    after
      :erlang.trace(self(), false, [:call])
      :erlang.trace_pattern({:file, :pread, 2}, false, [:local])
      :erlang.trace_pattern({:file, :pread, 3}, false, [:local])
    end

    send(tracer, :done)
    assert_receive {:pread_counts, vectored, single}
    assert single == 0
    assert vectored == 1
  end

  defp boot_collector(ctx, opts \\ []) do
    start_supervised!(
      {ShapeLogCollector.Supervisor,
       [
         stack_id: ctx.stack_id,
         inspector: @inspector,
         persistent_kv: ctx.persistent_kv,
         shared_conversion: true,
         shared_payload_arena: true
       ] ++ opts},
      restart: :temporary
    )

    # answered only once the collector's init is over
    _ = :sys.get_state(ShapeLogCollector.name(ctx.stack_id))
  end

  defp count_arena_scans(scan) do
    test_pid = self()

    Repatch.patch(PureFileStorage, :referenced_arena_generations, [mode: :shared], fn base_path ->
      send(test_pid, :arena_scan)
      scan.(base_path)
    end)
  end

  defp base_path(%{storage: {PureFileStorage, %{base_path: base_path}}}), do: base_path

  defp arena_dir(ctx), do: Path.join(base_path(ctx), "payload-arena")

  # The stored shape the collector restores takes the change too, so every tracked shape flushes it.
  defp roll_and_flush_one_generation(ctx, collector) do
    shape1 = Shape.new!("items", inspector: @inspector, where: "id = 1")
    shape2 = Shape.new!("items", inspector: @inspector, where: "id = 1 OR id = 2")
    :ok = ShapeLogCollector.add_shape(ctx.stack_id, "h-online-1", shape1, :create)
    :ok = ShapeLogCollector.add_shape(ctx.stack_id, "h-online-2", shape2, :create)
    :ok = ShapeLogCollector.mark_as_ready(ctx.stack_id)
    lsn = Electric.Postgres.Lsn.from_integer(100)

    change = %Electric.Replication.Changes.NewRecord{
      relation: {"public", "items"},
      record: %{"id" => "1", "value" => String.duplicate("v", 64)},
      log_offset: LogOffset.new(lsn, 0)
    }

    :ok =
      ShapeLogCollector.handle_event(
        Support.TestUtils.complete_txn_fragment(10, lsn, [change]),
        ctx.stack_id
      )

    [{gen, 100}] = :sys.get_state(collector).closed_arena_gens

    :ok = ShapeLogCollector.remove_shape(ctx.stack_id, "h-online-1")
    :ok = ShapeLogCollector.remove_shape(ctx.stack_id, "h-online-2")

    for handle <- Map.keys(:sys.get_state(collector).flush_tracker.last_flushed) do
      ShapeLogCollector.notify_flushed(ctx.stack_id, handle, LogOffset.new(lsn, 0))
    end

    assert Support.TestUtils.wait_until(fn ->
             FlushTracker.consumer_durable_boundary(:sys.get_state(collector).flush_tracker) >=
               100
           end)

    gen
  end

  # A pass is the one process a stall check spawns.
  defp stall_check(collector) do
    :erlang.trace(collector, true, [:procs, {:tracer, self()}])
    send(collector, :check_stalled_flushes)
    _ = :sys.get_state(collector)
    :erlang.trace(collector, false, [:procs])
    trace_ref = :erlang.trace_delivered(collector)
    assert_receive {:trace_delivered, ^collector, ^trace_ref}

    assert Support.TestUtils.wait_until(fn ->
             is_nil(:sys.get_state(collector).arena_reclaim_task)
           end)

    if spawns_traced(collector) > 0, do: :scanned, else: :not_scanned
  end

  defp spawns_traced(collector, count \\ 0) do
    receive do
      {:trace, ^collector, :spawn, _pid, _mfa} -> spawns_traced(collector, count + 1)
      {:trace, ^collector, _event, _detail} -> spawns_traced(collector, count)
      {:trace, ^collector, _event, _detail, _extra} -> spawns_traced(collector, count)
    after
      0 -> count
    end
  end

  # One stored shape for the collector to restore.
  defp with_one_shape(ctx) do
    :ok = ShapeStatus.initialize(ctx.stack_id)

    shape = Shape.new!("items", inspector: @inspector, where: "id = 1")
    {:ok, handle} = ShapeStatus.add_shape(ctx.stack_id, shape)
    :ok = ShapeStatus.mark_snapshot_complete(ctx.stack_id, handle)
    :ok = WriteBuffer.flush_sync(ctx.stack_id)

    :ok
  end

  # A stored shape whose log holds a ref into a generation of its own: its directory, and the
  # generation's file.
  defp write_ref_shape(ctx, shape_handle, discriminator) do
    {PureFileStorage, base_opts} = ctx.storage
    shape = Shape.new!("items", inspector: @inspector, where: "id = 1")
    opts = PureFileStorage.for_shape(shape_handle, base_opts)

    writer = PureFileStorage.init_writer!(opts, shape)
    PureFileStorage.set_pg_snapshot(%{xmin: 100}, opts)
    PureFileStorage.mark_snapshot_as_started(opts)
    PureFileStorage.make_new_snapshot!([], opts)

    arena = PayloadArena.open_writer!(base_opts.base_path, discriminator)
    {arena, ref} = PayloadArena.append!(arena, "k1", ~S|{"n":1}|)
    PayloadArena.sync!(arena)

    writer =
      PureFileStorage.append_to_log!(
        [{LogOffset.new(10, 0), "k1", :insert, ~S|{"n":1}|, ref}],
        writer
      )

    PureFileStorage.terminate(writer)

    {PureFileStorage.shape_data_dir(opts),
     Path.join([base_opts.base_path, "payload-arena", "#{arena.gen}.bin"])}
  end

  # What two writers of an earlier boot leave behind: one generation holding a payload no shape
  # log refers to, and one that was opened and never appended to.
  defp with_earlier_generations(ctx) do
    {_storage, %{base_path: base_path}} = ctx.storage

    writer = PayloadArena.open_writer!(base_path, 1)
    {writer, _ref} = PayloadArena.append!(writer, "orphan", ~S|{"n":99}|)
    PayloadArena.sync!(writer)

    empty = PayloadArena.open_writer!(base_path, 2)

    dir = Path.join(base_path, "payload-arena")

    %{
      unreferenced: Path.join(dir, "#{writer.gen}.bin"),
      empty: Path.join(dir, "#{empty.gen}.bin")
    }
  end
end
