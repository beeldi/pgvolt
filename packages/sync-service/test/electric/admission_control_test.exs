defmodule Electric.AdmissionControlTest do
  use ExUnit.Case, async: true

  import Support.ComponentSetup

  alias Electric.AdmissionControl

  describe "admission control with custom table" do
    setup [:with_stack_id_from_test]

    setup %{stack_id: stack_id} do
      # Create a unique table name for each test
      table_name = :"test_admission_#{stack_id}"
      {:ok, pid} = start_supervised({AdmissionControl, table_name: table_name, name: nil})
      %{table_name: table_name, pid: pid}
    end

    test "allows acquiring permits up to the limit", %{table_name: table_name, stack_id: stack_id} do
      # Should be able to acquire 3 permits
      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 3,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 3,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 3,
                 table_name: table_name
               )

      # Fourth should fail
      assert {:error, :overloaded} =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 3,
                 table_name: table_name
               )
    end

    test "allows releasing permits", %{table_name: table_name, stack_id: stack_id} do
      # Acquire up to limit
      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 2,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 2,
                 table_name: table_name
               )

      assert {:error, :overloaded} =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 2,
                 table_name: table_name
               )

      # Release one
      assert :ok = AdmissionControl.release(stack_id, :initial, table_name: table_name)

      # Should be able to acquire again
      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 2,
                 table_name: table_name
               )
    end

    test "tracks initial and existing separately", %{table_name: table_name, stack_id: stack_id} do
      # Acquire 2 initial permits
      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 2,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 2,
                 table_name: table_name
               )

      # Should still be able to acquire existing permits
      assert :ok =
               AdmissionControl.try_acquire(stack_id, :existing,
                 max_concurrent: 2,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id, :existing,
                 max_concurrent: 2,
                 table_name: table_name
               )

      # Both should be at limit now
      assert {:error, :overloaded} =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 2,
                 table_name: table_name
               )

      assert {:error, :overloaded} =
               AdmissionControl.try_acquire(stack_id, :existing,
                 max_concurrent: 2,
                 table_name: table_name
               )

      # Verify counts
      assert %{initial: 2, existing: 2} =
               AdmissionControl.get_current(stack_id, table_name: table_name)
    end

    test "get_current returns correct counts", %{table_name: table_name, stack_id: stack_id} do
      # Initially should be zero
      assert %{initial: 0, existing: 0} =
               AdmissionControl.get_current(stack_id, table_name: table_name)

      # Acquire some permits
      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 10,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 10,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id, :existing,
                 max_concurrent: 10,
                 table_name: table_name
               )

      # Should show correct counts
      assert %{initial: 2, existing: 1} =
               AdmissionControl.get_current(stack_id, table_name: table_name)

      # Release some
      assert :ok = AdmissionControl.release(stack_id, :initial, table_name: table_name)

      # Should update
      assert %{initial: 1, existing: 1} =
               AdmissionControl.get_current(stack_id, table_name: table_name)
    end

    test "handles multiple stacks independently", %{table_name: table_name, stack_id: stack_id} do
      # Use the generated stack_id as base, and create two variations
      stack_id_1 = "#{stack_id}-a"
      stack_id_2 = "#{stack_id}-b"

      # Acquire permits for both stacks
      assert :ok =
               AdmissionControl.try_acquire(stack_id_1, :initial,
                 max_concurrent: 1,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id_2, :initial,
                 max_concurrent: 1,
                 table_name: table_name
               )

      # Both should be at limit
      assert {:error, :overloaded} =
               AdmissionControl.try_acquire(stack_id_1, :initial,
                 max_concurrent: 1,
                 table_name: table_name
               )

      assert {:error, :overloaded} =
               AdmissionControl.try_acquire(stack_id_2, :initial,
                 max_concurrent: 1,
                 table_name: table_name
               )

      # Counts should be separate
      assert %{initial: 1, existing: 0} =
               AdmissionControl.get_current(stack_id_1, table_name: table_name)

      assert %{initial: 1, existing: 0} =
               AdmissionControl.get_current(stack_id_2, table_name: table_name)
    end

    test "doesn't go below zero when releasing", %{table_name: table_name, stack_id: stack_id} do
      # Release without acquiring should not crash
      assert :ok = AdmissionControl.release(stack_id, :initial, table_name: table_name)
      assert :ok = AdmissionControl.release(stack_id, :initial, table_name: table_name)

      # Counter should stay at 0
      assert %{initial: 0, existing: 0} =
               AdmissionControl.get_current(stack_id, table_name: table_name)
    end

    test "emits telemetry events on acquire", %{table_name: table_name, stack_id: stack_id} do
      # Attach telemetry handler
      test_pid = self()
      ref = make_ref()
      handler_id = "test-acquire-#{inspect(ref)}"

      :telemetry.attach(
        handler_id,
        [:electric, :admission_control, :acquire],
        fn event, measurements, metadata, _config ->
          send(test_pid, {:telemetry_acquire, event, measurements, metadata})
        end,
        nil
      )

      # Acquire a permit
      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 10,
                 table_name: table_name
               )

      # Should receive telemetry event (match on stack_id to filter out concurrent tests)
      assert_receive {:telemetry_acquire, [:electric, :admission_control, :acquire], measurements,
                      %{stack_id: ^stack_id} = metadata}

      assert measurements.count == 1
      assert measurements.current == 1
      assert measurements.limit == 10
      assert metadata.kind == :initial

      :telemetry.detach(handler_id)
    end

    test "emits telemetry events on reject", %{table_name: table_name, stack_id: stack_id} do
      # Attach telemetry handler
      test_pid = self()
      ref = make_ref()
      handler_id = "test-reject-#{inspect(ref)}"

      :telemetry.attach(
        handler_id,
        [:electric, :admission_control, :reject],
        fn event, measurements, metadata, _config ->
          send(test_pid, {:telemetry_reject, event, measurements, metadata})
        end,
        nil
      )

      # Fill up permits
      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 2,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 2,
                 table_name: table_name
               )

      # Try to acquire one more (should be rejected)
      assert {:error, :overloaded} =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 2,
                 table_name: table_name
               )

      # Should receive telemetry event (match on stack_id to filter out concurrent tests)
      assert_receive {:telemetry_reject, [:electric, :admission_control, :reject], measurements,
                      %{stack_id: ^stack_id} = metadata}

      assert measurements.count == 1
      assert measurements.limit == 2
      assert metadata.kind == :initial
      assert metadata.reason == :overloaded
      assert metadata.current == 3

      :telemetry.detach(handler_id)
    end

    test "concurrent access is thread-safe", %{table_name: table_name, stack_id: stack_id} do
      max_concurrent = 10

      # Spawn 20 tasks trying to acquire permits
      tasks =
        for _ <- 1..20 do
          Task.async(fn ->
            AdmissionControl.try_acquire(stack_id, :initial,
              max_concurrent: max_concurrent,
              table_name: table_name
            )
          end)
        end

      results = Enum.map(tasks, &Task.await/1)

      # Should have exactly max_concurrent successful acquisitions
      successful = Enum.count(results, &(&1 == :ok))
      failed = Enum.count(results, &(&1 == {:error, :overloaded}))

      assert successful == max_concurrent
      assert failed == 10

      # Verify final count
      assert %{initial: ^max_concurrent, existing: 0} =
               AdmissionControl.get_current(stack_id, table_name: table_name)
    end

    test "release decrements the correct kind", %{table_name: table_name, stack_id: stack_id} do
      # Acquire both kinds
      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 10,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id, :initial,
                 max_concurrent: 10,
                 table_name: table_name
               )

      assert :ok =
               AdmissionControl.try_acquire(stack_id, :existing,
                 max_concurrent: 10,
                 table_name: table_name
               )

      assert %{initial: 2, existing: 1} =
               AdmissionControl.get_current(stack_id, table_name: table_name)

      # Release initial
      assert :ok = AdmissionControl.release(stack_id, :initial, table_name: table_name)

      assert %{initial: 1, existing: 1} =
               AdmissionControl.get_current(stack_id, table_name: table_name)

      # Release existing
      assert :ok = AdmissionControl.release(stack_id, :existing, table_name: table_name)

      assert %{initial: 1, existing: 0} =
               AdmissionControl.get_current(stack_id, table_name: table_name)
    end
  end

  describe "try_swap/4" do
    setup do
      table_name = :"swap_counter_#{System.unique_integer([:positive])}"
      {:ok, _} = start_supervised({AdmissionControl, table_name: table_name, name: nil})
      %{table_name: table_name}
    end

    test "moves the in-flight count from :initial to :existing", %{table_name: t} do
      :ok = AdmissionControl.try_acquire("s", :initial, table_name: t, max_concurrent: 10)
      assert %{initial: 1, existing: 0} = AdmissionControl.get_current("s", table_name: t)

      assert :ok =
               AdmissionControl.try_swap("s", :initial, :existing,
                 table_name: t,
                 max_concurrent: 10
               )

      assert %{initial: 0, existing: 1} = AdmissionControl.get_current("s", table_name: t)
    end

    test "returns {:error, :overloaded} when the destination bucket is full",
         %{table_name: t} do
      # Saturate :existing.
      for _ <- 1..3 do
        :ok = AdmissionControl.try_acquire("s", :existing, table_name: t, max_concurrent: 3)
      end

      :ok = AdmissionControl.try_acquire("s", :initial, table_name: t, max_concurrent: 10)

      assert {:error, :overloaded} =
               AdmissionControl.try_swap("s", :initial, :existing,
                 table_name: t,
                 max_concurrent: 3
               )

      # On failure, source must be unchanged.
      assert %{initial: 1, existing: 3} = AdmissionControl.get_current("s", table_name: t)
    end

    test "is atomic under concurrent swap attempts at the cap", %{table_name: t} do
      # Acquire 10 :initial permits, cap :existing at 5, run 10 concurrent swaps,
      # exactly 5 should succeed.
      for _ <- 1..10 do
        :ok = AdmissionControl.try_acquire("s", :initial, table_name: t, max_concurrent: 100)
      end

      tasks =
        for _ <- 1..10 do
          Task.async(fn ->
            AdmissionControl.try_swap("s", :initial, :existing,
              table_name: t,
              max_concurrent: 5
            )
          end)
        end

      results = Task.await_many(tasks)
      assert Enum.count(results, &(&1 == :ok)) == 5
      assert Enum.count(results, &(&1 == {:error, :overloaded})) == 5
      assert %{initial: 5, existing: 5} = AdmissionControl.get_current("s", table_name: t)
    end

    test "concurrent rejected swaps preserve the destination counter", %{table_name: t} do
      # Pre-saturate :existing at cap=5 via direct acquires.
      for _ <- 1..5 do
        :ok =
          AdmissionControl.try_acquire("s", :existing, table_name: t, max_concurrent: 5)
      end

      # Pre-acquire 10 :initial permits so we have real permits to swap from.
      for _ <- 1..10 do
        :ok =
          AdmissionControl.try_acquire("s", :initial, table_name: t, max_concurrent: 100)
      end

      assert %{initial: 10, existing: 5} = AdmissionControl.get_current("s", table_name: t)

      # All swaps target a saturated :existing — all must reject.
      tasks =
        for _ <- 1..10 do
          Task.async(fn ->
            AdmissionControl.try_swap("s", :initial, :existing,
              table_name: t,
              max_concurrent: 5
            )
          end)
        end

      results = Task.await_many(tasks)

      assert Enum.all?(results, &(&1 == {:error, :overloaded}))

      # Both buckets are exactly back to their starting values.
      assert %{initial: 10, existing: 5} = AdmissionControl.get_current("s", table_name: t)
    end

    test "from_kind cap is preserved against concurrent try_acquire during swap", %{table_name: t} do
      # Saturate :initial at cap=2.
      :ok =
        AdmissionControl.try_acquire("s", :initial, table_name: t, max_concurrent: 2)

      :ok =
        AdmissionControl.try_acquire("s", :initial, table_name: t, max_concurrent: 2)

      # Saturate :existing at cap=2 so every swap rejects (which is the
      # scenario where the from_kind transient under-count would otherwise
      # bite on rollback).
      :ok =
        AdmissionControl.try_acquire("s", :existing, table_name: t, max_concurrent: 2)

      :ok =
        AdmissionControl.try_acquire("s", :existing, table_name: t, max_concurrent: 2)

      # Race many try_swap calls (all will reject) against many
      # try_acquire(:initial) calls (all should reject — :initial is at cap).
      swap_tasks =
        for _ <- 1..50 do
          Task.async(fn ->
            AdmissionControl.try_swap("s", :initial, :existing,
              table_name: t,
              max_concurrent: 2
            )
          end)
        end

      acquire_tasks =
        for _ <- 1..50 do
          Task.async(fn ->
            AdmissionControl.try_acquire("s", :initial, table_name: t, max_concurrent: 2)
          end)
        end

      swap_results = Task.await_many(swap_tasks)
      acquire_results = Task.await_many(acquire_tasks)

      # Every swap rejects (:existing is at cap).
      assert Enum.all?(swap_results, &(&1 == {:error, :overloaded}))

      # Every acquire rejects (:initial was at cap and try_swap never
      # creates a transient under-count for from_kind).
      assert Enum.all?(acquire_results, &(&1 == {:error, :overloaded}))

      # Both buckets stayed at exactly their caps.
      assert %{initial: 2, existing: 2} = AdmissionControl.get_current("s", table_name: t)
    end
  end

  describe "owned permits" do
    setup do
      table_name = :"owned_permits_#{System.unique_integer([:positive])}"
      {:ok, server} = start_supervised({AdmissionControl, table_name: table_name, name: nil})
      %{table_name: table_name, server: server}
    end

    test "are released when the owner is killed while holding one", %{table_name: t} = ctx do
      owner =
        start_owner(fn ->
          AdmissionControl.try_acquire_owned("s", :initial, table_name: t, max_concurrent: 1)
        end)

      assert %{initial: 1, existing: 0} = AdmissionControl.get_current("s", table_name: t)
      assert {:error, :overloaded} = acquire_raw(t, :initial, 1)

      kill_and_sync(owner, ctx.server)

      assert %{initial: 0, existing: 0} = AdmissionControl.get_current("s", table_name: t)
      assert :ok = acquire_raw(t, :initial, 1)
    end

    test "moved to :existing are released as :existing when the owner is killed",
         %{table_name: t} = ctx do
      :ok = acquire_raw(t, :initial, 10)
      :ok = acquire_raw(t, :existing, 10)

      owner =
        start_owner(fn ->
          :ok =
            AdmissionControl.try_acquire_owned("s", :initial, table_name: t, max_concurrent: 10)

          AdmissionControl.try_swap_owned("s", :initial, :existing,
            table_name: t,
            max_concurrent: 10
          )
        end)

      assert %{initial: 1, existing: 2} = AdmissionControl.get_current("s", table_name: t)

      kill_and_sync(owner, ctx.server)

      assert %{initial: 1, existing: 1} = AdmissionControl.get_current("s", table_name: t)
    end

    test "are not released again when the owner released them before exiting",
         %{table_name: t} = ctx do
      :ok = acquire_raw(t, :initial, 10)

      owner =
        start_owner(fn ->
          :ok =
            AdmissionControl.try_acquire_owned("s", :initial, table_name: t, max_concurrent: 10)

          AdmissionControl.release_owned("s", :initial, table_name: t)
        end)

      assert [] == :ets.match_object(t, {{:owned, :_, :_}, :_, :_})
      assert %{initial: 1, existing: 0} = AdmissionControl.get_current("s", table_name: t)

      kill_and_sync(owner, ctx.server)

      assert %{initial: 1, existing: 0} = AdmissionControl.get_current("s", table_name: t)
    end

    test "a rejected acquire leaves nothing to release", %{table_name: t} = ctx do
      :ok = acquire_raw(t, :existing, 1)

      owner =
        start_owner(fn ->
          AdmissionControl.try_acquire_owned("s", :existing, table_name: t, max_concurrent: 1)
        end)

      assert [] == :ets.match_object(t, {{:owned, :_, :_}, :_, :_})
      assert %{initial: 0, existing: 1} = AdmissionControl.get_current("s", table_name: t)

      kill_and_sync(owner, ctx.server)

      assert %{initial: 0, existing: 1} = AdmissionControl.get_current("s", table_name: t)
    end

    test "rejects at capacity without casting to monitor or writing owned ETS entries",
         %{table_name: t} = ctx do
      :ok = acquire_raw(t, :existing, 1)

      targets = monitor_targets(ctx.server, t)
      Enum.each(targets, &:sys.suspend/1)
      on_exit(fn -> Enum.each(targets, fn p -> if Process.alive?(p), do: :sys.resume(p) end) end)

      before_lens = Enum.map(targets, &elem(Process.info(&1, :message_queue_len), 1))

      for _ <- 1..10 do
        assert {:error, :overloaded} =
                 AdmissionControl.try_acquire_owned("s", :existing,
                   table_name: t,
                   max_concurrent: 1
                 )
      end

      after_lens = Enum.map(targets, &elem(Process.info(&1, :message_queue_len), 1))
      assert after_lens == before_lens
      assert [] == :ets.match_object(t, {{:owned, :_, :_}, :_, :_})
    end

    test "reused process skips redundant watch casts after first acquire",
         %{table_name: t} = ctx do
      assert :ok =
               AdmissionControl.try_acquire_owned("s", :existing,
                 table_name: t,
                 max_concurrent: 5
               )

      assert :ok = AdmissionControl.release_owned("s", :existing, table_name: t)

      targets = monitor_targets(ctx.server, t)
      # Sync all monitor processes before suspending so the first watch cast is drained.
      Enum.each(targets, &:sys.get_state/1)
      Enum.each(targets, &:sys.suspend/1)
      on_exit(fn -> Enum.each(targets, fn p -> if Process.alive?(p), do: :sys.resume(p) end) end)

      before_lens = Enum.map(targets, &elem(Process.info(&1, :message_queue_len), 1))

      for _ <- 1..10 do
        assert :ok =
                 AdmissionControl.try_acquire_owned("s", :existing,
                   table_name: t,
                   max_concurrent: 5
                 )

        assert :ok = AdmissionControl.release_owned("s", :existing, table_name: t)
      end

      after_lens = Enum.map(targets, &elem(Process.info(&1, :message_queue_len), 1))
      assert after_lens == before_lens
    end

    test "shards monitor workers and reclaims permits across shards", %{table_name: t} = ctx do
      assert [{:monitor_shards, shards}] = :ets.lookup(t, :monitor_shards)
      assert is_tuple(shards) and tuple_size(shards) == System.schedulers_online()

      owners =
        for _ <- 1..16 do
          start_owner(fn ->
            AdmissionControl.try_acquire_owned("s", :existing,
              table_name: t,
              max_concurrent: 100
            )
          end)
        end

      assert %{initial: 0, existing: 16} = AdmissionControl.get_current("s", table_name: t)

      for owner <- owners do
        kill_and_sync(owner, ctx.server)
      end

      assert %{initial: 0, existing: 0} = AdmissionControl.get_current("s", table_name: t)
    end

    defp monitor_targets(server, table_name) do
      case :ets.lookup(table_name, :monitor_shards) do
        [{:monitor_shards, shards}] -> Tuple.to_list(shards)
        [] -> [server]
      end
    end

    # Runs `fun` in an unlinked process that then waits until it is killed.
    defp start_owner(fun) do
      test_pid = self()

      owner =
        spawn(fn ->
          send(test_pid, {:owner_ran, self(), fun.()})
          Process.sleep(:infinity)
        end)

      assert_receive {:owner_ran, ^owner, _result}
      owner
    end

    defp kill_and_sync(owner, server) do
      ref = Process.monitor(owner)
      Process.exit(owner, :kill)
      assert_receive {:DOWN, ^ref, :process, ^owner, :killed}
      wait_until_forgotten(server, owner)
    end

    defp wait_until_forgotten(server, owner, attempts \\ 100) do
      %{shards: shards} = :sys.get_state(server)
      shard = elem(shards, :erlang.phash2(owner, tuple_size(shards)))
      %{owners: owners} = :sys.get_state(shard)

      cond do
        not Map.has_key?(owners, owner) ->
          :ok

        attempts > 0 ->
          Process.sleep(10)
          wait_until_forgotten(server, owner, attempts - 1)

        true ->
          flunk("the server never handled the owner's exit")
      end
    end

    defp acquire_raw(table_name, kind, max) do
      AdmissionControl.try_acquire("s", kind, table_name: table_name, max_concurrent: max)
    end
  end

  describe "default table name" do
    setup [:with_stack_id_from_test]

    test "uses default table when no table_name specified", %{stack_id: stack_id} do
      # This test uses the global admission control table
      # Should work without table_name option
      assert :ok = AdmissionControl.try_acquire(stack_id, :initial, max_concurrent: 100)
      assert %{initial: 1, existing: 0} = AdmissionControl.get_current(stack_id)
      assert :ok = AdmissionControl.release(stack_id, :initial)
      assert %{initial: 0, existing: 0} = AdmissionControl.get_current(stack_id)
    end
  end
end
