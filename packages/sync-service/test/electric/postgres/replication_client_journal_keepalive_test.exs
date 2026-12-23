defmodule Electric.Postgres.ReplicationClientJournalKeepaliveTest do
  # Journal mode acks the slot at the journal boundary, so WAL that carries nothing for
  # the publication (other databases, unpublished churn) used to pile up behind a pinned
  # ack on any published-write-quiet stack. A keepalive over a fully drained pipeline now
  # advances the slot — but only by first writing a durable idle-boundary marker into the
  # journal, so the next boot still finds the slot and the journal's coverage lined up.
  # While anything is in flight, or a boot replay is pending, the pin holds: acking the
  # server's wal_end past undelivered work is exactly the bug this file always guarded.
  use ExUnit.Case, async: true

  import Support.ComponentSetup,
    only: [with_registry: 1, with_stack_id_from_test: 1, with_lsn_tracker: 1]

  alias Electric.LsnTracker
  alias Electric.Postgres.ReplicationClient
  alias Electric.Postgres.ReplicationClient.MessageConverter
  alias Electric.Postgres.ReplicationClient.State
  alias Electric.Replication.Changes.Relation
  alias Electric.Replication.TxnJournal

  @journal_boundary 1_000
  @server_wal_end 9_000_000

  @moduletag :tmp_dir

  setup [:with_stack_id_from_test, :with_registry, :with_lsn_tracker]

  defp journal_mode_state(ctx, overrides) do
    struct!(
      %State{
        handle_event: {__MODULE__, :unused, []},
        publication_name: "test_pub",
        stack_id: ctx.stack_id,
        step: :streaming,
        ack_after_journal?: true,
        journal_base_path: ctx.tmp_dir,
        flushed_wal: @journal_boundary,
        received_wal: @journal_boundary,
        message_converter: MessageConverter.new(max_tx_size: nil, max_batch_size: 100)
      },
      overrides
    )
  end

  defp with_relation_in_flight(state) do
    ref = Process.monitor(spawn(fn -> :ok end))

    %{
      state
      | in_flight:
          :queue.in(
            {ref, %Relation{}, 60_000, System.monotonic_time(:millisecond)},
            state.in_flight
          ),
        in_flight_count: state.in_flight_count + 1
    }
  end

  defp primary_keepalive(wal_end, reply),
    do: <<?k, wal_end::64, 0::64, reply>>

  defp journal_coverage(base_path),
    do: TxnJournal.last_commit_tx_offset(base_path, TxnJournal.list_generations(base_path))

  test "a keepalive over a drained pipeline advances the slot behind a durable marker", ctx do
    state = journal_mode_state(ctx, [])

    # outside the publication).
    {:noreply, [status_update], state} =
      ReplicationClient.handle_data(primary_keepalive(@server_wal_end, 1), state)

    <<?r, _received::64, flush_lsn::64, _apply::64, _clock::64, 0>> = status_update

    # with it — the next boot's guard reads the same position from disk.
    assert state.flushed_wal == @server_wal_end - 1
    assert flush_lsn == @server_wal_end
    assert journal_coverage(ctx.tmp_dir) == @server_wal_end - 1
  end

  test "a keepalive holds the journal boundary while events are in flight", ctx do
    state = journal_mode_state(ctx, []) |> with_relation_in_flight()

    {:noreply, [status_update], state} =
      ReplicationClient.handle_data(primary_keepalive(@server_wal_end, 1), state)

    <<?r, _received::64, flush_lsn::64, _apply::64, _clock::64, 0>> = status_update

    assert state.flushed_wal == @journal_boundary
    assert flush_lsn == @journal_boundary + 1
    assert journal_coverage(ctx.tmp_dir) == nil
  end

  test "a keepalive holds the journal boundary while a boot replay is pending", ctx do
    LsnTracker.mark_journal_replay_pending(ctx.stack_id)
    state = journal_mode_state(ctx, [])

    {:noreply, [status_update], state} =
      ReplicationClient.handle_data(primary_keepalive(@server_wal_end, 1), state)

    <<?r, _received::64, flush_lsn::64, _apply::64, _clock::64, 0>> = status_update

    assert state.flushed_wal == @journal_boundary
    assert flush_lsn == @journal_boundary + 1
    assert journal_coverage(ctx.tmp_dir) == nil
  end

  test "a stale keepalive at or below the boundary journals nothing", ctx do
    state = journal_mode_state(ctx, [])

    {:noreply, [_status_update], state} =
      ReplicationClient.handle_data(primary_keepalive(@journal_boundary, 1), state)

    assert state.flushed_wal == @journal_boundary
    assert journal_coverage(ctx.tmp_dir) == nil
  end

  test "the standby status update never reports flush ahead of write", ctx do
    # one branch that raises flush without moving received.
    state = journal_mode_state(ctx, received_wal: 100, flushed_wal: 200)

    {:noreply, [status_update], _state} =
      ReplicationClient.handle_info(:send_keepalive, state)

    <<?r, write_lsn::64, flush_lsn::64, apply_lsn::64, _clock::64, 0>> = status_update

    # rather than emitting the incoherent flush > write that scrambles its lag columns.
    assert write_lsn >= flush_lsn
    assert write_lsn == 201
    assert flush_lsn == 201
    assert apply_lsn == 201
  end

  # A purge removes the journal, and a slot behind the journal boundary, on a database the stack
  # was pointed at since, resends what a collector started at that boundary dropped. The shape
  # subsystem started again replays from the slot's own position.
  test "a replay from the slot starts at the slot's position, not the journal boundary", ctx do
    journal =
      TxnJournal.open_writer!(ctx.tmp_dir)
      |> TxnJournal.append_event!({:idle_slot_boundary, 300})
      |> TxnJournal.sync!(300)

    File.close(journal.file)

    state =
      journal_mode_state(ctx,
        step: :query_slot_flushed_lsn,
        slot_name: "test_slot",
        display_settings: ["SET dummy = 'test'"],
        flushed_wal: 0
      )

    result = [
      %Postgrex.Result{
        command: :select,
        columns: ["confirmed_flush_lsn"],
        rows: [["0/C9"]],
        num_rows: 1
      }
    ]

    {:query, _query, state} = ReplicationClient.handle_result(result, state)
    assert state.flushed_wal == 300

    :ok = LsnTracker.request_replay_from_slot(ctx.stack_id)
    :ok = LsnTracker.apply_replay_from_slot(ctx.stack_id)

    assert LsnTracker.get_last_processed_lsn(ctx.stack_id) ==
             Electric.Postgres.Lsn.from_integer(200)
  end

  describe "WAL group commit in data batches" do
    def dispatch_stub(_event, test_pid) do
      ref = make_ref()
      send(test_pid, {:dispatched, ref})
      ref
    end

    test "a wide queued commit pauses mid-batch, syncs and resumes only below low water", ctx do
      state =
        journal_mode_state(ctx,
          handle_event: {__MODULE__, :dispatch_stub, [self()]},
          journal_backlog_max_bytes: 10_000
        )
        |> ReplicationClient.handle_data_batch_start()

      assert {:noreply, [], state} = ReplicationClient.handle_data(pg_relation(1), state)
      assert_receive {:dispatched, relation}

      feed = fn state, lsn ->
        Enum.reduce(
          [pg_begin(lsn, lsn), pg_insert(1, String.duplicate("x", 5_500))],
          state,
          fn frame, state ->
            result = ReplicationClient.handle_data(frame, state)
            elem(result, tuple_size(result) - 1)
          end
        )
        |> then(&ReplicationClient.handle_data(pg_commit(lsn, lsn), &1))
      end

      assert {:noreply, [], state} = feed.(state, 2_000)
      assert {:noreply_and_pause, [_], state} = feed.(state, 3_000)
      assert state.journal_backlog_rows == 2
      assert state.journal_backlog_bytes >= 11_000
      assert journal_coverage(ctx.tmp_dir) == 3_000
      assert {:noreply, _, state} = ReplicationClient.handle_info({relation, :ok}, state)
      assert state.socket_paused?
      assert state.journal_backlog_bytes in 5_500..9_999
      assert_receive {:dispatched, first}
      assert {:noreply_and_resume, _, state} = ReplicationClient.handle_info({first, :ok}, state)
      assert %{journal_backlog_rows: 0, journal_backlog_bytes: 0, socket_paused?: false} = state
    end

    test "relation frames count toward the byte budget even with no rows", ctx do
      state =
        journal_mode_state(ctx, journal_backlog_max_bytes: 1)
        |> with_relation_in_flight()

      assert {:noreply_and_pause, [], state} =
               ReplicationClient.handle_data(pg_relation(1), state)

      assert state.journal_backlog_rows == 0
      assert state.journal_backlog_bytes == state.journal.position
      assert state.journal_backlog_bytes > 1

      name = [:electric, :postgres, :replication, :journal_backlog]
      ref = :telemetry_test.attach_event_handlers(self(), [name])
      assert {:noreply, [_], ^state} = ReplicationClient.handle_info(:send_keepalive, state)

      assert_received {^name, ^ref, %{rows: 0, bytes: bytes, oldest_ms: age, paused_ms: paused},
                       %{stack_id: id}}

      assert bytes == state.journal_backlog_bytes
      assert id == ctx.stack_id
      assert age >= paused and paused >= 0
    end

    defp xlog_data(payload), do: <<?w, 0::64, 0::64, 0::64, payload::binary>>

    defp pg_relation(rel_id) do
      xlog_data(
        <<?R, rel_id::32, "public", 0, "items", 0, ?d, 1::16, 1::8, "id", 0, 20::32, 0::32>>
      )
    end

    defp pg_begin(final_lsn, xid), do: xlog_data(<<?B, final_lsn::64, 0::64, xid::32>>)

    defp pg_insert(rel_id, val) do
      xlog_data(<<?I, rel_id::32, ?N, 1::16, ?t, byte_size(val)::32, val::binary>>)
    end

    defp pg_commit(commit_lsn, end_lsn),
      do: xlog_data(<<?C, 0::8, commit_lsn::64, end_lsn::64, 0::64>>)

    test "batches consecutive commits in one data batch into one journal sync and one slot ack",
         ctx do
      state =
        journal_mode_state(ctx,
          handle_event: {__MODULE__, :dispatch_stub, [self()]},
          flushed_wal: 0,
          received_wal: 0,
          pipeline_window: 4,
          pipeline_healthy?: true
        )

      state = ReplicationClient.handle_data_batch_start(state)

      frames = [
        pg_relation(1),
        pg_begin(100, 1),
        pg_insert(1, "a"),
        pg_commit(100, 100),
        pg_begin(200, 2),
        pg_insert(1, "b"),
        pg_commit(200, 200),
        pg_begin(300, 3),
        pg_insert(1, "c"),
        pg_commit(300, 300)
      ]

      {mid_acks, state} =
        Enum.reduce(frames, {[], state}, fn frame, {acks, state} ->
          case ReplicationClient.handle_data(frame, state) do
            {:noreply, state} -> {acks, state}
            {:noreply, more, state} -> {acks ++ more, state}
          end
        end)

      # During the batch: zero slot acks emitted yet, journal still dirty (not datasynced yet).
      assert mid_acks == []
      assert state.journal.dirty? == true
      assert state.flushed_wal == 0

      # At batch end: ONE sync + ONE StandbyStatusUpdate covering the highest commit LSN (300).
      assert {:noreply, [status_update], state} = ReplicationClient.handle_data_batch_end(state)
      <<?r, write_lsn::64, flush_lsn::64, apply_lsn::64, _clock::64, 0>> = status_update

      assert state.journal.dirty? == false
      assert state.flushed_wal == 300
      assert write_lsn == 301
      assert flush_lsn == 301
      assert apply_lsn == 301

      gens = TxnJournal.list_generations(ctx.tmp_dir)
      assert TxnJournal.last_commit_tx_offset(ctx.tmp_dir, gens) == 300
    end

    test "a trailing uncommitted fragment in a batch never causes premature journal roll", ctx do
      # Threshold stays above txn 1's commit alone, and is crossed only by txn 2's trailing
      # uncommitted fragment: batch end must sync and ack txn 1 without rolling txn 2's
      # uncommitted fragment into a closed generation.
      journal = TxnJournal.open_writer!(ctx.tmp_dir, roll_bytes: 2_000)

      state =
        journal_mode_state(ctx,
          handle_event: {__MODULE__, :dispatch_stub, [self()]},
          flushed_wal: 0,
          received_wal: 0,
          journal: journal,
          message_converter: MessageConverter.new(max_tx_size: nil, max_batch_size: 2)
        )

      state = ReplicationClient.handle_data_batch_start(state)
      large_val = String.duplicate("x", 2_500)

      frames = [
        pg_relation(1),
        pg_begin(100, 1),
        pg_insert(1, "a"),
        pg_commit(100, 100),
        # Start a second transaction that emits an uncommitted fragment (batch size 2) without Commit
        pg_begin(200, 2),
        pg_insert(1, large_val),
        pg_insert(1, "b2")
      ]

      {mid_acks, state} =
        Enum.reduce(frames, {[], state}, fn frame, {acks, state} ->
          case ReplicationClient.handle_data(frame, state) do
            {:noreply, state} -> {acks, state}
            {:noreply, more, state} -> {acks ++ more, state}
          end
        end)

      assert mid_acks == []
      assert TxnJournal.needs_roll?(state.journal)
      assert {:noreply, [status_update], state} = ReplicationClient.handle_data_batch_end(state)
      <<?r, _write::64, flush_lsn::64, _apply::64, _clock::64, 0>> = status_update
      assert flush_lsn == 101
      assert state.journal.dirty? == false
      # Must NOT roll the generation while uncommitted txn 2's fragment sits at the tail.
      assert state.journal.closed_gens == []
    end
  end
end
