defmodule Support.TransactionConsumer do
  use GenServer, restart: :temporary

  alias Electric.Replication.Changes

  import ExUnit.Assertions

  def name(stack_id, shape_handle) do
    Electric.Shapes.ConsumerRegistry.name(stack_id, shape_handle)
  end

  def name(opts) when is_list(opts) do
    name(Keyword.fetch!(opts, :stack_id), Keyword.fetch!(opts, :shape_handle))
  end

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: name(opts))
  end

  def assert_consume(consumers, evts, timeout \\ ExUnit.configuration()[:assert_receive_timeout]) do
    for consumer <- consumers, into: MapSet.new() do
      assert_receive {Support.TransactionConsumer, ^consumer, received_evts}, timeout

      evts
      |> Enum.zip(received_evts)
      |> Enum.map(fn {expected, received} ->
        case expected do
          %Changes.TransactionFragment{} = txn_fragment ->
            assert %Changes.TransactionFragment{} = received

            assert Map.drop(received, [:changes, :affected_relations, :change_count]) ==
                     Map.drop(txn_fragment, [:changes, :affected_relations, :change_count])

            assert length(received.changes) == length(txn_fragment.changes)

            Enum.zip(received.changes, txn_fragment.changes)
            |> Enum.each(fn {received_change, expected_change} ->
              drop_keys =
                if match?(%Changes.PreparedChange{}, received_change),
                  do: [:key, :old_key, :last?],
                  else: [:key, :old_key]

              assert Map.drop(unwrap_prepared(received_change), drop_keys) ==
                       Map.drop(expected_change, drop_keys)
            end)

            txn_fragment.xid

          %Changes.Relation{id: id} ->
            assert %Changes.Relation{id: ^id} = received
            id
        end
      end)
    end
    |> Enum.to_list()
    |> List.flatten()
  end

  # When a change fans out to several shapes that would each convert it identically, the router
  # converts once and routes the shared result, so consumers receive that rather than the raw
  # change. The change itself is what these assertions are about either way.
  defp unwrap_prepared(%Changes.PreparedChange{change: change}), do: change
  defp unwrap_prepared(change), do: change

  def refute_consume(consumers, timeout \\ 100) do
    for consumer <- consumers do
      refute_receive {Support.TransactionConsumer, ^consumer, _}, timeout
    end
  end

  def stop(pid, reason) do
    GenServer.cast(pid, {:stop, reason})
  end

  @doc """
  Make the consumer die with `reason` without running its `terminate/2` callback,
  like a crash that aborts terminate would.
  """
  def crash(pid, reason) do
    GenServer.cast(pid, {:crash, reason})
  end

  def init(opts) do
    Process.flag(:trap_exit, true)
    {:ok, stack_id} = Keyword.fetch(opts, :stack_id)
    {:ok, parent} = Keyword.fetch(opts, :parent)
    {:ok, id} = Keyword.fetch(opts, :id)
    action = Keyword.get(opts, :action, :create)
    shape = Keyword.fetch!(opts, :shape)
    shape_handle = Keyword.fetch!(opts, :shape_handle)
    handle_event_delay = Keyword.get(opts, :handle_event_delay)

    Electric.Replication.ShapeLogCollector.add_shape(stack_id, shape_handle, shape, action)

    {:ok,
     %{
       id: id,
       stack_id: stack_id,
       parent: parent,
       shape_handle: shape_handle,
       handle_event_delay: handle_event_delay,
       silent_exit?: false
     }}
  end

  def handle_call(
        {:handle_event, %Changes.TransactionFragment{} = txn_fragment, _ctx},
        from,
        state
      ) do
    if state.handle_event_delay, do: Process.sleep(state.handle_event_delay)
    send(state.parent, {__MODULE__, {state.id, self()}, [txn_fragment]})

    handle = state.shape_handle

    # Under shared conversion the router hands the consumer a PreparedChange wrapping the raw
    # change, so the control-record clauses below must match the unwrapped form the same way the
    # assertions do.
    case Enum.map(txn_fragment.changes, &unwrap_prepared/1) do
      [
        %Changes.NewRecord{
          record: %{"id" => "stop-with-reason", "handle" => ^handle, "reason" => reason}
        }
      ] ->
        exit(reason)

      [
        %Changes.NewRecord{
          record: %{"id" => "die-silently", "handle" => ^handle, "reason" => reason}
        }
      ] ->
        # Exit without deregistering from the collector, as a real consumer does for a
        # bare :shutdown or :normal and as one that dies without running terminate/2 does.
        {:stop, reason, %{state | silent_exit?: true}}

      [%Changes.NewRecord{record: %{"id" => "hang", "handle" => ^handle}}] ->
        # Wedge alive inside the broadcast without replying, like a consumer stuck
        # on a hung storage write: only a kill can end it.
        Process.sleep(:infinity)

      [%Changes.NewRecord{record: %{"id" => "block-until-released", "handle" => ^handle}}] ->
        # Hold the reply so the test can hold the ShapeLogCollector inside
        # ConsumerRegistry.publish/2 and observe its state mid-fan-out. The
        # test releases us with `GenServer.reply(from, :ok)`.
        send(state.parent, {__MODULE__, {state.id, self()}, {:blocked, from}})
        {:noreply, state}

      _ ->
        {:reply, :ok, state}
    end
  end

  def handle_call({:handle_event, %Changes.Relation{} = relation, _ctx}, _from, state) do
    send(state.parent, {__MODULE__, {state.id, self()}, [relation]})
    {:reply, :ok, state}
  end

  def handle_cast({:stop, reason}, state) do
    {:stop, reason, state}
  end

  def handle_cast({:crash, reason}, state) do
    # Stop trapping exits and take an exit signal from a linked process: the
    # process dies with `reason` and terminate/2 never runs.
    Process.flag(:trap_exit, false)
    spawn_link(fn -> exit(reason) end)
    {:noreply, state}
  end

  # we no longer monitor consumer processes in the ShapeLogCollector
  # so consumers must de-register themselves
  def terminate(reason, %{silent_exit?: true} = state) do
    send(state.parent, {__MODULE__, {state.id, self()}, {:terminate, reason}})
  end

  def terminate(reason, %{stack_id: stack_id, shape_handle: shape_handle} = state) do
    send(state.parent, {__MODULE__, {state.id, self()}, {:terminate, reason}})
    Electric.Replication.ShapeLogCollector.remove_shape(stack_id, shape_handle)
  end

  # Forward stall challenges from the ShapeLogCollector so tests can observe
  # them; answering (or not) is up to the test.
  def handle_info(:verify_flush_progress, state) do
    send(state.parent, {:flush_progress_challenged, self()})
    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}
end
