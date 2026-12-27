defmodule Electric.Shapes.ConsumerRegistry do
  alias Electric.Replication.Changes.Relation
  alias Electric.ShapeCache
  alias Electric.Telemetry.OpenTelemetry

  import Electric, only: [is_stack_id: 1, is_shape_handle: 1]

  require Logger

  defstruct table: nil,
            stack_id: nil

  @type stack_id() :: Electric.stack_id()
  @type stack_ref() :: stack_id() | [stack_id: stack_id()] | %{stack_id: stack_id()}
  @type shape_handle() :: Electric.shape_handle()
  @type t() :: %__MODULE__{
          table: :ets.table(),
          stack_id: stack_id()
        }

  @consumer_suspend_reason Electric.ShapeCache.ShapeCleaner.consumer_suspend_reason()

  # How long broadcast waits for consumer replies before escalating to a kill of the
  # unresponsive writers (:broadcast_reply_grace config). A reply covers one bounded
  # fragment write, not a snapshot (buffering consumers reply immediately and defer
  # instead), so a minute is generous. Must stay well below the collector's
  # :gather_stall_timeout — the kill here is the recovery that lets the gather
  # finalize before that deadline crashes the whole stack.
  defp broadcast_reply_grace, do: Electric.Config.get_env(:broadcast_reply_grace)

  def name(stack_id, shape_handle) when is_stack_id(stack_id) and is_shape_handle(shape_handle) do
    {:via, __MODULE__, {stack_id, shape_handle}}
  end

  def register_name({stack_id, shape_handle}, pid)
      when is_stack_id(stack_id) and is_shape_handle(shape_handle) do
    if register_consumer!(pid, shape_handle, ets_name(stack_id)), do: :yes, else: :no
  end

  # This is intentionally a no-op. The ETS entry is removed explicitly via
  # remove_consumer/2 as part of shape cleanup in ShapeCleaner, not
  # automatically when the consumer process exits.
  #
  # If we removed the ETS entry here on process exit, there's a race: the SLC
  # could receive an operation for the shape, see no consumer registered, start
  # a new one, and _then_ get the "remove shape" call for the old handle —
  # leaving an orphan consumer process.
  #
  # A crashed consumer is never restarted by a supervisor. Its shape handle is
  # invalidated and a fresh shape (with a new handle and new consumer) is
  # created on the next client request. But since shape invalidation is async,
  # we keep the entry in the registry in the meantime to avoid accidentally
  # restarting the consumer for it to process new transactions when the shape
  # is already on the way out.
  def unregister_name({_stack_id, _shape_handle}) do
    :ok
  end

  def whereis_name({stack_id, shape_handle}) do
    whereis(stack_id, shape_handle) || :undefined
  end

  @spec whereis(stack_ref(), shape_handle()) :: pid() | nil
  def whereis(stack_ref, shape_handle) when is_shape_handle(shape_handle) do
    consumer_pid(shape_handle, ets_name(stack_ref))
  end

  @doc """
  Whether the shape's consumer exited without suspending, so that the shape's log may lack
  transactions it was sent. A suspending consumer unregisters before it exits; any other stays
  registered until its shape is removed.
  """
  @spec exited?(stack_ref(), shape_handle()) :: boolean()
  def exited?(stack_ref, shape_handle) do
    case whereis(stack_ref, shape_handle) do
      nil -> false
      pid -> not Process.alive?(pid)
    end
  end

  @spec active_consumer_count(stack_id()) :: non_neg_integer()
  def active_consumer_count(stack_id) when is_binary(stack_id) do
    case :ets.info(ets_name(stack_id), :size) do
      :undefined -> 0
      size -> size
    end
  rescue
    ArgumentError -> 0
  end

  @spec register_consumer(pid(), shape_handle(), stack_id()) :: {:ok, non_neg_integer()}
  def register_consumer(pid, shape_handle, stack_id) when is_binary(stack_id) do
    register_consumer(pid, shape_handle, ets_name(stack_id))
  end

  @spec register_consumer(pid(), shape_handle(), t()) :: {:ok, non_neg_integer()}
  def register_consumer(pid, shape_handle, %__MODULE__{table: table}) do
    register_consumer(pid, shape_handle, table)
  end

  @spec register_consumer(pid(), shape_handle(), :ets.table()) :: {:ok, non_neg_integer()}
  def register_consumer(pid, shape_handle, table) when is_atom(table) or is_reference(table) do
    register_consumer!(pid, shape_handle, table)
    :ok
  end

  defp register_consumer!(pid, shape_handle, table)
       when is_pid(pid) and (is_atom(table) or is_reference(table)) do
    :ets.insert_new(table, [{shape_handle, pid}])
  end

  @spec publish(%{shape_handle() => term()}, t()) ::
          {undeliverable :: %{shape_handle() => term()}, delivered :: %{shape_handle() => pid()}}
  def publish(events_by_handle, _registry_state) when events_by_handle == %{}, do: {%{}, %{}}

  def publish(events_by_handle, registry_state) do
    {suspended, undeliverable, delivered} =
      resolve_and_broadcast(events_by_handle, registry_state)

    # Retry suspended consumers once with fresh consumer processes.
    # We don't expect new suspensions here since we're targeting previously
    # suspended consumers explicitly.
    {still_suspended, retry_undeliverable, retry_delivered} =
      resolve_and_broadcast(suspended, registry_state)

    removed_shapes =
      if still_suspended != %{} do
        handles = Map.keys(still_suspended)
        Logger.warning(["Consumers still suspended after retry: ", inspect(handles)])
        Electric.ShapeCache.ShapeCleaner.remove_shapes(registry_state.stack_id, handles)
        Map.new(handles, &{&1, {:publish, :shape_removed}})
      else
        %{}
      end

    undeliverable =
      undeliverable
      |> Map.merge(retry_undeliverable)
      |> Map.merge(removed_shapes)

    {undeliverable, Map.merge(delivered, retry_delivered)}
  end

  defp resolve_and_broadcast(events_by_handle, _registry_state)
       when events_by_handle == %{}, do: {%{}, %{}, %{}}

  defp resolve_and_broadcast(events_by_handle, %{table: table} = registry_state) do
    {to_broadcast, to_remove, undeliverable} =
      Enum.reduce(events_by_handle, {[], [], %{}}, fn {handle, event},
                                                      {acc, to_remove, undeliverable} ->
        case consumer_pid(handle, table) ||
               start_consumer_for_event(handle, event, registry_state) do
          nil -> {acc, to_remove, Map.put(undeliverable, handle, {:publish, :no_shape})}
          :remove_shape -> {acc, [handle | to_remove], undeliverable}
          pid -> {[{handle, event, pid} | acc], to_remove, undeliverable}
        end
      end)

    {suspended, crashed_or_missing, delivered} = broadcast(to_broadcast)

    # Starting the missing consumers takes a while, and a consumer looked up before that may have
    # suspended by the time it is monitored, which then reports :noproc.
    {finished_suspending, crashed_or_missing} =
      Map.split_with(crashed_or_missing, fn {handle, reason} ->
        reason == :noproc and not exited?(registry_state.stack_id, handle)
      end)

    suspended =
      Map.merge(suspended, Map.take(events_by_handle, Map.keys(finished_suspending)))

    if crashed_or_missing != %{} do
      Logger.warning(fn ->
        [
          "Consumer processes crashed or missing during broadcast: ",
          inspect(crashed_or_missing)
        ]
      end)
    end

    undeliverable =
      undeliverable
      |> Map.merge(crashed_or_missing)
      |> Map.merge(remove_idle_shapes(to_remove, registry_state))

    {suspended, undeliverable, delivered}
  end

  # A relation change ends every shape it reaches, so a shape without a consumer is removed as it
  # is. The caller holds replication for the whole stack: starting a consumer per idle shape, one
  # after the other and only for it to stop, would hold it for as long as they all take to start.
  defp start_consumer_for_event(_handle, {:handle_event, %Relation{}, _ctx}, _registry_state),
    do: :remove_shape

  defp start_consumer_for_event(handle, _event, registry_state),
    do: start_consumer!(handle, registry_state)

  defp remove_idle_shapes([], _registry_state), do: %{}

  # Removed before this returns: the caller records the new schema next, and a restart compares
  # the table with that record, so a shape still listed by then would outlive its schema.
  defp remove_idle_shapes(handles, %{stack_id: stack_id}) do
    Logger.notice(
      "Schema of a table changed - removing #{length(handles)} of its shapes that have no running consumer"
    )

    wait =
      Electric.StackConfig.lookup(
        stack_id,
        :gather_stall_timeout,
        Electric.Config.default(:gather_stall_timeout)
      )

    :ok = ShapeCache.ShapeCleaner.remove_shapes_waiting(stack_id, handles, wait)
    Map.new(handles, &{&1, {:publish, :shape_removed}})
  end

  @spec remove_consumer(shape_handle(), t()) :: :ok
  def remove_consumer(shape_handle, %__MODULE__{table: table}) do
    do_remove_consumer(shape_handle, table)
  end

  @spec remove_consumer(shape_handle(), stack_id()) :: :ok
  def remove_consumer(shape_handle, stack_id) when is_stack_id(stack_id) do
    do_remove_consumer(shape_handle, ets_name(stack_id))
  end

  @spec do_remove_consumer(shape_handle(), :ets.table()) :: :ok
  defp do_remove_consumer(shape_handle, table) when is_atom(table) or is_reference(table) do
    :ets.delete(table, shape_handle)
    :ok
  end

  @doc """
  Calls many GenServers asynchronously with per-handle messages and waits
  for their responses before returning.

  Returns a tuple `{suspended, crashed, delivered}` where:
  - `suspended` is a map of `shape_handle => event` for handles whose consumers
    suspended (these should be retried by the caller)
  - `crashed` is a map of `shape_handle => exit_reason` for handles whose consumers
    crashed (these should NOT be retried)
  - `delivered` is a map of `shape_handle => pid` for handles whose consumers
    processed the event

  A consumer that neither replies nor dies within the reply grace period is
  killed and classified as crashed with reason `{:killed, :broadcast_unresponsive}`,
  so this function always returns.
  """
  @spec broadcast([{shape_handle(), term(), pid() | nil}]) ::
          {%{shape_handle() => term()}, %{shape_handle() => term()}, %{shape_handle() => pid()}}
  def broadcast(handle_event_pids) do
    # Based on OTP GenServer.call, see:
    # https://github.com/erlang/otp/blob/090c308d7c925e154240685174addaa516ea2f69/lib/stdlib/src/gen.erl#L243
    #
    # Filter out nil pids to handle the race condition where a shape is removed
    # from ShapeStatus but events still arrive for it (EventRouter removal is async).
    # When start_consumer_for_handle returns {:error, :no_shape}, the pid is nil.
    handle_event_pids
    |> Enum.reject(fn {_handle, _event, pid} -> is_nil(pid) end)
    |> Map.new(fn {handle, event, pid} ->
      ref = Process.monitor(pid)
      send(pid, {:"$gen_call", {self(), ref}, event})
      {ref, {handle, event, pid}}
    end)
    |> await_replies({%{}, %{}, %{}})
    |> tap(fn {suspended, _crashed, _delivered} ->
      if suspended != %{} do
        Logger.debug(fn ->
          ["Re-trying suspended shape handles ", inspect(Map.keys(suspended))]
        end)
      end
    end)
  end

  # Replies are taken in arrival order. Waiting on one specific ref at a time makes
  # every out-of-turn reply rescan the mailbox, which is quadratic in the number of
  # shapes a single transaction touches: at 8,000 shapes that is 4.2 s of scanning
  # against 17 ms here, all of it on the ShapeLogCollector's single process.
  # The grace is one deadline for the whole broadcast, not a fresh countdown per message.
  # `after` restarts every time the mailbox delivers, so a per-message grace expires only once
  # the LAST healthy consumer has replied: the effective wait is the consumer count times the
  # grace. That erases the margin this value exists to hold. It is set an order of magnitude
  # below :gather_stall_timeout precisely so the kill is the recovery that lets the gather
  # finalize, and ten slow consumers are enough to carry the broadcast past the stall deadline
  # that crashes the whole stack instead.
  defp await_replies(outstanding, acc, phase \\ nil)

  defp await_replies(outstanding, acc, _phase) when outstanding == %{}, do: acc

  defp await_replies(outstanding, acc, nil),
    do: await_replies(outstanding, acc, {:awaiting, deadline_in(broadcast_reply_grace())})

  defp await_replies(outstanding, {suspended, crashed, delivered}, {stage, _deadline} = phase) do
    force_killed? = stage == :draining

    receive do
      {ref, _reply} when :erlang.is_map_key(ref, outstanding) ->
        Process.demonitor(ref, [:flush])
        {handle, _event, pid} = Map.fetch!(outstanding, ref)

        await_replies(
          Map.delete(outstanding, ref),
          {suspended, crashed, Map.put(delivered, handle, pid)},
          phase
        )

      {:DOWN, ref, _, _, @consumer_suspend_reason} when :erlang.is_map_key(ref, outstanding) ->
        # Consumer is in the act of suspending as the txn arrives.
        # Return for retry (publish/2 will start a new consumer instance).
        {handle, event, _pid} = Map.fetch!(outstanding, ref)

        await_replies(
          Map.delete(outstanding, ref),
          {Map.put(suspended, handle, event), crashed, delivered},
          phase
        )

      {:DOWN, ref, _, _, reason} when :erlang.is_map_key(ref, outstanding) ->
        # Consumer crashed — do not retry, return the crash reason.
        {handle, _event, _pid} = Map.fetch!(outstanding, ref)

        await_replies(
          Map.delete(outstanding, ref),
          {suspended, Map.put(crashed, handle, down_reason(reason, force_killed?)), delivered},
          phase
        )
    after
      remaining_ms(phase) ->
        handle_deadline(phase, outstanding, {suspended, crashed, delivered})
    end
  end

  defp deadline_in(ms), do: System.monotonic_time(:millisecond) + ms

  defp remaining_ms({_stage, deadline}),
    do: max(0, deadline - System.monotonic_time(:millisecond))

  # A consumer that stays alive but never replies wedges the whole pipeline behind this wait —
  # the monitors above only catch death. Kill the unresponsive writers: their DOWNs land in this
  # same receive and classify them as crashes, invalidating the shapes instead of pinning the
  # stack.
  defp handle_deadline({:awaiting, _}, outstanding, {suspended, crashed, delivered}) do
    handles = Enum.map(outstanding, fn {_ref, {handle, _event, _pid}} -> handle end)

    Logger.error(
      "Killing #{map_size(outstanding)} consumer(s) unresponsive to a broadcast " <>
        "for #{broadcast_reply_grace()}ms: #{inspect(handles)}"
    )

    Enum.each(outstanding, fn {_ref, {_handle, _event, pid}} -> Process.exit(pid, :kill) end)

    await_replies(
      outstanding,
      {suspended, crashed, delivered},
      {:draining, deadline_in(broadcast_reply_grace())}
    )
  end

  # An untrappable kill always produces a DOWN, so draining normally ends by emptying
  # `outstanding` through the receive above. Classifying here rather than looping is what makes
  # "this function always returns" true of the code and not just of the docstring.
  defp handle_deadline({:draining, _}, outstanding, {suspended, crashed, delivered}) do
    Logger.error(
      "#{map_size(outstanding)} killed consumer(s) never reported DOWN; " <>
        "classifying them as unresponsive"
    )

    crashed =
      Enum.reduce(outstanding, crashed, fn {ref, {handle, _event, _pid}}, acc ->
        Process.demonitor(ref, [:flush])
        Map.put(acc, handle, down_reason(:killed, true))
      end)

    {suspended, crashed, delivered}
  end

  # A plain :killed after our own kill escalation is that kill coming back. Report
  # it as a distinguishable crash: downstream, the ShapeLogCollector classifies
  # bare :killed with supervisor teardowns (entry left pinned, no invalidation),
  # which would contradict the escalation's whole point — an unresponsive writer's
  # shape must be invalidated now, not pinned until the stall check fires.
  defp down_reason(:killed, true), do: {:killed, :broadcast_unresponsive}
  defp down_reason(reason, _force_killed?), do: reason

  @doc """
  Dynamically (re-)enable consumer suspension on all running consumers.

  This allows for dynamically re-configuring consumer suspension even if it was
  disabled, because the configuration message will have the side-effect of
  waking all consumers from hibernation.

  The `jitter_period` value allows for spreading the hibernation of existing
  consumers over a time period to avoid a sudden rush of hibernation events.
  Each consumer picks a random timeout between `hibernate_after` and `jitter_period`,
  then hibernates and schedules suspension for `suspend_after` ms later.

  To re-enable consumer suspend:

      # hibernation timeout: 1 min, suspend timeout: 4 min, jitter window: 20 min
      # Consumers will hibernate between 1-20 min, then suspend 4 min after hibernating
      Electric.Shapes.ConsumerRegistry.enable_suspend(stack_id, 60_000, 4 * 60_000, 60_000 * 20)

  Disabling suspension is as easy as:

      Electric.StackConfig.put(stack_id, :shape_enable_suspend?, false)

  """
  @spec enable_suspend(stack_id(), pos_integer(), pos_integer(), pos_integer()) ::
          consumer_count :: non_neg_integer()
  def enable_suspend(stack_id, hibernate_after, suspend_after, jitter_period)
      when is_integer(hibernate_after) and is_integer(suspend_after) and
             is_integer(jitter_period) and jitter_period > hibernate_after do
    Electric.StackConfig.put(stack_id, :shape_hibernate_after, hibernate_after)
    Electric.StackConfig.put(stack_id, :shape_suspend_after, suspend_after)
    Electric.StackConfig.put(stack_id, :shape_enable_suspend?, true)

    :ets.foldl(
      fn {_shape_handle, pid}, n ->
        if Process.alive?(pid),
          do: send(pid, {:configure_suspend, hibernate_after, suspend_after, jitter_period})

        n + 1
      end,
      0,
      ets_name(stack_id)
    )
  end

  defp consumer_pid(handle, table) do
    :ets.lookup_element(table, handle, 2, nil)
  rescue
    ArgumentError -> nil
  end

  defp start_consumer!(handle, %__MODULE__{stack_id: stack_id} = state) do
    OpenTelemetry.with_span(
      "consumer_registry.start_consumer",
      ["shape.handle": handle],
      state.stack_id,
      fn ->
        otel_ctx = OpenTelemetry.get_current_context()

        case ShapeCache.start_consumer_for_handle(handle, stack_id, otel_ctx: otel_ctx) do
          {:ok, pid} ->
            Logger.debug(fn -> ["Started consumer for existing handle ", handle] end)

            pid

          {:error, :no_shape} ->
            nil

          {:error, reason} ->
            raise RuntimeError,
              message:
                "Stack #{stack_id} unable to start consumer process for shape handle #{handle}: #{inspect(reason)}"
        end
      end
    )
  end

  @doc false
  def registry_table(stack_id) do
    :ets.new(ets_name(stack_id), [
      :public,
      :named_table,
      write_concurrency: :auto,
      read_concurrency: true
    ])
  end

  def new(stack_id, opts \\ []) when is_binary(stack_id) do
    table = registry_table(stack_id)
    Electric.Shapes.Consumer.Materializer.init_link_values_table(stack_id)

    state = struct(__MODULE__, Keyword.merge(opts, stack_id: stack_id, table: table))

    {:ok, state}
  end

  defp ets_name(opts) when is_list(opts) or is_map(opts) do
    ets_name(Access.fetch!(opts, :stack_id))
  end

  defp ets_name(stack_id) when is_stack_id(stack_id) do
    :"#{inspect(__MODULE__)}:#{stack_id}"
  end
end
