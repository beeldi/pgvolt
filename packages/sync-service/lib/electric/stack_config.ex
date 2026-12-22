defmodule Electric.StackConfig do
  use GenServer

  def put(stack_id, key, val) do
    :ets.insert(table(stack_id), {key, val})
  end

  def lookup(stack_id, key, default \\ nil) do
    :ets.lookup_element(table(stack_id), key, 2, default)
  end

  def spawn_opts(stack_id, process_name) do
    stack_id
    |> lookup(:process_spawn_opts, %{})
    |> Map.get(process_name, [])
  end

  def lookup!(stack_id, key) do
    :ets.lookup_element(table(stack_id), key, 2)
  rescue
    ArgumentError ->
      raise RuntimeError,
        message: "stack config value #{inspect(key)} is missing for stack #{stack_id}"
  end

  @doc false
  # Should provide all required values not defined dynamically at stack init
  def default_seed_config do
    [
      snapshot_timeout_to_first_data: :timer.seconds(30),
      shape_hibernate_after: Electric.Config.default(:shape_hibernate_after),
      shape_enable_suspend?: Electric.Config.default(:shape_enable_suspend?),
      shape_suspend_after: Electric.Config.default(:shape_suspend_after),
      flush_stall_grace_period: Electric.Config.default(:flush_stall_grace_period),
      flush_stall_boot_grace: Electric.Config.default(:flush_stall_boot_grace),
      flush_deferral_round_limit: Electric.Config.default(:flush_deferral_round_limit),
      gather_stall_timeout: Electric.Config.default(:gather_stall_timeout),
      subquery_buffer_max_transactions:
        Electric.Config.default(:subquery_buffer_max_transactions),
      chunk_bytes_threshold: Electric.ShapeCache.LogChunker.default_chunk_size_threshold(),
      feature_flags: [],
      process_spawn_opts: %{},
      consumer_gc_heap_threshold: Electric.Config.default(:consumer_gc_heap_threshold),
      txn_buffer_max_changes: Electric.Config.default(:txn_buffer_max_changes),
      shape_log_max_bytes: Electric.Config.default(:shape_log_max_bytes),
      shape_log_bound_mode: Electric.Config.default(:shape_log_bound_mode),
      stalled_serve_timeout: Electric.Config.default(:stalled_serve_timeout),
      multiplex_deadline_batch_size: Electric.Config.default(:multiplex_deadline_batch_size)
    ]
  end

  ###

  def name(stack_ref) do
    Electric.ProcessRegistry.name(stack_ref, __MODULE__)
  end

  # Every request looks the table up several times, so the prefix is built at compile time.
  @table_prefix "#{inspect(__MODULE__)}:"

  def table(stack_id) do
    :"#{@table_prefix}#{stack_id}"
  end

  ###

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: name(opts))
  end

  @impl GenServer
  def init(opts) do
    stack_id = Keyword.fetch!(opts, :stack_id)

    seed_config = Keyword.merge(default_seed_config(), Keyword.get(opts, :seed_config, []))

    tab = table(stack_id)
    :ets.new(tab, [:public, :named_table, :set, read_concurrency: true])
    :ets.insert(tab, [{:params_cache_schema_epoch, 0} | seed_config])
    Electric.Shapes.Api.Params.init_cache(stack_id)

    {:ok, nil}
  end
end
