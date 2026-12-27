defmodule Electric.Shapes.Api do
  alias Electric.Postgres.Inspector
  alias Electric.Replication.LogOffset
  alias Electric.Shapes
  alias Electric.DbConnectionError
  alias Electric.SnapshotError
  alias Electric.Telemetry.OpenTelemetry
  alias Electric.Telemetry.RequestValues

  alias __MODULE__
  alias __MODULE__.Request
  alias __MODULE__.Response
  alias __MODULE__.SseState

  import Electric.Replication.LogOffset, only: [is_log_offset_lt: 2, is_log_offset_lte: 2]

  require Logger

  @options [
    stack_id: [type: :string, required: true],
    inspector: [type: :mod_arg, required: true],
    allow_shape_deletion: [type: :boolean],
    feature_flags: [type: {:list, :string}, default: []],
    keepalive_interval: [type: :integer],
    long_poll_timeout: [type: :integer],
    sse_timeout: [type: :integer],
    max_age: [type: :integer],
    stack_ready_timeout: [type: :integer],
    stale_age: [type: :integer],
    send_cache_headers?: [type: :boolean],
    subset_max_rows: [type: {:custom, Electric.Config, :validate_subset_max_rows, []}],
    subset_stream_hold_ms: [
      type: {:custom, Electric.Config, :validate_subset_stream_hold_ms, []},
      default: Electric.Config.default(:subset_stream_hold_ms)
    ],
    max_shape_request_body_bytes: [
      type: {:custom, Electric.Config, :validate_max_shape_request_body_bytes, []},
      default: Electric.Config.default(:max_shape_request_body_bytes)
    ],
    encoder: [type: :atom],
    max_concurrent_requests: [
      type: :map,
      keys: [
        initial: [type: :integer, required: true],
        existing: [type: :integer, required: true]
      ]
    ]
  ]
  @schema NimbleOptions.new!(@options)
  @option_keys Keyword.keys(@options) |> MapSet.new()

  defguardp is_configured(api) when api.configured

  defguardp is_out_of_bounds(request)
            when LogOffset.is_log_offset_lt(request.last_offset, request.params.offset)

  defstruct [
    :inspector,
    :shape,
    :stack_id,
    :feature_flags,
    :max_concurrent_requests,
    :subset_max_rows,
    subset_stream_hold_ms: Electric.Config.default(:subset_stream_hold_ms),
    max_shape_request_body_bytes: Electric.Config.default(:max_shape_request_body_bytes),
    allow_shape_deletion: false,
    keepalive_interval: 21_000,
    long_poll_timeout: 20_000,
    sse_timeout: 60_000,
    max_age: 60,
    stack_ready_timeout: 5_000,
    stale_age: 300,
    send_cache_headers?: true,
    encoder: Electric.Shapes.Api.Encoder.JSON,
    sse_encoder: Electric.Shapes.Api.Encoder.SSE,
    configured: false
  ]

  @type t() :: %__MODULE__{}
  @type options() :: [unquote(NimbleOptions.option_typespec(@schema))]

  # Aliasing for pattern matching
  @before_all_offset LogOffset.before_all()

  # A consumer busy past this answers a wait_for_lsn request's check too late to vouch for it.
  @consumer_answer_timeout 1_000

  # Need to implement Access behaviour because we use that to extract config
  # when using shapes api
  @behaviour Access

  @doc false
  def implements_persistent_kv({m, f, a}) do
    # wrap the args in a list because they're a keyword list, not an arg list
    implements_persistent_kv(apply(m, f, [a]))
  end

  def implements_persistent_kv(%_{} = struct) do
    case Electric.PersistentKV.impl_for(struct) do
      nil -> {:error, "#{inspect(struct)} does not implement the Electric.PersistentKV protocol"}
      _ -> {:ok, struct}
    end
  end

  @doc false
  def options_schema do
    @schema
  end

  def configure!(opts) do
    {api, _unused_opts} = configure(opts)
    api
  end

  def configure(opts) do
    {valid, extra} = Keyword.split_with(opts, fn {k, _} -> MapSet.member?(@option_keys, k) end)

    options = NimbleOptions.validate!(valid, @schema)

    api = %__MODULE__{configured: true} |> struct(options) |> validate_encoder!()

    {api, extra}
  end

  def plug_opts(opts) do
    {api, config} = configure(opts)

    config
    |> Keyword.put(:api, api)
    |> Keyword.put(:stack_id, api.stack_id)
  end

  defp validate_encoder!(%Api{} = api) do
    Map.update!(api, :encoder, &Shapes.Api.Encoder.validate!/1)
  end

  shape_schema_options =
    Keyword.merge(Keyword.drop(Shapes.Shape.schema_options(), [:inspector]),
      table: [type: :string],
      schema: [type: :string],
      namespace: [type: :string]
    )

  shape_schema = NimbleOptions.new!(shape_schema_options)

  @type shape_opts() :: [unquote(NimbleOptions.option_typespec(shape_schema))]

  @doc """
  Create a version of the given configured Api instance that is specific to the
  given shape.

  This allows you to provide a locked-down version of the API that ignores
  shape-definition parameters such as `table`, `where` and `columns` and only
  honours the shape-tailing parameters such as `offset` and `handle`.
  """
  @spec predefined_shape(t(), shape_opts()) :: {:ok, t()} | {:error, term()}
  def predefined_shape(%Api{} = api, shape_params) do
    # In read-only mode, Shape.new relies on the EtsInspector cache being warm
    # from PersistentKV. If not available, this will return an error.
    with {:ok, _mode} <- hold_until_stack_ready(api),
         {:ok, params} <- normalise_shape_params(shape_params),
         opts = Keyword.merge(params, inspector: api.inspector, feature_flags: api.feature_flags),
         opts =
           if(Keyword.get(opts, :source_positions) == :full_xid,
             do:
               Keyword.put(
                 opts,
                 :source_generation,
                 Electric.StackConfig.lookup(api.stack_id, :full_xid_source_generation)
               ),
             else: opts
           ),
         {:ok, shape} <- Shapes.Shape.new(opts) do
      {:ok, %{api | shape: shape}}
    end
  end

  defp normalise_shape_params(params) do
    case Keyword.fetch(params, :relation) do
      {:ok, {n, t}} when is_binary(n) and is_binary(t) ->
        {:ok, params}

      :error ->
        {table_params, shape_params} = Keyword.split(params, [:table, :namespace, :schema])

        case {table_params[:table], table_params[:namespace] || table_params[:schema]} do
          {nil, nil} ->
            {:error, "No relation or table specified"}

          {table, nil} when is_binary(table) ->
            {:ok, Keyword.put(shape_params, :relation, {"public", table})}

          {table, namespace} ->
            {:ok, Keyword.put(shape_params, :relation, {namespace, table})}
        end
    end
  end

  @doc """
  Validate the parameters for the request and load/create the shape.

  This is a convenience wrapper that calls `validate_params/2` followed by
  `load_shape_info/1`. Use the individual functions when you need to perform
  actions (like admission control) between validation and shape creation.
  """
  @spec validate(t(), %{(atom() | binary()) => term()}) ::
          {:ok, Request.t()} | {:error, Response.t()}
  def validate(%Api{} = api, params) when is_configured(api) do
    with {:ok, request} <- validate_params(api, params),
         {:ok, request} <- load_shape_info(request) do
      {:ok, request}
    end
  end

  @doc """
  Validate request parameters without creating or loading a shape.

  Returns a validated `Request` with parsed parameters and shape definition,
  but no shape handle. Call `load_shape_info/1` afterwards to create or look
  up the shape.
  """
  @spec validate_params(t(), %{(atom() | binary()) => term()}) ::
          {:ok, Request.t()} | {:error, Response.t()}
  def validate_params(%Api{} = api, params) when is_configured(api) do
    with {:ok, mode} <- hold_until_stack_ready(api),
         {:ok, request} <- cast_and_validate_params(api, params) do
      {:ok, %{request | read_only?: mode == :read_only}}
    end
  end

  @doc """
  Load or create the shape for a validated request, and seek to the correct offset.

  Must be called with a request returned by `validate_params/2`.
  """
  @spec load_shape_info(Request.t()) :: {:ok, Request.t()} | {:error, Response.t()}
  def load_shape_info(%Request{} = request) do
    processed_lsn = processed_lsn(request)

    with {:ok, request} <- do_load_shape_info(request) do
      {:ok, request |> vouch_for_covered_lsn() |> seek(processed_lsn)}
    end
  end

  defp vouch_for_covered_lsn(%Request{params: %{wait_for_lsn: nil}} = request), do: request

  defp vouch_for_covered_lsn(%Request{api: %{stack_id: stack_id}} = request) do
    {covered_lsn, replay_generation} = covered_lsn(stack_id)

    case vouch(request, replay_generation) do
      :vouched -> %{request | covered_lsn: covered_lsn}
      _unvouched_or_moved -> %{request | covered_lsn: 0}
    end
  end

  # The broadcast position is either a commit already fanned out to the shapes' consumers or the
  # WAL end of a server keepalive, which no later commit can start below, so every transaction
  # before it was fanned out. On an idle database the keepalive that follows a commit carries the
  # end of that commit's record. The last processed LSN is not one of these: the replication
  # client sets it from the slot's position before anything is fanned out. It comes with the
  # replay generation, read first, for `vouch/2`.
  defp covered_lsn(stack_id) do
    replay_generation = Electric.LsnTracker.replay_generation(stack_id)
    {max(Electric.LsnTracker.get_last_broadcast_lsn(stack_id) - 1, 0), replay_generation}
  end

  # Called after reading the covered LSN. Every transaction at or below it that changes the shape
  # was handed to the shape's consumer, so once the consumer holds what it was handed, its log
  # has them all, and an offset that has not moved since the request read it ends past them.
  # A stack that does not run the consumers here only reads what another instance synced to disk.
  # A shape subsystem stopped and started again since the covered LSN was read replays from the
  # slot what a stopped writer may have lost below it, and its consumer holds the log at the same
  # offset until the replay delivers that.
  defp vouch(%Request{} = request, replay_generation) do
    %{
      handle: shape_handle,
      last_offset: last_offset,
      params: %{shape_definition: shape_def},
      api: %{stack_id: stack_id}
    } = request

    cond do
      Electric.StatusMonitor.status(stack_id).shape != :up ->
        :unvouched

      not Shapes.Consumer.holds_handled_transactions?(
        stack_id,
        shape_handle,
        @consumer_answer_timeout
      ) ->
        :unvouched

      Shapes.resolve_shape_handle(stack_id, shape_handle, shape_def) !=
          {shape_handle, last_offset} ->
        :moved

      is_nil(replay_generation) or
          Electric.LsnTracker.replay_generation(stack_id) != replay_generation ->
        :unvouched

      true ->
        :vouched
    end
  end

  @spec validate_for_delete(t(), %{(atom() | binary()) => term()}) ::
          {:ok, Request.t()} | {:error, Response.t()}
  def validate_for_delete(%Api{} = api, params) do
    with {:ok, _mode} <- hold_until_stack_ready(api, require: :active) do
      Api.Delete.validate_for_delete(api, params)
    end
  end

  defp cast_and_validate_params(api, params) do
    with {:ok, request_params} <- Api.Params.validate(api, params) do
      request_for_params(
        api,
        request_params,
        %Response{
          api: api,
          params: request_params,
          shape_definition: request_params.shape_definition
        }
      )
    end
  end

  @doc false
  def request_for_params(%Api{} = api, request_params, response \\ %Response{}) do
    {:ok,
     %Request{
       api: api,
       params: request_params,
       response: response
     }}
  end

  @spec delete_shape(Request.t()) :: Response.t()
  def delete_shape(%Request{handle: handle} = request) when is_binary(handle) do
    %{api: %{stack_id: stack_id}} = request
    :ok = Shapes.clean_shape(stack_id, handle)

    # Delete responses don't need to have cleanup operations appended
    # after the body has been read, so mark them as finalized
    Response.final(%Response{status: 202, body: []})
  end

  def delete_shape(%Request{handle: nil} = request) do
    request
    |> Response.error("Shape not found", status: 404)
    |> Response.final()
  end

  @spec delete_shape(Plug.Conn.t()) :: Plug.Conn.t()
  def delete_shape(%Plug.Conn{} = conn, %Request{} = request) do
    response = delete_shape(request)
    Response.send(conn, response)
  end

  @spec options(Plug.Conn.t()) :: Plug.Conn.t()
  def options(%Plug.Conn{} = conn) do
    Api.Options.call(conn)
  end

  defp seek(%Request{params: %{offset: :now}} = request, processed_lsn) do
    # For "now" offset, return immediately with up-to-date message
    # and the last_offset from the shape
    request
    |> determine_global_last_seen_lsn(processed_lsn)
    |> use_last_offset_as_chunk_end()
    |> set_response_offset_for_now()
  end

  defp seek(%Request{} = request, processed_lsn) do
    request
    |> listen_for_new_changes()
    |> determine_global_last_seen_lsn(processed_lsn)
    |> determine_log_chunk_offset()
    |> determine_up_to_date()
  end

  defp set_response_offset_for_now(%Request{} = request) do
    Request.update_response(request, &%{&1 | up_to_date: true, offset: request.last_offset})
  end

  # Recorded as `load_shape_info.*` attributes on the enclosing span rather
  # than as a child span: this code is strictly 1:1 with the root request span,
  # so a separate span only added event volume, not information.
  defp do_load_shape_info(%Request{} = request) do
    OpenTelemetry.with_flattened_span("load_shape_info", fn ->
      request
      |> get_or_create_shape_handle()
      |> handle_shape_info(request)
    end)
  end

  # In read-only mode, resolve existing shapes only — no creation.
  # When handle is nil (new client), resolve_shape_handle falls through to
  # fetch_handle_by_shape via the validate_shape_handle(nil) -> :error path.
  # Pass read_only to get fresh offsets from disk rather than stale ETS cache.
  defp get_or_create_shape_handle(%Request{read_only?: true} = request) do
    %{
      params: %{handle: handle, shape_definition: shape, validated_shape_digest: digest},
      api: %{stack_id: stack_id}
    } = request

    Shapes.resolve_shape_handle(stack_id, handle, shape, read_only?: true, shape_digest: digest)
  end

  # No handle is provided so we can get the existing one for this shape
  # or create a new shape if it does not yet exist
  defp get_or_create_shape_handle(%Request{params: %{handle: nil}} = request) do
    %{params: %{shape_definition: shape}, api: %{stack_id: stack_id}} = request
    Shapes.get_or_create_shape_handle(stack_id, shape)
  end

  # A shape handle is provided so we need to return the shape that matches the
  # shape handle and the shape definition
  defp get_or_create_shape_handle(%Request{} = request) do
    %{
      params: %{handle: handle, shape_definition: shape, validated_shape_digest: digest},
      api: %{stack_id: stack_id}
    } = request

    Shapes.resolve_shape_handle(stack_id, handle, shape, shape_digest: digest)
  end

  defp handle_shape_info(
         nil,
         %Request{read_only?: true, api: api, params: %{existing_shape_only?: true}} = request
       ) do
    with {:ok, _} <- hold_until_stack_ready(api, require: :active) do
      request = %{request | read_only?: false}
      handle_shape_info(get_or_create_shape_handle(request), request)
    end
  end

  defp handle_shape_info(nil, %Request{params: %{existing_shape_only?: true}} = request) do
    error = Api.Error.must_refetch()
    {:error, Response.error(request, error.message, status: error.status)}
  end

  defp handle_shape_info(nil, %Request{read_only?: true, api: api} = request) do
    # Shape doesn't exist — creation requires active mode.
    # Wait for active; resolves quickly during startup, times out during rolling deploy.
    with {:ok, _} <- hold_until_stack_ready(api, require: :active) do
      handle_shape_info(nil, %{request | read_only?: false})
    end
  end

  defp handle_shape_info(nil, %Request{} = request) do
    %{params: %{shape_definition: shape}, api: %{stack_id: stack_id}} = request
    # There is no shape that matches the shape definition (because shape info is `nil`).
    # Hence, create a new shape for this shape definition
    # and return a 409 with a redirect to the newly created shape.
    # (will be done by the recursive `handle_shape_info` call)
    stack_id
    |> Shapes.get_or_create_shape_handle(shape)
    |> handle_shape_info(request)
  end

  defp handle_shape_info({:error, _reason}, %Request{} = request) do
    {:error,
     Response.error(request, "Failed to create shape, please retry",
       status: 503,
       retry_after: 1
     )}
  end

  # Handle "now" offset - it's never out of bounds
  defp handle_shape_info(
         {active_shape_handle, last_offset},
         %Request{params: %{offset: :now, handle: shape_handle}} = request
       )
       when is_nil(shape_handle) or shape_handle == active_shape_handle do
    # We found a shape that matches the shape definition
    {:ok,
     Request.update_response(
       %{request | handle: active_shape_handle, last_offset: last_offset},
       &%{&1 | handle: active_shape_handle}
     )}
  end

  defp handle_shape_info(
         {active_shape_handle, last_offset},
         %Request{params: %{handle: shape_handle}} = request
       )
       when is_nil(shape_handle) or shape_handle == active_shape_handle do
    # We found a shape that matches the shape definition
    # and the shape has the same ID as the shape handle provided by the user
    {:ok,
     Request.update_response(
       %{request | handle: active_shape_handle, last_offset: last_offset},
       &%{&1 | handle: active_shape_handle}
     )}
  end

  defp handle_shape_info({active_shape_handle, _}, %Request{} = request) do
    # Either the requested shape handle exists or does not exist.
    # If it exists there is a mismatch between the shape definition and the shape handle
    # (otherwise we would have matched the previous function clause).
    # The mismatch may occur because the shape definition has changed,
    # which happens frequently when working with dependent shapes
    # where a shape's WHERE clause is constructed based on the values of another shape
    # (e.g. to load all children pointed at by a FK in a parent table).

    # If the shape handle does not exist, it may have never existed or it may have been deleted.
    # In either case we return a 409 with a location redirect for clients to
    # re-request the shape from scratch with the new shape id which acts as a consistent cache buster
    # e.g. GET /v1/shape?table={root_table}&handle={new_shape_handle}&offset=-1

    # TODO: discuss returning a 307 redirect rather than a 409, the client
    # will have to detect this and throw out old data
    error = Api.Error.must_refetch()

    {:error,
     Response.error(request, error.message,
       handle: active_shape_handle,
       status: error.status
     )}
  end

  defp hold_until_stack_ready(%Api{} = api, opts \\ []) do
    stack_id = stack_id(api)
    level = Keyword.get(opts, :require, :read_only)
    wait_opts = Keyword.put_new(opts, :timeout, api.stack_ready_timeout)

    case Electric.StatusMonitor.wait_until(stack_id, level, wait_opts) do
      {:ok, _mode} = ok ->
        ok

      :conn_sleeping ->
        Electric.Connection.Restarter.restore_connection_subsystem(stack_id)
        hold_until_stack_ready(api, Keyword.put(opts, :block_on_conn_sleeping, true))

      {:error, message} ->
        Logger.warning("Stack not ready after #{wait_opts[:timeout]}ms. Reason: #{message}")
        {:error, Response.error(api, message, status: 503, retry_after: 5)}
    end
  end

  defp listen_for_new_changes(%Request{params: %{live: false}} = request) do
    request
  end

  defp listen_for_new_changes(%Request{params: %{live: true}} = request) do
    %{
      last_offset: last_offset,
      handle: handle,
      params: %{offset: offset},
      api: %{stack_id: stack_id}
    } = request

    # Only start listening when we know there is a possibility that nothing is going to be returned
    # There is an edge case in that the snapshot is served in chunks but `last_offset` is not updated
    # by that process. In that case, we'll start listening for changes but not receive any updates.
    if LogOffset.compare(offset, last_offset) != :lt or
         last_offset == LogOffset.last_before_real_offsets() do
      ref = Electric.StackSupervisor.subscribe_to_shape_events(stack_id, handle)
      Logger.debug("Client #{inspect(self())} is registered for changes to #{handle}")

      %{request | new_changes_pid: self(), new_changes_ref: ref}
    else
      request
    end
  end

  # Ensure the request process is subscribed to shape events. This is needed
  # for the out-of-bounds handler which calls handle_live_request() regardless
  # of the `live` param, and for a live request whose offset was behind the log
  # but which read nothing from it. Without a subscription, the process would never
  # receive :new_changes from the consumer and would be stuck until the timeout.
  defp ensure_subscribed(%Request{new_changes_ref: ref} = request) when not is_nil(ref) do
    request
  end

  defp ensure_subscribed(%Request{} = request) do
    %{handle: handle, api: %{stack_id: stack_id}} = request
    ref = Electric.StackSupervisor.subscribe_to_shape_events(stack_id, handle)
    Logger.debug("Client #{inspect(self())} is registered for changes to #{handle}")
    %{request | new_changes_pid: self(), new_changes_ref: ref}
  end

  defp determine_global_last_seen_lsn(%Request{} = request) do
    determine_global_last_seen_lsn(request, processed_lsn(request))
  end

  defp determine_global_last_seen_lsn(%Request{} = request, processed_lsn) do
    %{api: %{stack_id: stack_id}, handle: handle, last_offset: last_offset} = request
    lsn = global_last_seen_lsn(stack_id, handle, processed_lsn, last_offset)
    %{request | global_last_seen_lsn: lsn}
  end

  @doc """
  The LSN up to which a shape's log holds every transaction: the processed LSN, or the end of the
  log when that LSN is unknown or the shape's consumer exited and may have missed transactions.

  The caller reads `processed_lsn` first: a consumer exits before the tracker passes what it missed.
  """
  @spec global_last_seen_lsn(
          Electric.stack_id(),
          Electric.shape_handle(),
          non_neg_integer() | nil,
          LogOffset.t()
        ) :: non_neg_integer()
  def global_last_seen_lsn(stack_id, handle, processed_lsn, %LogOffset{} = last_offset) do
    if is_nil(processed_lsn) or Shapes.ConsumerRegistry.exited?(stack_id, handle),
      do: last_offset.tx_offset,
      else: processed_lsn
  end

  # The last processed LSN, or nil when the shape's log may end before it. The collector moves it
  # once the consumers have the transaction, so a request reads it before the end of the log: read
  # after, it can name a transaction that the log it serves does not have.
  defp processed_lsn(%Request{} = request) do
    lsn = Electric.LsnTracker.get_last_processed_lsn(request.api.stack_id)

    # The slot can seed the tracker after a read-only request has been admitted.
    # Check journal state after reading the tracker: the slot sets it before seeding.
    if is_nil(lsn) or tracker_ahead_of_log?(request),
      do: nil,
      else: Electric.Postgres.Lsn.to_integer(lsn)
  end

  # Until the replay is done, the seeded tracker is past journaled rows the shape may not have
  # yet, also for a request admitted read-only that now reads from the writer. The disk alone may
  # lack at any time what this node's writer took and has not synced.
  defp tracker_ahead_of_log?(%Request{} = request) do
    request.read_only? or Electric.StatusMonitor.journal_replay(request.api.stack_id) == :pending
  end

  # If the requested offset is out of bounds, we are beyond the end of any chunk
  defp determine_log_chunk_offset(%Request{} = request) when is_out_of_bounds(request) do
    Request.update_response(
      %{request | chunk_end_offset: request.last_offset},
      &%{&1 | offset: request.last_offset}
    )
  end

  # If chunk offsets are available, use those instead of the latest available
  # offset to optimize for cache hits and response sizes
  defp determine_log_chunk_offset(%Request{} = request) do
    %{handle: handle, last_offset: last_offset, params: %{offset: offset}, api: api} =
      request

    chunk_end_offset =
      Shapes.get_chunk_end_log_offset(api.stack_id, handle, offset,
        read_only?: request.read_only?
      ) ||
        last_offset

    chunk_end_offset = LogOffset.min(chunk_end_offset, last_offset)

    Request.update_response(
      %{request | chunk_end_offset: chunk_end_offset},
      &%{&1 | offset: chunk_end_offset}
    )
  end

  # For "now" requests, use the last_offset directly as the chunk_end_offset
  defp use_last_offset_as_chunk_end(%Request{} = request) do
    %{request | chunk_end_offset: request.last_offset}
  end

  defp determine_up_to_date(%Request{} = request) do
    %{
      last_offset: last_offset,
      chunk_end_offset: chunk_end_offset,
      params: %{offset: offset}
    } = request

    latest_seen_offset = LogOffset.max(last_offset, offset)

    # The log can't be up to date if the last seen offset, whether by
    # us or the client, is not the actual end.
    # Also if client is requesting the start of the log, we don't set `up-to-date`
    # here either as we want to set a long max-age on the cache-control.
    if LogOffset.compare(chunk_end_offset, latest_seen_offset) == :lt ||
         offset == @before_all_offset do
      Request.update_response(request, &%{&1 | up_to_date: false})
    else
      Request.update_response(request, &%{&1 | up_to_date: true})
    end
  end

  def serve_shape_response(%Request{} = request) do
    if request.params.subset do
      serve_subset_response(request)
    else
      serve_shape_log(request)
    end
  end

  def serve_shape_response(%Plug.Conn{} = conn, %Request{} = request) do
    response =
      case if_not_modified(conn, request) do
        {:halt, response} ->
          Response.finalize_for_request(response, request)

        {:cont, request} ->
          serve_shape_response(%{request | client_socket: http1_client_socket(conn)})
      end

    conn
    |> Plug.Conn.assign(:response, response)
    |> Response.send(response)
  end

  def serve_subset_response(%Request{} = request) do
    if request.params.live_sse do
      Response.error(
        request,
        "Subset snapshots are a stable view of data, so SSE is not applicable"
      )
    end

    with_span(request, "shape_get.plug.serve_subset_response", fn ->
      do_serve_subset_response(request)
    end)
  end

  defp do_serve_subset_response(%Request{} = request) do
    %{
      response: response,
      params: %{subset: subset},
      handle: handle
    } = request

    with {:ok, shape_definition} <- subset_shape_definition(request),
         {:ok, {metadata, data_stream}} <-
           Shapes.query_subset(handle, shape_definition, subset, request.api) do
      %{
        response
        | chunked: true,
          body: encode(request.api, :subset, {metadata, data_stream}),
          response_type: :subset
      }
      |> Response.final()
    else
      :error ->
        error = Api.Error.must_refetch()
        Response.error(request, error.message, status: error.status)

      {:error, {key, message}} when is_atom(key) ->
        Response.invalid_request(request, errors: %{subset: %{key => message}})

      {:error, reason} ->
        Response.error(request, inspect(reason), status: 500)
    end
  end

  defp subset_shape_definition(%Request{
         params: %{shape_definition: %{shape_dependencies: []} = shape}
       }),
       do: {:ok, shape}

  # Subquery tags use the encoding of the resolved handle's log.
  defp subset_shape_definition(%Request{
         params: %{shape_definition: shape},
         handle: handle,
         api: %{stack_id: stack_id}
       }) do
    with {:ok, stored_shape} <- Shapes.fetch_shape_by_handle(stack_id, handle) do
      encoding = Shapes.Shape.composite_tag_encoding(stored_shape)
      {:ok, %{shape | composite_tag_encoding: encoding}}
    end
  end

  @doc """
  Return shape log data.
  """
  @spec serve_shape_log(Request.t()) :: Response.t()
  def serve_shape_log(%Request{} = request) do
    validate_serve_usage!(request)

    # Recorded as `serve_shape_log.*` attributes on the enclosing span rather
    # than as a child span — see do_load_shape_info/1.
    OpenTelemetry.with_flattened_span("serve_shape_log", fn ->
      request
      |> do_serve_shape_log()
      |> Response.finalize_for_request(request)
    end)
  end

  def serve_shape_log(%Plug.Conn{} = conn, %Request{} = request) do
    response =
      case if_not_modified(conn, request) do
        {:halt, response} ->
          Response.finalize_for_request(response, request)

        {:cont, request} ->
          serve_shape_log(%{request | client_socket: http1_client_socket(conn)})
      end

    conn
    |> Plug.Conn.assign(:response, response)
    |> Response.send(response)
  end

  # A snapshot page's etag can stay unchanged while the log advances. Read the
  # head from this request's handle lookup, before any subsequent writes.
  def if_not_modified(
        %Plug.Conn{method: method} = conn,
        %Request{
          params: %{offset: @before_all_offset, subset: nil, live: false},
          last_offset: %LogOffset{} = head,
          read_only?: false
        } = request
      )
      when method in ["GET", "POST"] do
    if Plug.Conn.get_req_header(conn, "electric-request-log-head") == ["true"] do
      {:cont, Request.update_response(request, &%{&1 | log_head: head})}
    else
      check_etag(conn, request)
    end
  end

  def if_not_modified(conn, request), do: check_etag(conn, request)

  defp http1_client_socket(%Plug.Conn{
         adapter:
           {Bandit.Adapter,
            %Bandit.Adapter{
              transport: %Bandit.HTTP1.Socket{
                socket: %ThousandIsland.Socket{
                  socket: socket,
                  transport_module: ThousandIsland.Transports.TCP
                }
              }
            }}
       })
       when is_port(socket) do
    if Port.info(socket, :connected) == {:connected, self()}, do: socket
  end

  defp http1_client_socket(%Plug.Conn{}), do: nil

  defp check_etag(conn, request) do
    etag = Response.etag(request.response, quote: false)

    if conn.assigns[:body_shape_request?] != true and is_nil(request.params.subset) and
         etag in if_none_match(conn) do
      %{response: response} =
        Request.update_response(
          request,
          &%{&1 | status: 304, body: []}
        )

      {:halt, response}
    else
      {:cont, request}
    end
  end

  defp if_none_match(%Plug.Conn{} = conn) do
    Plug.Conn.get_req_header(conn, "if-none-match")
    |> Enum.flat_map(&String.split(&1, ","))
    |> Enum.map(&String.trim/1)
    |> Enum.map(&String.trim(&1, <<?">>))
  end

  defp validate_serve_usage!(request) do
    case {request.new_changes_pid, self()} do
      {nil, _} ->
        :ok

      {pid, pid} when is_pid(pid) ->
        :ok

      {_, _} ->
        raise RuntimeError,
          message:
            "Request.serve/1 must be called from the same process that called Request.validate/2"
    end
  end

  defp do_serve_shape_log(%Request{params: %{offset: :now}} = request) do
    # For "now" offset, return an immediate up-to-date response with no log data
    %{response: %Response{} = response, global_last_seen_lsn: global_last_seen_lsn} = request

    %{
      response
      | status: 200,
        no_changes: true,
        body: encode_log(request, [up_to_date_ctl(request, global_last_seen_lsn)]),
        finalized?: true
    }
  end

  defp do_serve_shape_log(%Request{} = request)
       when is_out_of_bounds(request) do
    # treat out of bounds requests like live requests with a
    # shorter timeout before failing them, as if the client happened
    # to be slightly ahead because of a restart or handover the
    # offset they have seen should show up shortly, otherwise we
    # assume it is an actually invalid out of bounds request
    request = ensure_subscribed(request)
    %{new_changes_ref: ref} = request

    Process.send_after(
      self(),
      {ref, :out_of_bounds_timeout},
      div(request.api.long_poll_timeout, 2)
    )

    request
    |> handle_live_request()
    |> Response.ensure_cleanup(request)
  end

  defp do_serve_shape_log(%Request{} = request) do
    %{
      handle: shape_handle,
      chunk_end_offset: chunk_end_offset,
      global_last_seen_lsn: global_last_seen_lsn,
      params: %{offset: offset, live: live?, live_sse: in_sse?},
      api: %{stack_id: stack_id},
      response: response
    } = request

    case Shapes.get_merged_log_stream(stack_id, shape_handle,
           since: offset,
           up_to: chunk_end_offset,
           live_sse: in_sse?,
           read_only?: request.read_only?,
           join_rows?: joins_rows?(request),
           snapshot_status: request.snapshot_status
         ) do
      {:ok, log} ->
        case peek_live_log(log, live?) do
          :empty ->
            request = ensure_subscribed(request)

            request
            |> handle_live_request()
            |> Response.ensure_cleanup(request)

          {:ok, log} ->
            up_to_date_lsn =
              if live? do
                # In live mode, if we've gotten an actual update and are here and not in `no_change_response`,
                # then for this shape and this request we trust the locally last seen LSN.
                chunk_end_offset.tx_offset
              else
                # In non-live mode, we're reading from disk. We trust the global max because it's updated
                # after all disk writes. We take the max because we might be reading from disk before a global update.
                max(global_last_seen_lsn, chunk_end_offset.tx_offset)
              end

            request = cover_chunk_end(request)
            log_stream = Stream.concat(log, maybe_up_to_date(request, up_to_date_lsn))

            %{response | chunked: true, body: encode_log(request, log_stream)}
        end

      {:error, %Api.Error{} = error} ->
        Response.error(request, error.message, status: error.status)

      {:error, :unknown} ->
        # the shape has been deleted between the request validation and the attempt
        # to return the log stream
        error = Api.Error.must_refetch()
        Response.error(request, error.message, status: error.status)

      {:error, %SnapshotError{type: :schema_changed}} ->
        error = Api.Error.must_refetch()

        Logger.warning("Schema changed while creating snapshot for shape",
          shape_handle: shape_handle
        )

        Response.error(request, error.message, status: error.status)

      {:error, %SnapshotError{} = error} ->
        detail = if RequestValues.enabled?(), do: error.type, else: error.message

        Logger.warning("Failed to create snapshot for shape: #{detail}",
          shape_handle: shape_handle
        )

        if error.type == :unknown &&
             DbConnectionError.from_error(error.original_error).type == :unknown do
          Logger.error(
            "Unknown error while creating snapshot: #{RequestValues.inspect_error(error.original_error)}"
          )

          message = "Unexpected error while creating snapshot: " <> error.message
          Response.error(request, message, status: 500)
        else
          Response.error(request, error.message, status: 503, known_error: true, retry_after: 10)
        end

      {:error, error} ->
        # Errors will be logged further up the stack
        message =
          case error do
            msg when is_binary(msg) ->
              msg

            %{__exception__: true} ->
              Exception.format(:error, error, [])

            term ->
              inspect(term)
          end

        Response.error(
          request,
          "Unable to retrieve shape log: #{message}",
          status: 500
        )
    end
  end

  defp peek_live_log(log, false), do: {:ok, log}

  defp peek_live_log(log, true) do
    case StreamSplit.take_and_drop(log, 1) do
      {[], _rest} -> :empty
      {head, rest} -> {:ok, Stream.concat(head, rest)}
    end
  end

  defp handle_live_request(%Request{params: %{live_sse: true}} = request) do
    request
    |> update_attrs(%{ot_is_immediate_response: false})
    |> notify_changes_since_request_start()
    |> stream_sse_events()
  end

  defp handle_live_request(%Request{params: %{wait_for_lsn: nil}} = request) do
    request
    |> update_attrs(%{ot_is_immediate_response: false})
    |> notify_changes_since_request_start()
    |> hold_until_change()
  end

  defp handle_live_request(%Request{} = request) do
    request
    |> update_attrs(%{ot_is_immediate_response: false})
    |> notify_changes_since_request_start()
    |> hold_until_change_or_covered()
  end

  # Between loading the shape info and registering as a listener for new changes,
  # there is a short time period where information might be lost, so we  do an
  # explicit check if anything has changed.
  defp notify_changes_since_request_start(%Request{} = request) do
    %{
      new_changes_ref: ref,
      last_offset: last_offset,
      handle: shape_handle,
      params: %{shape_definition: shape_def, validated_shape_digest: digest},
      api: %{stack_id: stack_id}
    } = request

    Logger.debug(
      "Client #{inspect(self())} is checking for any changes to #{shape_handle} since start of request"
    )

    case Shapes.resolve_shape_handle(stack_id, shape_handle, shape_def,
           read_only?: request.read_only?,
           shape_digest: digest
         ) do
      {^shape_handle, ^last_offset} ->
        # no-op, shape is still present and unchanged
        nil

      {^shape_handle, latest_log_offset} when is_log_offset_lt(last_offset, latest_log_offset) ->
        send(self(), {ref, :new_changes, latest_log_offset})

      {^shape_handle, _latest_log_offset} ->
        # Fix for issue #3760: Handle offset regression during shape invalidation.
        #
        # This case handles a race condition where:
        # 1. Shape invalidation spawns an async cleanup task
        # 2. Between consumer termination and async cleanup completion, the writer
        #    ETS gets deleted while ShapeStatus retains the shape entry
        # 3. A pending API request queries the shape
        # 4. Validation succeeds (shape exists in ShapeStatus), but metadata reading
        #    fails, causing resolve_shape_handle to return LogOffset.last_before_real_offsets()
        # 5. This offset is less than the client's stored offset (offset regression)
        #
        # When the offset goes backwards, the shape has effectively been invalidated
        # and the client should refetch from the beginning.
        send(self(), {ref, :shape_rotation})

      {other_shape_handle, _} when other_shape_handle != shape_handle ->
        send(self(), {ref, :shape_rotation, other_shape_handle})

      nil ->
        send(self(), {ref, :shape_rotation})
    end

    request
  end

  defp hold_until_change(%Request{} = request) do
    request = set_long_poll_deadline(request)
    %{new_changes_ref: ref, handle: shape_handle, client_socket: client_socket} = request

    Logger.debug("Client #{inspect(self())} is waiting for changes to #{shape_handle}")

    ref
    |> wait_for_live_change(client_socket, remaining_long_poll(request))
    |> handle_live_change_result(request)
  end

  # A request has one deadline: a wake that turns out to bring the client nothing, such as one for
  # the offset it already holds, parks it again for what is left of the timeout, not for a new one.
  defp set_long_poll_deadline(%Request{long_poll_deadline: nil} = request) do
    deadline = System.monotonic_time(:millisecond) + request.api.long_poll_timeout
    %{request | long_poll_deadline: deadline}
  end

  defp set_long_poll_deadline(%Request{} = request), do: request

  defp remaining_long_poll(%Request{long_poll_deadline: deadline}) do
    max(deadline - System.monotonic_time(:millisecond), 0)
  end

  # A request with `wait_for_lsn` also ends without a change once every transaction at or below
  # that LSN is covered. Each broadcast position that covers it wakes it to check again.
  defp hold_until_change_or_covered(%Request{} = request) do
    %{api: %{stack_id: stack_id}} = request = set_long_poll_deadline(request)
    target = {:wait_for_lsn, request.params.wait_for_lsn}

    case Electric.LsnTracker.subscribe_to_global_lsn_updates(stack_id, target) do
      {:ok, _} ->
        try do
          request |> covered_without_change() |> await_covered(request)
        after
          Electric.LsnTracker.unsubscribe_from_global_lsn_updates(stack_id)
          flush_global_lsn_updates()
        end

      {:error, _reason} ->
        hold_until_change(request)
    end
  end

  defp await_covered({:covered, covered_lsn}, request) do
    request
    |> update_attrs(%{ot_is_covered_response: true})
    |> Map.put(:covered_lsn, covered_lsn)
    |> no_change_response()
  end

  defp await_covered(:waiting, request) do
    %{new_changes_ref: ref, client_socket: client_socket} = request

    case wait_for_live_change(ref, client_socket, remaining_long_poll(request), true) do
      :covered_lsn_advanced ->
        request |> covered_without_change() |> await_covered(request)

      result ->
        handle_live_change_result(result, request)
    end
  end

  # A client ahead of this instance's log waits for it as any out-of-bounds request does: the
  # no-change answer would carry this log's lower offset. A moved offset is posted to this process
  # as a change, read from the writer as a request starting now would, and served by the usual
  # path.
  defp covered_without_change(%Request{} = request) do
    {covered_lsn, replay_generation} = covered_lsn(request.api.stack_id)

    cond do
      covered_lsn < request.params.wait_for_lsn ->
        :waiting

      is_out_of_bounds(request) ->
        :waiting

      true ->
        case vouch(request, replay_generation) do
          :vouched ->
            {:covered, covered_lsn}

          :moved ->
            notify_changes_since_request_start(%{request | read_only?: false})
            :waiting

          :unvouched ->
            :waiting
        end
    end
  end

  defp flush_global_lsn_updates do
    receive do
      {:global_last_seen_lsn, _lsn} -> flush_global_lsn_updates()
    after
      0 -> :ok
    end
  end

  defp wait_for_live_change(ref, client_socket, long_poll_timeout, covered_updates? \\ false) do
    # Bandit reuses handler processes across requests. Entering this narrow helper before
    # collecting keeps the parked receive from retaining the larger request-handling frame.
    :erlang.garbage_collect()
    watch_client_close(client_socket)

    result = receive_live_change(ref, client_socket, long_poll_timeout, covered_updates?)

    unwatch_client_close(client_socket, result)
    result
  end

  defp watch_client_close(nil), do: :ok
  defp watch_client_close(socket), do: :inet.setopts(socket, active: :once, exit_on_close: false)

  defp unwatch_client_close(nil, _result), do: :ok
  defp unwatch_client_close(_socket, :client_disconnect), do: :ok

  defp unwatch_client_close(socket, _result) do
    _ = :inet.setopts(socket, active: false, exit_on_close: true)

    receive do
      {:tcp, ^socket, data} -> :gen_tcp.unrecv(socket, data)
    after
      0 -> :ok
    end
  end

  defp receive_live_change(ref, client_socket, long_poll_timeout, covered_updates?) do
    receive do
      {^ref, :new_changes, latest_log_offset} ->
        {:new_changes, latest_log_offset}

      {:global_last_seen_lsn, _lsn} when covered_updates? ->
        :covered_lsn_advanced

      {^ref, :shape_rotation, new_handle} ->
        {:shape_rotation, new_handle}

      {^ref, :shape_rotation} ->
        :shape_rotation

      {^ref, :out_of_bounds_timeout} ->
        :out_of_bounds_timeout

      # Bandit's HTTP/2 connection process forwards a client's RST_STREAM to this handler
      # process as a plain message (Bandit-private format).
      #
      # Matching it here lets us abandon the long poll the moment the client cancels the
      # request, instead of discovering the reset only when the response send fails after
      # the full long-poll timeout.
      #
      # On HTTP/1 the handler owns the client's socket, armed by watch_client_close/1 for
      # the length of the wait: a client closing the connection arrives as :tcp_closed. With
      # exit_on_close off the 499 can still be written, and the close is put back, as the
      # shutdown below is, for the handler's loop to close the connection after it.
      {:bandit, {:rst_stream, _error_code}} ->
        :client_disconnect

      {:tcp_closed, ^client_socket} = closed ->
        send(self(), closed)
        :client_disconnect

      {:tcp_error, ^client_socket, _reason} = error ->
        send(self(), error)
        :client_disconnect

      # The server is stopping this connection. Its handler process traps exits, so the
      # supervisor's shutdown arrives here as a message and would otherwise wait out the long
      # poll. ThousandIsland stops its acceptors one after another, each waiting for its
      # connections, so on a busy server those waits add up to minutes. Answer now and put the
      # signal back for the handler's loop, which closes the connection. A stopping stack's
      # registry, linked to this process while it is subscribed, sends the same signal; the
      # stack is going away then too, and the loop ignores exits from processes other than its
      # parent.
      {:EXIT, _from, :shutdown} = shutdown ->
        send(self(), shutdown)
        :shutdown
    after
      long_poll_timeout ->
        :long_poll_timeout
    end
  end

  defp handle_live_change_result({:new_changes, latest_log_offset}, request) do
    # Stream new log since currently "held" offset.
    #
    # A request that parked while the stack was read-only reads the disk alone, where only synced
    # bytes count. Once the stack is no longer read-only, this node's consumers write the shape:
    # read through the writer, as a request starting now would. On the disk alone it would miss
    # the changes the writer still buffers, park again, and the check on parking would take the
    # disk's older offset for a regression and answer 409 must-refetch. See read_disk_only?/1.
    #
    # The change's own position stands for the last processed LSN, which can already be past a
    # later change that this process has not been told of.
    %{request | last_offset: latest_log_offset, read_only?: read_disk_only?(request)}
    |> determine_global_last_seen_lsn(latest_log_offset.tx_offset)
    |> determine_log_chunk_offset()
    |> determine_up_to_date()
    |> do_serve_shape_log()
  end

  # A client ahead of this instance's log (see do_serve_shape_log/1 for out-of-bounds requests)
  # must not get the timeout's answer: it carries this log's lower offset, which the client
  # would adopt, then apply again rows it already has. It retries later from its own offset.
  defp handle_live_change_result(:shutdown, request) when is_out_of_bounds(request) do
    Response.error(request, "The server is shutting down", status: 503, retry_after: 5)
  end

  # Otherwise answer as at the timeout: the client is at this log's tip.
  defp handle_live_change_result(:shutdown, request) do
    handle_live_change_result(:long_poll_timeout, request)
  end

  defp handle_live_change_result(:client_disconnect, request) do
    request
    |> update_attrs(%{ot_is_client_disconnected: true})
    |> Response.client_disconnect()
  end

  defp handle_live_change_result({:shape_rotation, new_handle}, request) do
    error = Api.Error.must_refetch()

    Response.error(request, error.message,
      handle: new_handle,
      status: error.status
    )
  end

  defp handle_live_change_result(:shape_rotation, request) do
    error = Api.Error.must_refetch()
    Response.error(request, error.message, status: error.status)
  end

  defp handle_live_change_result(:out_of_bounds_timeout, request) do
    %{handle: shape_handle} = request

    Logger.debug(fn ->
      "Client #{inspect(self())} timed out waiting for " <>
        "changes to #{shape_handle} (out-of-bounds check)"
    end)

    case check_for_disk_updates(request) do
      {:updated, new_offset} ->
        # As for new changes: the disk's own position, which the last processed LSN can be past.
        %{request | last_offset: new_offset}
        |> determine_global_last_seen_lsn(new_offset.tx_offset)
        |> determine_log_chunk_offset()
        |> determine_up_to_date()
        |> do_serve_shape_log()

      _ ->
        if Electric.StatusMonitor.status(request.api.stack_id).shape == :read_only or
             read_disk_only?(request) do
          # Read-only, this node sees only the bytes synced to disk, and a client can be ahead
          # of them: after a stop that killed the writer, by what it had not synced yet. Once
          # the stack is active, the replay writes those transactions again at the same offsets,
          # so ask the client to come back then, at the same offset, rather than refetch.
          Response.error(request, "The shape log is not fully restored yet",
            handle: shape_handle,
            status: 503,
            retry_after: 5
          )
        else
          # The client holds an offset this shape's log does not reach and waiting did not close
          # the gap, so it is asking for a position that no longer exists here. A 4xx other than
          # 409 ends the stream: the client treats it as unactionable, does not back off, and
          # re-presents the same offset on every restart. Refetching is the only way out of that
          # state, so say so. The handle is still valid -- only the offset is not.
          error = Api.Error.must_refetch()

          Response.error(request, error.message, handle: shape_handle, status: error.status)
        end
    end
  end

  defp handle_live_change_result(:long_poll_timeout, request) do
    %{api: api} = request
    request = update_attrs(request, %{ot_is_long_poll_timeout: true})
    status = Electric.StatusMonitor.status(api.stack_id)

    cond do
      request.read_only? or status.shape == :read_only ->
        # Align the request flag with the current runtime status so that
        # downstream functions (determine_log_chunk_offset, get_merged_log_stream,
        # etc.) use the correct read-only strategy.
        request = %{request | read_only?: true}

        # No consumer is running (or it stopped), so check if the
        # active instance has flushed new data to disk.
        case check_for_disk_updates(request) do
          {:updated, new_offset} ->
            %{request | last_offset: new_offset}
            |> determine_global_last_seen_lsn()
            |> determine_log_chunk_offset()
            |> determine_up_to_date()
            |> do_serve_shape_log()

          _ ->
            request
            |> determine_global_last_seen_lsn()
            |> no_change_response()
        end

      status.shape == :up ->
        request
        |> determine_global_last_seen_lsn()
        |> no_change_response()

      true ->
        message = Electric.StatusMonitor.timeout_message(api.stack_id)
        Response.error(request, message, status: 503, retry_after: 10)
    end
  end

  # A live request that started read-only keeps to the disk until this node writes the shape:
  # until then another instance may write it, or this one is restoring, and a read-only storage
  # handle leaves to the writer a shape whose files the read finds damaged. This node writes the
  # shape once the stack reports up, and before that once the shape's consumer runs here, which
  # only an instance holding the replication lock starts: the consumer can write a change and
  # announce it before the status monitor hears that the log collector is ready, and the disk
  # does not have that change yet. A status monitor that restarts reports the stack starting.
  defp read_disk_only?(%Request{read_only?: true} = request) do
    %{api: %{stack_id: stack_id}, handle: shape_handle} = request

    Electric.StatusMonitor.status(stack_id).shape != :up and
      is_nil(Shapes.ConsumerRegistry.whereis(stack_id, shape_handle))
  end

  defp read_disk_only?(%Request{}), do: false

  # Check if the latest offset on disk has advanced beyond what the request
  # last saw. This is useful in read-only mode where no consumer process is
  # running to send :new_changes messages — the active instance may have
  # flushed new data to the shared filesystem.
  defp check_for_disk_updates(%Request{} = request) do
    %{
      handle: shape_handle,
      last_offset: last_offset,
      params: %{shape_definition: shape_def, offset: requested_offset},
      api: %{stack_id: stack_id}
    } = request

    case Shapes.resolve_shape_handle(stack_id, shape_handle, shape_def, read_only?: true) do
      {^shape_handle, latest_offset}
      when is_log_offset_lt(last_offset, latest_offset) and
             not is_log_offset_lt(latest_offset, requested_offset) ->
        {:updated, latest_offset}

      _ ->
        :no_change
    end
  end

  defp stream_sse_events(%Request{} = request) do
    %{
      new_changes_ref: ref,
      handle: shape_handle,
      api: %{keepalive_interval: keepalive_interval, sse_timeout: sse_timeout},
      params: %{offset: since_offset}
    } = request

    Logger.debug(
      "Client #{inspect(self())} is streaming SSE for changes to #{shape_handle} since #{inspect(since_offset)}"
    )

    # Set up timer for SSE comment as keep-alive
    keepalive_ref = Process.send_after(self(), {:sse_keepalive, ref}, keepalive_interval)

    # Set up timer for SSE timeout
    timeout_ref = Process.send_after(self(), {:sse_timeout, ref}, sse_timeout)

    # Stream changes as SSE events for the duration of the timer.
    sse_event_stream =
      Stream.resource(
        fn ->
          %SseState{
            mode: :receive,
            request: request,
            stream: nil,
            since_offset: since_offset,
            last_message_time: System.monotonic_time(:millisecond),
            keepalive_ref: keepalive_ref
          }
        end,
        &next_sse_event/1,
        fn %SseState{keepalive_ref: latest_keepalive_ref} ->
          Process.cancel_timer(latest_keepalive_ref)
          Process.cancel_timer(timeout_ref)
        end
      )

    response = %{request.response | chunked: true, body: sse_event_stream}

    %{response | trace_attrs: Map.put(response.trace_attrs, :ot_is_sse_response, true)}
  end

  defp next_sse_event(%SseState{mode: :receive} = state) do
    %{
      last_message_time: last_message_time,
      request: %{
        api: %{keepalive_interval: keepalive_interval},
        new_changes_ref: ref
      },
      since_offset: since_offset
    } = state

    receive do
      # An earlier segment already read up to or past this change.
      {^ref, :new_changes, latest_log_offset}
      when is_log_offset_lte(latest_log_offset, since_offset) ->
        {[], state}

      {^ref, :new_changes, latest_log_offset} ->
        stream_new_changes(state, latest_log_offset)

      {^ref, :shape_rotation} ->
        {[], %{state | mode: :done}}

      {^ref, :shape_rotation, _new_handle} ->
        {[], %{state | mode: :done}}

      {^ref, :out_of_bounds_timeout} ->
        {[], %{state | mode: :done}}

      {:bandit, {:rst_stream, _error_code}} ->
        {[], %{state | mode: :done}}

      {:sse_keepalive, ^ref} ->
        current_time = System.monotonic_time(:millisecond)
        time_since_last_message = current_time - last_message_time

        if time_since_last_message >= keepalive_interval do
          new_keepalive_ref =
            Process.send_after(self(), {:sse_keepalive, ref}, keepalive_interval)

          {[": keep-alive\n\n"],
           %{state | last_message_time: current_time, keepalive_ref: new_keepalive_ref}}
        else
          # Not time to send a keep-alive yet, schedule for the remaining time
          remaining_time = keepalive_interval - time_since_last_message
          new_keepalive_ref = Process.send_after(self(), {:sse_keepalive, ref}, remaining_time)

          {[], %{state | keepalive_ref: new_keepalive_ref}}
        end

      {:sse_timeout, ^ref} ->
        {[], %{state | mode: :done}}

      # As in wait_for_live_change/2: the server is stopping this connection.
      {:EXIT, _from, :shutdown} = shutdown ->
        send(self(), shutdown)
        {[], %{state | mode: :done}}
    end
  end

  defp next_sse_event(%SseState{mode: :emit} = state) do
    %{stream: stream, catch_up_offset: catch_up_offset} = state

    # Encoder.SSE.log/1 batches up to 100 events / 64 KiB into each stream element,
    # so taking one element emits one framed iodata batch.
    case StreamSplit.take_and_drop(stream, 1) do
      {[], _tail} when is_nil(catch_up_offset) ->
        {[], %{state | mode: :receive, stream: nil}}

      {[], _tail} ->
        state = %{state | mode: :receive, stream: nil, catch_up_offset: nil}

        if sse_stop_pending?(state.request.new_changes_ref),
          do: {[], %{state | mode: :done}},
          else: stream_new_changes(state, catch_up_offset)

      {head, tail} ->
        {head, %{state | stream: tail}}
    end
  end

  defp next_sse_event(%SseState{mode: :done} = state), do: {:halt, state}

  # A catch-up goes from one segment to the next without waiting, so a timeout or a shutdown
  # that came meanwhile is looked for between segments, and ends the response as it would
  # while waiting for changes.
  defp sse_stop_pending?(ref) do
    receive do
      {:sse_timeout, ^ref} ->
        true

      {^ref, :shape_rotation} ->
        true

      {^ref, :shape_rotation, _new_handle} ->
        true

      {:bandit, {:rst_stream, _error_code}} ->
        true

      {:EXIT, _from, :shutdown} = shutdown ->
        send(self(), shutdown)
        true
    after
      0 -> false
    end
  end

  defp stream_new_changes(%SseState{} = state, latest_log_offset) do
    %{
      keepalive_ref: keepalive_ref,
      request:
        %{
          api: %{stack_id: stack_id, keepalive_interval: keepalive_interval},
          handle: shape_handle,
          new_changes_ref: ref
        } = request,
      since_offset: since_offset
    } = state

    # As for a long poll's new changes: a stream that started read-only reads the disk alone until
    # this node writes the shape.
    read_only? = read_disk_only?(request)

    # The chunk end and up-to-date are worked out from where this segment
    # starts, not from the request's original offset, which the log may
    # already have passed.
    updated_request =
      %{
        request
        | last_offset: latest_log_offset,
          read_only?: read_only?,
          params: %{request.params | offset: since_offset}
      }
      |> determine_global_last_seen_lsn()
      |> determine_log_chunk_offset()
      |> determine_up_to_date()

    # This is usually but not always the `latest_log_offset`
    # as per `determine_log_chunk_offset/1`.
    end_offset = updated_request.chunk_end_offset

    case Shapes.get_merged_log_stream(
           stack_id,
           shape_handle,
           since: since_offset,
           up_to: end_offset,
           live_sse: true,
           read_only?: read_only?
         ) do
      {:ok, log} ->
        Process.cancel_timer(keepalive_ref)

        control_messages = maybe_up_to_date(updated_request, end_offset.tx_offset)
        message_stream = Stream.concat(log, control_messages)
        encoded_stream = encode_log(updated_request, message_stream)

        current_time = System.monotonic_time(:millisecond)

        new_keepalive_ref =
          Process.send_after(self(), {:sse_keepalive, ref}, keepalive_interval)

        # A segment that stops at a chunk boundary carries no up-to-date, so
        # the rest of the log follows it at once rather than on the next change.
        catch_up_offset =
          if updated_request.response.up_to_date, do: nil, else: latest_log_offset

        {[],
         %{
           state
           | mode: :emit,
             stream: encoded_stream,
             since_offset: end_offset,
             catch_up_offset: catch_up_offset,
             last_message_time: current_time,
             keepalive_ref: new_keepalive_ref
         }}

      {:error, _error} ->
        {[], %{state | mode: :done}}
    end
  end

  defp no_change_response(%Request{} = request) do
    %{response: response, global_last_seen_lsn: global_last_seen_lsn} =
      update_attrs(request, %{ot_is_empty_response: true})

    %{
      response
      | status: 200,
        no_changes: true,
        body: encode_log(request, [up_to_date_ctl(request, global_last_seen_lsn)])
    }
  end

  defp update_attrs(%Request{} = request, attrs) do
    Request.update_response(request, fn response ->
      Map.update!(response, :trace_attrs, &Map.merge(&1, attrs))
    end)
  end

  defp maybe_up_to_date(%Request{response: %{up_to_date: true}} = request, up_to_date_lsn) do
    [up_to_date_ctl(request, up_to_date_lsn)]
  end

  defp maybe_up_to_date(%Request{response: %{up_to_date: false}}, _) do
    []
  end

  defp up_to_date_ctl(%Request{covered_lsn: nil}, up_to_date_lsn) do
    %{headers: %{control: "up-to-date", global_last_seen_lsn: to_string(up_to_date_lsn)}}
  end

  defp up_to_date_ctl(%Request{covered_lsn: covered_lsn}, up_to_date_lsn) do
    %{
      headers: %{
        control: "up-to-date",
        global_last_seen_lsn: to_string(up_to_date_lsn),
        covered_lsn: to_string(covered_lsn)
      }
    }
  end

  # A response that reaches the chunk end holds every change of the transactions up to it.
  defp cover_chunk_end(%Request{covered_lsn: nil} = request), do: request

  defp cover_chunk_end(%Request{covered_lsn: covered_lsn, chunk_end_offset: chunk_end} = request),
    do: %{request | covered_lsn: max(covered_lsn, chunk_end.tx_offset)}

  defp with_span(%Request{} = request, name, attributes \\ [], fun) do
    OpenTelemetry.with_span(name, attributes, stack_id(request), fn ->
      OpenTelemetry.add_process_memory_attributes(:start)

      try do
        fun.()
      after
        OpenTelemetry.add_process_memory_attributes(:end)
      end
    end)
  end

  @spec stack_id(Api.t() | Request.t() | Response.t()) :: String.t()
  def stack_id(%Api{stack_id: stack_id}), do: stack_id
  def stack_id(%{api: %{stack_id: stack_id}}), do: stack_id

  defp encode_log(%Request{api: api, params: %{live: true, live_sse: true}}, stream) do
    encode_sse(api, :log, stream)
  end

  defp encode_log(%Request{api: api}, stream) do
    encode(api, :log, stream)
  end

  # Only the JSON encoder takes rows the storage has already joined: another one needs each row.
  defp joins_rows?(%Request{params: %{live: true, live_sse: true}}), do: false
  defp joins_rows?(%Request{api: %Api{encoder: encoder}}), do: encoder == Shapes.Api.Encoder.JSON

  # Error messages are encoded normally, even when using SSE
  # because they are returned on the original fetch request
  # with a status code that is not 2xx.
  @spec encode_error_message(Api.t() | Request.t(), term()) :: Enum.t()
  def encode_error_message(%Api{} = api, message) do
    encode(api, :message, message)
  end

  def encode_error_message(%Request{api: api}, message) do
    encode(api, :message, message)
  end

  @spec encode_message(Request.t(), term()) :: Enum.t()
  def encode_message(
        %Request{api: api, params: %{live: true, live_sse: true}},
        message
      ) do
    encode_sse(api, :message, message)
  end

  def encode_message(%Request{api: api}, message) do
    encode(api, :message, message)
  end

  defp encode(%Api{encoder: encoder}, type, message)
       when type in [:message, :log, :subset] do
    apply(encoder, type, [message])
  end

  defp encode_sse(%Api{sse_encoder: sse_encoder}, type, message) when type in [:message, :log] do
    apply(sse_encoder, type, [message])
  end

  def schema(%Response{
        api: %Api{inspector: inspector},
        shape_definition: %Shapes.Shape{} = shape
      }) do
    # This technically does double work because we've already fetched this info to build the shape,
    # but that's not a big deal as it's all ETS backed. This also has an added benefit that
    # if table schema changes in a way that doesn't invalidate the shape or we can't detect
    # (e.g. column nullability changes but the type remains the same), we might return the new
    # version if it's invalidated in ETS or server is restarted.
    case Inspector.load_column_info(shape.root_table_id, inspector) do
      {:ok, columns} ->
        shape
        |> Shapes.Shape.projected_column_info(columns)
        |> Electric.Schema.from_column_info(shape.selected_columns)

      {:error, :connection_not_available} ->
        # TODO: we currently only convert DBConnection errors to proper 503s, we should
        # handle a custom error we can more easily propagate
        raise %DBConnection.ConnectionError{message: "Cannot connect to the database."}

      :table_not_found ->
        nil
    end
  end

  def schema(_req) do
    nil
  end

  @doc false
  def encoded_schema(
        %Response{
          api: %Api{inspector: {Electric.Postgres.Inspector.EtsInspector, opts}},
          shape_definition: %Shapes.Shape{} = shape
        } = response
      ) do
    key = {
      shape.root_table_id,
      shape.selected_columns,
      Map.get(shape, :locale),
      Map.get(shape, :localized_columns, []),
      Map.get(shape, :localized_backing_columns, [])
    }

    Electric.Postgres.Inspector.EtsInspector.fetch_or_store_encoded_schema(key, opts, fn ->
      case schema(response) do
        nil -> {:nocache, "null"}
        schema_map -> {:cache, Jason.encode!(schema_map)}
      end
    end)
  end

  def encoded_schema(response) do
    response |> schema() |> Jason.encode!()
  end

  @impl Access
  def fetch(%__MODULE__{} = config, key) do
    Map.fetch(config, key)
  end

  @impl Access
  def get_and_update(%__MODULE__{} = _config, _key, _function) do
    raise RuntimeError, message: "Cannot get_and_update a #{inspect(__MODULE__)} struct"
  end

  @impl Access
  def pop(%__MODULE__{} = _config, _key) do
    raise RuntimeError, message: "Cannot pop a #{inspect(__MODULE__)} struct"
  end
end
