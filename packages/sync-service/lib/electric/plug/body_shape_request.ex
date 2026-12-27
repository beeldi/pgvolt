defmodule Electric.Plug.BodyShapeRequest do
  @moduledoc """
  Opt-in stateless `POST /v1/shape` request-body handling (`post_shape_requests` feature flag).

  When enabled and the request query string is empty or carries only canonical authentication
  parameters (`secret` / `api_secret`), shape and tailing parameters are read from a bounded
  `application/json` request body and normalized to the same `Electric.Shapes.Api.Params`
  contract as `GET /v1/shape`.
  """

  alias Electric.Plug.Utils, as: PlugUtils
  alias Electric.Replication.LogOffset
  alias Electric.ShapeCache.ShapeStatus
  alias Electric.Shapes.Api
  alias Electric.Telemetry.RequestValues
  alias Plug.Conn

  require Logger

  @before_all_offset LogOffset.before_all()
  @handle_discarding_offsets ["-1", "now"]
  @credential_query_keys ~w(secret api_secret)

  @default_body_read_timeout_ms 5_000
  @watchdog_grace_ms 100
  @max_read_chunk_bytes 65_536
  @max_json_depth 8
  @max_json_items 4_096
  @max_cursor_bytes 64
  @max_telemetry_string_graphemes 2_000
  @max_telemetry_string_bytes 4_096

  @subset_keys ~w(where order_by limit offset params where_expr order_by_expr)
  @flat_subset_only_keys ~w(order_by limit where_expr order_by_expr)
  @shape_query_keys ~w(
    table where params columns queryable_columns
    locale localized_columns replica log
    experimental_compaction source_positions shape_definition
    offset handle live live_sse experimental_live_sse
    wait_for_lsn cursor subset
  )
  @body_shape_only_keys @shape_query_keys -- ["subset" | @subset_keys]

  @body_string_keys ~w(table offset handle where locale replica log source_positions)
  @body_boolean_keys ~w(live live_sse experimental_live_sse experimental_compaction)
  @body_column_list_keys ~w(columns queryable_columns localized_columns)

  @telemetry_body_shape_keys ~w(
    table offset handle live where columns queryable_columns
    locale localized_columns replica params experimental_compaction
    live_sse experimental_live_sse log source_positions wait_for_lsn cursor
  )
  @telemetry_body_column_keys ~w(columns queryable_columns localized_columns)
  @telemetry_body_subset_keys ~w(where order_by limit offset)
  @telemetry_body_subset_params_key "params"

  @doc """
  Marks eligible `POST /v1/shape` requests for stateless body mode and registers an
  unconditional `no-store` `before_send` hook so every response path — including
  `send_cache_headers?: false` and uncaught 500 errors — forbids caching.
  """
  @spec init(Conn.t(), keyword()) :: Conn.t()
  def init(%Conn{method: "POST"} = conn, opts) do
    if enabled?(opts) and credential_only_query_string?(conn.query_string) do
      conn
      |> Conn.assign(:body_shape_request?, true)
      |> Conn.register_before_send(&put_no_store_headers/1)
    else
      conn
    end
  end

  def init(%Conn{} = conn, _opts), do: conn

  @doc """
  Returns true only when the raw query string is empty or contains exclusively
  unique canonical authentication parameters (`secret`, `api_secret`).

  Any other parameter — including unknown keys, uppercase or percent-encoded
  spellings, brackets, or duplicate credentials — fails closed and keeps the
  request on the URL-pinned path.
  """
  @spec credential_only_query_string?(binary()) :: boolean()
  def credential_only_query_string?(""), do: true

  def credential_only_query_string?(query_string) when is_binary(query_string) do
    query_string
    |> :binary.split("&", [:global])
    |> Enum.reduce_while({true, MapSet.new()}, fn
      "", acc ->
        {:cont, acc}

      pair, {true, seen} ->
        raw_key = pair |> :binary.split("=") |> hd()

        if raw_key in @credential_query_keys and not MapSet.member?(seen, raw_key) do
          {:cont, {true, MapSet.put(seen, raw_key)}}
        else
          {:halt, {false, seen}}
        end
    end)
    |> elem(0)
  end

  @doc """
  Unconditionally sets `cache-control: no-store` and `surrogate-control: no-store`.
  """
  @spec put_no_store_headers(Conn.t()) :: Conn.t()
  def put_no_store_headers(%Conn{} = conn) do
    conn
    |> Conn.put_resp_header("cache-control", "no-store")
    |> Conn.put_resp_header("surrogate-control", "no-store")
  end

  @doc """
  Adds `connection: close` on HTTP/1.0 and HTTP/1.1 responses when rejecting an
  unread or overflowing body so the server closes immediately instead of draining
  the remaining socket payload on keep-alive.
  """
  @spec maybe_close_http1_unread(Conn.t()) :: Conn.t()
  def maybe_close_http1_unread(%Conn{} = conn) do
    if Conn.get_http_protocol(conn) in [:"HTTP/1.0", :"HTTP/1.1"] do
      Conn.put_resp_header(conn, "connection", "close")
    else
      conn
    end
  end

  @doc """
  Validates `Content-Type` and declared `Content-Length` before acquiring an
  admission permit or reading bytes from the socket.
  """
  @spec validate_headers(Conn.t(), Api.t()) :: Conn.t()
  def validate_headers(%Conn{} = conn, %Api{} = api) do
    cond do
      not valid_json_content_type?(conn) ->
        send_error(conn, 415, %{error: "Content-Type must be application/json"},
          close_http1?: true
        )

      declared_content_length_exceeds?(conn, api.max_shape_request_body_bytes) ->
        Logger.warning("Request body exceeded size limit")
        send_error(conn, 413, %{error: "Request body too large"}, close_http1?: true)

      true ->
        conn
    end
  end

  @doc """
  Reads the bounded JSON body (framing-independent across fixed-length, chunked,
  and HTTP/2 transports with a total monotonic deadline), checks structural JSON
  limits, decodes with copied strings and duplicate-member rejection, and assigns
  `:body_params` and bounded `:body_shape_telemetry`.
  """
  @spec read_and_parse(Conn.t(), Api.t(), keyword()) :: Conn.t()
  def read_and_parse(%Conn{} = conn, %Api{} = api, opts \\ []) do
    max_bytes = api.max_shape_request_body_bytes

    default_timeout =
      Application.get_env(
        :electric,
        :shape_request_body_read_timeout_ms,
        @default_body_read_timeout_ms
      )

    timeout_ms = Keyword.get(opts, :read_timeout_ms, default_timeout)
    deadline_ms = System.monotonic_time(:millisecond) + timeout_ms

    read_result =
      with_bandit_read_watchdog(conn, api.stack_id, timeout_ms + @watchdog_grace_ms, fn ->
        read_bounded_body(conn, max_bytes, deadline_ms, [], 0, false)
      end)

    case read_result do
      {:ok, "", conn} ->
        send_error(conn, 400, %{error: "Request body must be a JSON object"})

      {:ok, body, conn} ->
        decode_and_assign(conn, body)

      {:too_large, conn} ->
        Logger.warning("Request body exceeded size limit")
        send_error(conn, 413, %{error: "Request body too large"}, close_http1?: true)

      {:error, :timeout, conn} ->
        Logger.warning("Timed out reading request body")
        send_error(conn, 408, %{error: "Request body read timed out"}, close_http1?: true)

      {:error, reason, conn} ->
        log_body_read_error(reason)
        send_error(conn, 400, %{error: "Failed to read request body"}, close_http1?: true)
    end
  end

  @doc """
  Classifies a decoded body-shape request for admission control.

  Treats missing/non-binary handles, handle-discarding offsets (`-1`, `now`, or
  any spelling of `LogOffset.before_all()` such as `-1_0`), and unknown handles
  as `:initial`.
  """
  @spec admission_kind(map(), String.t()) :: :initial | :existing
  def admission_kind(body_params, stack_id) when is_map(body_params) do
    handle = Map.get(body_params, "handle")
    offset = Map.get(body_params, "offset")

    cond do
      not is_binary(handle) -> :initial
      handle_discarding_offset?(offset) -> :initial
      ShapeStatus.has_shape_handle?(stack_id, handle) -> :existing
      true -> :initial
    end
  rescue
    ArgumentError -> :initial
  end

  def admission_kind(_body_params, _stack_id), do: :initial

  @doc """
  Validates JSON types and normalizes body-shape parameters into the map expected
  by `Electric.Shapes.Api.validate_params/2`.
  """
  @spec normalize_params(map(), Api.t()) :: {:ok, map()} | {:error, Api.Response.t()}
  def normalize_params(body_params, %Api{} = api) when is_map(body_params) do
    errors =
      %{}
      |> check_flat_subset_keys(body_params)
      |> check_body_string_keys(body_params)
      |> check_body_column_list_keys(body_params)
      |> check_body_map_key(body_params, "params")
      |> check_body_subset(body_params)
      |> check_body_cursor(body_params)
      |> check_body_wait_for_lsn(body_params)
      |> check_body_boolean_keys(body_params)

    if map_size(errors) > 0 do
      {:error, Api.Response.invalid_request(api, errors: errors)}
    else
      live_sse =
        case Map.fetch(body_params, "live_sse") do
          {:ok, value} ->
            cast_body_boolean(value)

          :error ->
            case Map.fetch(body_params, "experimental_live_sse") do
              {:ok, value} -> cast_body_boolean(value)
              :error -> false
            end
        end

      normalized =
        body_params
        |> Map.put("live", cast_body_boolean(Map.get(body_params, "live", false)))
        |> Map.put("live_sse", live_sse)
        |> maybe_cast_body_boolean("experimental_compaction")

      {:ok, normalized}
    end
  end

  @doc """
  Retains only the validated cursor string and drops the raw `:body_params` map
  so long-poll and SSE handlers do not hold decoded request bodies in memory.
  """
  @spec release_body_params(Conn.t()) :: Conn.t()
  def release_body_params(%Conn{assigns: %{body_shape_request?: true} = assigns} = conn) do
    cursor =
      case Map.get(assigns, :body_params) do
        %{"cursor" => value} when is_binary(value) -> value
        _ -> nil
      end

    conn
    |> Conn.assign(:body_shape_cursor, cursor)
    |> Conn.assign(:body_params, %{})
  end

  def release_body_params(%Conn{} = conn), do: conn

  @doc """
  When `post_shape_requests` is enabled on a URL-pinned POST (a request that carries
  non-credential query parameters), rejects any body carrying non-subset shape or
  request parameters instead of silently ignoring them.
  """
  @spec check_mixed_body_shape_params(map(), map(), Api.t()) :: :ok | {:error, Api.Response.t()}
  def check_mixed_body_shape_params(_query_params, body_params, _api)
      when map_size(body_params) == 0,
      do: :ok

  def check_mixed_body_shape_params(query_params, body_params, %Api{} = api) do
    if "post_shape_requests" in api.feature_flags do
      body_shape_keys = Enum.filter(@body_shape_only_keys, &Map.has_key?(body_params, &1))

      if body_shape_keys == [] do
        :ok
      else
        overlapping_keys =
          ~w(where params offset)
          |> Enum.filter(&(Map.has_key?(query_params, &1) and Map.has_key?(body_params, &1)))

        conflicts = Enum.uniq(body_shape_keys ++ overlapping_keys)

        errors =
          Map.new(
            conflicts,
            &{&1,
             [
               "can't be specified in the request body when shape parameters are in the query string"
             ]}
          )

        {:error, Api.Response.invalid_request(api, errors: errors)}
      end
    else
      :ok
    end
  end

  @doc """
  Builds a bounded telemetry snapshot (allowlisted `http.body_param.*` attributes
  and bounded fallback span fields) so raw request bodies can be discarded after
  validation without losing observability.
  """
  @spec telemetry_snapshot(map(), boolean()) :: map()
  def telemetry_snapshot(body_params, redact_values?) when is_map(body_params) do
    %{
      body_attrs: telemetry_body_params(body_params, redact_values?),
      live: Map.get(body_params, "live") in [true, "true"],
      replica: bounded_string(body_params, "replica"),
      columns: bounded_columns(body_params),
      where: bounded_string(body_params, "where"),
      handle: bounded_string(body_params, "handle"),
      table: bounded_string(body_params, "table"),
      offset: bounded_string(body_params, "offset")
    }
  end

  @doc """
  Extracts bounded, allowlisted OpenTelemetry `http.body_param.*` attributes for
  a stateless body-shape request (never exporting `secret` or `api_secret`).
  """
  @spec telemetry_body_params(map() | term(), boolean()) :: %{binary() => term()}
  def telemetry_body_params(params, redact_values?) when is_map(params) do
    shape_attrs =
      Enum.reduce(@telemetry_body_shape_keys, %{}, fn key, attrs ->
        case Map.fetch(params, key) do
          {:ok, value} ->
            Map.merge(attrs, body_shape_param_attr(key, value, redact_values?))

          :error ->
            attrs
        end
      end)

    subset_attrs =
      case Map.get(params, "subset") do
        subset when is_map(subset) -> telemetry_subset_body_params(subset, redact_values?)
        _ -> %{}
      end

    Map.merge(shape_attrs, subset_attrs)
  end

  def telemetry_body_params(_params, _redact_values?), do: %{}

  @doc """
  Reads a bounded fallback field from a conn's `:body_shape_telemetry` snapshot
  (or directly from `:body_params` if present).
  """
  @spec fallback_attr(map(), atom()) :: term()
  def fallback_attr(%{body_shape_telemetry: %{} = snapshot}, field),
    do: Map.get(snapshot, field)

  def fallback_attr(%{body_shape_request?: true, body_params: %{} = body}, field) do
    case field do
      :live -> Map.get(body, "live") in [true, "true"]
      :columns -> bounded_columns(body)
      other -> bounded_string(body, Atom.to_string(other))
    end
  end

  def fallback_attr(_assigns, :live), do: false
  def fallback_attr(_assigns, _field), do: nil

  @doc """
  Bounds a body-mode telemetry string to at most 2,000 graphemes and 4,096 valid
  UTF-8 bytes, copying the retained prefix so it cannot pin a larger request buffer.
  """
  @spec bound_telemetry_string(binary()) :: binary()
  def bound_telemetry_string(value) when is_binary(value) do
    truncate_telemetry_string(value)
  end

  defp enabled?(opts) do
    case Access.fetch(opts, :api) do
      {:ok, %{feature_flags: flags}} -> "post_shape_requests" in flags
      _ -> false
    end
  end

  defp valid_json_content_type?(conn) do
    case Conn.get_req_header(conn, "content-type") do
      [content_type] ->
        case Plug.Conn.Utils.media_type(content_type) do
          {:ok, "application", "json", params} ->
            case Map.get(params, "charset") do
              nil -> true
              charset -> String.downcase(charset, :ascii) == "utf-8"
            end

          _ ->
            false
        end

      _ ->
        false
    end
  end

  defp declared_content_length_exceeds?(conn, max_bytes) do
    conn
    |> Conn.get_req_header("content-length")
    |> Enum.any?(fn value ->
      case Integer.parse(String.trim(value)) do
        {len, ""} when len > max_bytes -> true
        _ -> false
      end
    end)
  end

  # Reads up to `max_bytes + 1` bytes across bounded slices (`length == read_length`) so:
  # - exact-limit chunked bodies still have 1 byte of headroom for the terminal chunk,
  # - Bandit HTTP/1 makes at most one `recv` per call instead of resetting `read_timeout`,
  # - late `{:ok, ...}` or short `{:more, ...}` past `deadline_ms` and Bandit HTTP/1 timeout
  #   exceptions all produce a consistent 408 with `Connection: close` on HTTP/1.
  defp read_bounded_body(conn, max_bytes, deadline_ms, chunks, acc_size, stalled?) do
    remaining_ms = deadline_ms - System.monotonic_time(:millisecond)

    if remaining_ms <= 0 do
      {:error, :timeout, conn}
    else
      budget = max_bytes + 1 - acc_size
      slice_bytes = min(budget, @max_read_chunk_bytes)
      read_opts = [length: slice_bytes, read_length: slice_bytes, read_timeout: remaining_ms]

      case safe_read_body(conn, read_opts) do
        {:ok, chunk, conn} ->
          new_size = acc_size + byte_size(chunk)

          cond do
            new_size > max_bytes ->
              {:too_large, conn}

            System.monotonic_time(:millisecond) > deadline_ms ->
              {:error, :timeout, conn}

            true ->
              body = [chunk | chunks] |> Enum.reverse() |> IO.iodata_to_binary()
              {:ok, body, conn}
          end

        {:more, chunk, conn} ->
          chunk_size = byte_size(chunk)
          new_size = acc_size + chunk_size

          cond do
            new_size > max_bytes ->
              {:too_large, conn}

            System.monotonic_time(:millisecond) > deadline_ms ->
              {:error, :timeout, conn}

            chunk_size == 0 and stalled? ->
              {:error, :timeout, conn}

            true ->
              read_bounded_body(
                conn,
                max_bytes,
                deadline_ms,
                [chunk | chunks],
                new_size,
                chunk_size == 0
              )
          end

        {:error, :timeout} ->
          {:error, :timeout, conn}

        {:error, reason} ->
          {:error, reason, conn}
      end
    end
  end

  defp safe_read_body(conn, read_opts) do
    Conn.read_body(conn, read_opts)
  rescue
    error in Bandit.HTTPError ->
      if error.plug_status == :request_timeout,
        do: {:error, :timeout},
        else: reraise(error, __STACKTRACE__)

    error in Bandit.TransportError ->
      if error.error == :timeout,
        do: {:error, :timeout},
        else: reraise(error, __STACKTRACE__)

    Plug.TimeoutError ->
      {:error, :timeout}
  end

  # Hard wall-clock backstop for real Bandit connections: if an adversarial slow
  # trickle keeps `Conn.read_body/2` blocked past the total deadline (e.g. 1-byte
  # HTTP/1 chunks or HTTP/2 MinRate trickle), terminate the handler process using
  # an independent per-read atomic claim/disarm timer so:
  # - a racing timeout can never kill the handler after `read_bounded_body/6`
  #   returns into permit swap/release,
  # - the deadline survives any `ServeWatchdog` restart, and
  # - body-read reaps log and emit their own telemetry rather than polluting
  #   response-write reap metrics.
  defp with_bandit_read_watchdog(
         %Conn{adapter: {Bandit.Adapter, _}},
         stack_id,
         hard_timeout_ms,
         fun
       ) do
    owner = self()
    cancel_ref = make_ref()
    # Atomic state: 1 = armed, 0 = disarmed by handler, -1 = claimed by watchdog.
    state = :atomics.new(1, signed: true)
    :atomics.put(state, 1, 1)

    watchdog =
      spawn(fn ->
        monitor_ref = Process.monitor(owner)

        receive do
          {:cancel, ^cancel_ref} ->
            Process.demonitor(monitor_ref, [:flush])
            :ok

          {:DOWN, ^monitor_ref, :process, ^owner, _reason} ->
            :ok
        after
          hard_timeout_ms ->
            if :atomics.compare_exchange(state, 1, 1, -1) == :ok do
              Process.exit(owner, :kill)

              receive do
                {:DOWN, ^monitor_ref, :process, ^owner, :killed} ->
                  Logger.warning(
                    "Terminated stalled POST shape body read: client did not complete request body within deadline",
                    stack_id: stack_id
                  )

                  :telemetry.execute(
                    [:electric, :plug, :body_shape_request, :reaped],
                    %{count: 1},
                    %{stack_id: stack_id}
                  )

                {:DOWN, ^monitor_ref, :process, ^owner, _other} ->
                  :ok
              after
                1_000 ->
                  Process.demonitor(monitor_ref, [:flush])
              end
            else
              Process.demonitor(monitor_ref, [:flush])
            end
        end
      end)

    try do
      fun.()
    after
      send(watchdog, {:cancel, cancel_ref})

      if :atomics.compare_exchange(state, 1, 1, 0) != :ok do
        Process.exit(self(), :kill)
      end
    end
  end

  defp with_bandit_read_watchdog(_conn, _stack_id, _hard_timeout_ms, fun), do: fun.()

  defp decode_and_assign(conn, body) do
    case decode_body(body) do
      {:ok, body_params} when is_map(body_params) ->
        snapshot = telemetry_snapshot(body_params, RequestValues.enabled?())

        conn
        |> Conn.assign(:body_params, body_params)
        |> Conn.assign(:body_shape_telemetry, snapshot)

      {:ok, _} ->
        Logger.debug("Received non-object JSON body from client")
        send_error(conn, 400, %{error: "Request body must be a JSON object"})

      {:error, reason} when reason in [:json_too_deep, :json_too_many_items] ->
        send_error(conn, 400, %{error: "Request body exceeds maximum JSON nesting or size"})

      {:error, :duplicate_json_member} ->
        send_error(conn, 400, %{error: "Duplicate JSON member in request body"})

      {:error, %Jason.DecodeError{} = error} ->
        Logger.debug(fn ->
          detail =
            if RequestValues.enabled?(),
              do: "#{byte_size(body)} bytes",
              else: Exception.message(error)

          "Invalid JSON in request body: #{detail}"
        end)

        send_error(conn, 400, %{
          error: "Invalid JSON in request body",
          details: Exception.message(error)
        })
    end
  end

  defp decode_body(body) do
    with :ok <- check_json_limits(body),
         {:ok, %Jason.OrderedObject{} = object} <-
           Jason.decode(body, objects: :ordered_objects, strings: :copy) do
      {:ok, json_to_plain(object)}
    end
  catch
    :duplicate_json_member -> {:error, :duplicate_json_member}
  end

  # Single-pass structural pre-scan before `Jason.decode/2` so deeply nested or
  # huge container payloads are rejected before building an Elixir AST.
  defp check_json_limits(body) when is_binary(body), do: scan_json(body, 0, 0, false)

  defp scan_json(<<?\\, _escaped, rest::binary>>, depth, items, true),
    do: scan_json(rest, depth, items, true)

  defp scan_json(<<?", rest::binary>>, depth, items, true),
    do: scan_json(rest, depth, items, false)

  defp scan_json(<<_byte, rest::binary>>, depth, items, true),
    do: scan_json(rest, depth, items, true)

  defp scan_json(<<?", rest::binary>>, depth, items, false),
    do: scan_json(rest, depth, items, true)

  defp scan_json(<<open, rest::binary>>, depth, items, false) when open in [?{, ?[] do
    next_depth = depth + 1

    if next_depth > @max_json_depth do
      {:error, :json_too_deep}
    else
      scan_json(rest, next_depth, items, false)
    end
  end

  defp scan_json(<<close, rest::binary>>, depth, items, false) when close in [?}, ?]] do
    scan_json(rest, max(depth - 1, 0), items, false)
  end

  defp scan_json(<<?,, rest::binary>>, depth, items, false) do
    next_items = items + 1

    if next_items > @max_json_items do
      {:error, :json_too_many_items}
    else
      scan_json(rest, depth, next_items, false)
    end
  end

  defp scan_json(<<_byte, rest::binary>>, depth, items, false),
    do: scan_json(rest, depth, items, false)

  defp scan_json(<<>>, _depth, _items, _in_string), do: :ok

  defp json_to_plain(%Jason.OrderedObject{values: pairs}) do
    Enum.reduce(pairs, %{}, fn {key, value}, object ->
      if Map.has_key?(object, key), do: throw(:duplicate_json_member)
      Map.put(object, key, json_to_plain(value))
    end)
  end

  defp json_to_plain(values) when is_list(values), do: Enum.map(values, &json_to_plain/1)
  defp json_to_plain(value), do: value

  defp send_error(conn, status, payload, opts \\ []) do
    conn =
      if Keyword.get(opts, :close_http1?, false),
        do: maybe_close_http1_unread(conn),
        else: conn

    conn
    |> put_no_store_headers()
    |> Conn.send_resp(status, Jason.encode!(payload))
    |> Conn.halt()
  end

  defp log_body_read_error(reason) do
    Logger.warning(fn ->
      if RequestValues.enabled?(),
        do: "Failed to read request body",
        else: "Failed to read request body: #{inspect(reason)}"
    end)
  end

  defp handle_discarding_offset?(offset) when offset in @handle_discarding_offsets, do: true

  defp handle_discarding_offset?(offset) when is_binary(offset) do
    case LogOffset.from_string(offset) do
      {:ok, @before_all_offset} -> true
      _ -> false
    end
  end

  defp handle_discarding_offset?(_), do: false

  defp check_flat_subset_keys(errors, body_params) do
    Enum.reduce(@flat_subset_only_keys, errors, fn key, acc ->
      if Map.has_key?(body_params, key) do
        Map.put(acc, key, ["must be nested under subset"])
      else
        acc
      end
    end)
  end

  defp check_body_string_keys(errors, body_params) do
    Enum.reduce(@body_string_keys, errors, fn key, acc ->
      case Map.fetch(body_params, key) do
        {:ok, value} when not is_binary(value) -> Map.put(acc, key, ["is invalid"])
        _ -> acc
      end
    end)
  end

  defp check_body_column_list_keys(errors, body_params) do
    Enum.reduce(@body_column_list_keys, errors, fn key, acc ->
      case Map.fetch(body_params, key) do
        {:ok, value} when not is_binary(value) and not is_list(value) ->
          Map.put(acc, key, ["is invalid"])

        _ ->
          acc
      end
    end)
  end

  defp check_body_map_key(errors, body_params, key) do
    case Map.fetch(body_params, key) do
      {:ok, value} when not is_map(value) -> Map.put(errors, key, ["is invalid"])
      _ -> errors
    end
  end

  # In a JSON body, `subset.params` must be a JSON object rather than an embedded
  # JSON string so nested values never bypass the document nesting/item pre-scan.
  defp check_body_subset(errors, body_params) do
    case Map.fetch(body_params, "subset") do
      {:ok, subset} when is_map(subset) ->
        case Map.fetch(subset, "params") do
          {:ok, params} when not is_map(params) ->
            Map.put(errors, "subset", %{params: ["is invalid"]})

          _ ->
            errors
        end

      {:ok, _invalid} ->
        Map.put(errors, "subset", ["is invalid"])

      :error ->
        errors
    end
  end

  defp check_body_cursor(errors, body_params) do
    case Map.fetch(body_params, "cursor") do
      {:ok, nil} ->
        errors

      {:ok, value} when is_binary(value) and byte_size(value) <= @max_cursor_bytes ->
        errors

      {:ok, _invalid} ->
        Map.put(errors, "cursor", ["is invalid"])

      :error ->
        errors
    end
  end

  defp check_body_wait_for_lsn(errors, body_params) do
    case Map.fetch(body_params, "wait_for_lsn") do
      {:ok, value} when not is_integer(value) and not is_binary(value) ->
        Map.put(errors, "wait_for_lsn", ["is invalid"])

      _ ->
        errors
    end
  end

  defp check_body_boolean_keys(errors, body_params) do
    errors =
      if Map.has_key?(body_params, "live_sse") and
           Map.has_key?(body_params, "experimental_live_sse") do
        Map.put(errors, "live_sse", ["can't be specified with experimental_live_sse"])
      else
        errors
      end

    Enum.reduce(@body_boolean_keys, errors, fn key, acc ->
      case Map.fetch(body_params, key) do
        {:ok, value} when is_boolean(value) or value in ["true", "false"] ->
          acc

        {:ok, _invalid} ->
          Map.put(acc, key, ["is invalid"])

        :error ->
          acc
      end
    end)
  end

  defp cast_body_boolean(value) when value in [true, "true"], do: true
  defp cast_body_boolean(value) when value in [false, "false"], do: false

  defp maybe_cast_body_boolean(params, key) do
    case Map.fetch(params, key) do
      {:ok, value} -> Map.put(params, key, cast_body_boolean(value))
      :error -> params
    end
  end

  defp body_shape_param_attr(key, value, true) when key in ~w(where params) do
    RequestValues.summary("http.body_param.#{key}", value)
  end

  defp body_shape_param_attr("params", value, false) do
    %{
      "http.body_param.params" =>
        value
        |> inspect(limit: 50, printable_limit: 2_048)
        |> truncate_telemetry_string()
    }
  end

  defp body_shape_param_attr(key, values, _redact_values?)
       when key in @telemetry_body_column_keys and is_list(values) do
    if Enum.all?(values, &is_binary/1) do
      %{"http.body_param.#{key}" => values |> Enum.join(",") |> truncate_telemetry_string()}
    else
      %{}
    end
  end

  defp body_shape_param_attr(key, value, _redact_values?) do
    scalar_attr(value, "http.body_param.#{key}")
  end

  defp telemetry_subset_body_params(subset, true) do
    Enum.reduce([@telemetry_body_subset_params_key | @telemetry_body_subset_keys], %{}, fn
      key, attrs ->
        case Map.fetch(subset, key) do
          {:ok, value} ->
            Map.merge(attrs, RequestValues.summary("http.body_param.subset.#{key}", value))

          :error ->
            attrs
        end
    end)
  end

  defp telemetry_subset_body_params(subset, false) do
    Enum.reduce(@telemetry_body_subset_keys, %{}, fn key, attrs ->
      prefix = "http.body_param.subset.#{key}"

      case Map.fetch(subset, key) do
        {:ok, value} -> Map.merge(attrs, scalar_attr(value, prefix))
        :error -> attrs
      end
    end)
    |> Map.merge(subset_params_attr(subset))
  end

  defp subset_params_attr(subset) do
    case Map.fetch(subset, @telemetry_body_subset_params_key) do
      {:ok, value} ->
        %{
          "http.body_param.subset.params" =>
            value
            |> inspect(limit: 50, printable_limit: 2_048)
            |> truncate_telemetry_string()
        }

      :error ->
        %{}
    end
  end

  defp scalar_attr(value, key) when is_binary(value),
    do: %{key => truncate_telemetry_string(value)}

  defp scalar_attr(value, key) when is_number(value),
    do: %{key => PlugUtils.telemetry_number(value)}

  defp scalar_attr(value, key) when is_boolean(value), do: %{key => value}

  defp scalar_attr(_value, _key), do: %{}

  defp bounded_string(body, key) do
    case Map.get(body, key) do
      value when is_binary(value) -> truncate_telemetry_string(value)
      _ -> nil
    end
  end

  defp bounded_columns(body) do
    case Map.get(body, "columns") do
      value when is_binary(value) ->
        truncate_telemetry_string(value)

      values when is_list(values) ->
        if Enum.all?(values, &is_binary/1),
          do: values |> Enum.join(",") |> truncate_telemetry_string()

      _ ->
        nil
    end
  end

  defp truncate_telemetry_string(value) do
    value
    |> PlugUtils.truncate_telemetry_string(@max_telemetry_string_graphemes)
    |> truncate_utf8_bytes(@max_telemetry_string_bytes)
    |> :binary.copy()
  end

  defp truncate_utf8_bytes(binary, max_bytes) when byte_size(binary) <= max_bytes, do: binary

  defp truncate_utf8_bytes(binary, max_bytes) do
    truncate_utf8_prefix(binary, max_bytes, <<>>)
  end

  defp truncate_utf8_prefix(<<char::utf8, rest::binary>>, remaining, acc) do
    char_bin = <<char::utf8>>
    size = byte_size(char_bin)

    if size <= remaining do
      truncate_utf8_prefix(rest, remaining - size, <<acc::binary, char_bin::binary>>)
    else
      acc
    end
  end

  defp truncate_utf8_prefix(_, _remaining, acc), do: acc
end
