defmodule Electric.Telemetry.Sentry do
  use Electric.Telemetry

  @default_handler_id :electric_sentry_handler

  @typedoc """
  Extra entries for the `Sentry.LoggerHandler` config map (e.g.
  `:discard_threshold`, `:sync_threshold`). Merged over the defaults at
  install time.
  """
  @type handler_opts :: [{atom(), term()}]

  def default_handler_id, do: @default_handler_id

  @spec add_logger_handler(atom(), handler_opts()) :: :ok | {:error, term()}
  @spec add_logger_handler(atom()) :: :ok | {:error, term()}
  @spec add_logger_handler() :: :ok | {:error, term()}
  def add_logger_handler(id \\ @default_handler_id, opts \\ [])

  with_telemetry Sentry.LoggerHandler do
    @logger_metadata_keys [
      :application,
      :mfa,
      :file,
      :line,
      :pid,
      :request_id,
      :stack_id,
      :shape_handle,
      :pool_role,
      :is_connection_process?,
      :operation,
      :error_type
    ]
    @error_metadata_keys [:operation, :error_type]
    @default_config %{metadata: @logger_metadata_keys, capture_log_messages: true, level: :error}

    def add_logger_handler(id, opts) do
      config = Map.merge(@default_config, Map.new(opts))
      :logger.add_handler(id, Sentry.LoggerHandler, %{config: config})
    end
  else
    def add_logger_handler(_id, _opts), do: :ok
  end

  @spec set_tags_context(keyword()) :: :ok

  with_telemetry Sentry.Context do
    def set_tags_context(tags) do
      Sentry.Context.set_tags_context(Map.new(tags))
    end
  else
    def set_tags_context(_tags), do: :ok
  end

  @doc false
  with_telemetry Sentry.PlugContext do
    alias Electric.Plug.Utils
    alias Electric.Telemetry.RequestValues

    def put_request_context(conn, opts) do
      if RequestValues.enabled?() do
        context_conn = %{
          conn
          | query_string: "",
            query_params: %{},
            params: %{},
            req_headers:
              Enum.filter(conn.req_headers, fn {name, _} ->
                Utils.telemetry_request_header?(name, true)
              end)
        }

        context = Sentry.PlugContext.build_request_interface_data(context_conn, opts)
        query = if conn.query_string != "", do: conn.query_string

        context
        |> update_in([:env], &Map.merge(&1, RequestValues.summary("http.query_string", query)))
        |> Sentry.Context.set_request_context()

        conn
      else
        %{
          conn
          | query_string: Utils.redact_query_string(conn.query_string),
            query_params: %Plug.Conn.Unfetched{aspect: :query_params},
            params: %Plug.Conn.Unfetched{aspect: :params},
            req_headers:
              Enum.map(conn.req_headers, fn {name, value} ->
                {name, Utils.redact_header_value(name, value)}
              end)
        }
        |> Sentry.PlugContext.build_request_interface_data(opts)
        |> Sentry.Context.set_request_context()

        conn
      end
    end
  else
    def put_request_context(conn, _opts), do: conn
  end

  @doc """
  `:before_send` callback that scrubs request URLs and query strings. When
  request value redaction is enabled, it also removes request data and
  free-form error details from request events.

  The event's `logger_metadata` keeps only the keys the logger handler lists:
  Bandit logs a request's `Plug.Conn` and the router options as metadata.
  """
  @spec scrub_request_credentials(term()) :: term()

  with_telemetry Sentry.Event do
    alias Electric.Plug.Utils
    alias Electric.Telemetry.RequestValues

    def scrub_request_credentials(%Sentry.Event{} = event) do
      event =
        if RequestValues.enabled?() do
          event
          |> Map.update!(:request, &redact_request/1)
          |> redact_request_error()
        else
          Map.update!(event, :request, &scrub_request/1)
        end

      take_logged_metadata(event)
    end

    def scrub_request_credentials(event), do: event

    defp take_logged_metadata(
           %Sentry.Event{extra: %{logger_metadata: %{} = metadata} = extra} = event
         ),
         do: %{
           event
           | extra: %{extra | logger_metadata: Map.take(metadata, @logger_metadata_keys)}
         }

    defp take_logged_metadata(event), do: event

    defp scrub_request(%_{} = request) do
      %{
        request
        | url: scrub_url(request.url, &Utils.redact_query_string/1),
          query_string: scrub_query_string(request.query_string)
      }
    end

    defp scrub_request(request), do: request

    defp redact_request(%_{} = request) do
      %{
        request
        | url: scrub_url(request.url, fn _ -> nil end),
          query_string: nil,
          data: nil,
          headers:
            if(request.headers,
              do:
                Map.filter(request.headers, fn {name, _} ->
                  Utils.telemetry_request_header?(name, true)
                end)
            )
      }
    end

    defp redact_request(request), do: request

    defp redact_request_error(%{source: source, request: request} = event) do
      if source == :plug or match?(%{method: method} when is_binary(method), request) do
        %{
          event
          | exception:
              Enum.map(event.exception, fn exception ->
                %{redact_stacktrace(exception) | value: exception.type}
              end),
            threads: if(event.threads, do: Enum.map(event.threads, &redact_stacktrace/1)),
            original_exception: nil,
            message:
              if(event.message, do: %Sentry.Interfaces.Message{formatted: "Request error"}),
            extra: error_metadata(event.extra),
            breadcrumbs: []
        }
      else
        event
      end
    end

    defp error_metadata(%{logger_metadata: %{} = metadata}),
      do: %{logger_metadata: Map.take(metadata, @error_metadata_keys)}

    defp error_metadata(_extra), do: %{}

    defp redact_stacktrace(%{stacktrace: %{frames: frames} = stacktrace} = item)
         when is_list(frames) do
      %{item | stacktrace: %{stacktrace | frames: Enum.map(frames, &%{&1 | vars: nil})}}
    end

    defp redact_stacktrace(item), do: item

    defp scrub_url(url, scrub) when is_binary(url) do
      uri = URI.parse(url)
      URI.to_string(%{uri | query: scrub.(uri.query)})
    end

    defp scrub_url(url, _scrub), do: url

    defp scrub_query_string(query_string) when is_binary(query_string),
      do: Utils.redact_query_string(query_string)

    defp scrub_query_string(query_string), do: query_string
  else
    def scrub_request_credentials(event), do: event
  end
end
