defmodule Electric.ConfigTest do
  use ExUnit.Case, async: false

  doctest Electric.Config, import: true

  test "performance limits accept zero (off) and reject negative or partial values" do
    assert Electric.Config.parse_non_negative_limit!("0") == 0
    assert Electric.Config.parse_non_negative_limit!("128") == 128

    for bad <- ["-1", "1.5", "16MB", ""] do
      assert_raise Dotenvy.Error, fn -> Electric.Config.parse_non_negative_limit!(bad) end
    end
  end

  test "the shape log bound takes a positive byte count and a report or enforce mode" do
    assert Electric.Config.parse_shape_log_max_bytes!("1048576") == 1_048_576

    for bad <- ["0", "-1", "1.5", "16MB", ""] do
      assert_raise Dotenvy.Error, fn -> Electric.Config.parse_shape_log_max_bytes!(bad) end
    end

    assert Electric.Config.parse_shape_log_bound_mode!("report") == :report
    assert Electric.Config.parse_shape_log_bound_mode!(" Enforce ") == :enforce
    assert_raise Dotenvy.Error, fn -> Electric.Config.parse_shape_log_bound_mode!("remove") end
  end

  describe "parse_dashboard_listen_address!/2" do
    test "defaults to IPv4 loopback so an enabled dashboard is not exposed on a public interface" do
      assert Electric.Config.parse_dashboard_listen_address!(nil, false) == {127, 0, 0, 1}
    end

    test "defaults to IPv6 loopback when IPv6 is selected" do
      assert Electric.Config.parse_dashboard_listen_address!(nil, true) ==
               {0, 0, 0, 0, 0, 0, 0, 1}
    end

    test "treats a blank address as unset and falls back to loopback" do
      assert Electric.Config.parse_dashboard_listen_address!("", false) == {127, 0, 0, 1}
    end

    test "binds to an explicit address only when one is provided" do
      assert Electric.Config.parse_dashboard_listen_address!("0.0.0.0", false) == {0, 0, 0, 0}
      assert Electric.Config.parse_dashboard_listen_address!("10.0.0.5", false) == {10, 0, 0, 5}
    end

    test "raises on an unparseable address rather than silently binding a default" do
      assert_raise Dotenvy.Error, fn ->
        Electric.Config.parse_dashboard_listen_address!("not-an-ip", false)
      end
    end
  end

  describe "validate_security_config!/2" do
    test "raises error when neither secret nor insecure mode are set" do
      assert_raise RuntimeError,
                   ~r/You must set ELECTRIC_SECRET unless ELECTRIC_INSECURE=true. Setting ELECTRIC_INSECURE=true risks exposing your database, only use insecure mode in development or you've otherwise secured the Electric API/,
                   fn ->
                     Electric.Config.validate_security_config!(nil, false)
                   end
    end

    test "raises error when both secret and insecure mode are set" do
      assert_raise RuntimeError,
                   ~r/You cannot set both ELECTRIC_SECRET and ELECTRIC_INSECURE=true/,
                   fn ->
                     Electric.Config.validate_security_config!("secret", true)
                   end
    end

    test "accepts valid secure configuration" do
      assert :ok = Electric.Config.validate_security_config!("secret", false)
    end

    test "accepts valid insecure configuration" do
      assert :ok = Electric.Config.validate_security_config!(nil, true)
    end
  end

  test "runtime config wires an optional positive subset snapshot row cap" do
    read_config = runtime_option("ELECTRIC_SUBSET_MAX_ROWS", :subset_max_rows)

    assert read_config.("2") == 2
    assert %{subset_max_rows: 2} = Electric.Application.api(subset_max_rows: 2)
    assert read_config.(nil) == nil

    # The value runtime.exs read reaches the API without an override.
    original = Application.fetch_env(:electric, :subset_max_rows)

    on_exit(fn ->
      case original do
        {:ok, value} -> Application.put_env(:electric, :subset_max_rows, value)
        :error -> Application.delete_env(:electric, :subset_max_rows)
      end
    end)

    Application.put_env(:electric, :subset_max_rows, 3)
    assert %{subset_max_rows: 3} = Electric.Application.api([])

    for invalid <- ["0", "-1", "1.5", "9223372036854775807"] do
      assert_raise RuntimeError, ~r/ELECTRIC_SUBSET_MAX_ROWS/, fn -> read_config.(invalid) end
    end
  end

  test "runtime config wires the time a streamed subset holds its connection" do
    read_config = runtime_option("ELECTRIC_SUBSET_STREAM_HOLD_TIME", :subset_stream_hold_ms)

    assert read_config.(nil) == nil
    assert Electric.Config.default(:subset_stream_hold_ms) == 5_000
    assert read_config.("30s") == 30_000
    assert read_config.("250") == 250
    assert read_config.("4294967295ms") == 4_294_967_295

    assert %{subset_stream_hold_ms: 100} = Electric.Application.api(subset_stream_hold_ms: 100)

    original = Application.fetch_env(:electric, :subset_stream_hold_ms)

    on_exit(fn ->
      case original do
        {:ok, value} -> Application.put_env(:electric, :subset_stream_hold_ms, value)
        :error -> Application.delete_env(:electric, :subset_stream_hold_ms)
      end
    end)

    Application.put_env(:electric, :subset_stream_hold_ms, 200)
    assert %{subset_stream_hold_ms: 200} = Electric.Application.api([])

    for invalid <- ["0", "0.5ms", "-1s", "4294967296ms", "5h", "not-a-time"] do
      assert_raise RuntimeError, ~r/ELECTRIC_SUBSET_STREAM_HOLD_TIME/, fn ->
        read_config.(invalid)
      end
    end
  end

  test "runtime config wires ELECTRIC_MAX_SHAPE_REQUEST_BODY_BYTES and post_shape_requests flag" do
    assert Electric.Config.parse_feature_flags("post_shape_requests") == ["post_shape_requests"]

    assert Electric.Config.parse_feature_flags("full_xid_source_positions, post_shape_requests") ==
             ["full_xid_source_positions", "post_shape_requests"]

    read_config =
      runtime_option("ELECTRIC_MAX_SHAPE_REQUEST_BODY_BYTES", :max_shape_request_body_bytes)

    assert read_config.(nil) == nil
    assert Electric.Config.default(:max_shape_request_body_bytes) == 262_144
    assert read_config.("65536") == 65_536

    assert %{max_shape_request_body_bytes: 65_536} =
             Electric.Application.api(max_shape_request_body_bytes: 65_536)

    original = Application.fetch_env(:electric, :max_shape_request_body_bytes)

    on_exit(fn ->
      case original do
        {:ok, value} -> Application.put_env(:electric, :max_shape_request_body_bytes, value)
        :error -> Application.delete_env(:electric, :max_shape_request_body_bytes)
      end
    end)

    Application.put_env(:electric, :max_shape_request_body_bytes, 131_072)
    assert %{max_shape_request_body_bytes: 131_072} = Electric.Application.api([])

    for invalid <- ["0", "-1", "1.5", "8388609", "not-a-number"] do
      assert_raise RuntimeError, ~r/ELECTRIC_MAX_SHAPE_REQUEST_BODY_BYTES/, fn ->
        read_config.(invalid)
      end
    end
  end

  test "runtime config switches :default_formatter to JsonFormatter when ELECTRIC_LOG_FORMAT=json" do
    original_format = System.get_env("ELECTRIC_LOG_FORMAT")
    original_colors = System.get_env("ELECTRIC_LOG_COLORS")

    on_exit(fn ->
      set_env("ELECTRIC_LOG_FORMAT", original_format)
      set_env("ELECTRIC_LOG_COLORS", original_colors)
    end)

    set_env("ELECTRIC_LOG_FORMAT", nil)
    set_env("ELECTRIC_LOG_COLORS", "true")
    text_cfg = Config.Reader.read!("config/runtime.exs", env: :test, target: Mix.target())

    assert get_in(text_cfg, [:logger, :default_formatter, :format]) ==
             "$time $metadata[$level] $message\n"

    assert get_in(text_cfg, [:logger, :default_formatter, :colors]) == [enabled: true]

    set_env("ELECTRIC_LOG_FORMAT", "json")
    json_cfg = Config.Reader.read!("config/runtime.exs", env: :test, target: Mix.target())

    assert get_in(json_cfg, [:logger, :default_formatter, :format]) ==
             {Electric.Logger.JsonFormatter, :format}

    assert get_in(json_cfg, [:logger, :default_formatter, :colors]) == [enabled: false]

    set_env("ELECTRIC_LOG_FORMAT", "yaml")

    assert_raise RuntimeError, ~r/ELECTRIC_LOG_FORMAT.*invalid log format/, fn ->
      Config.Reader.read!("config/runtime.exs", env: :test, target: Mix.target())
    end
  end

  # Without an exporter, the SDK sampled and recorded every span and dropped it at its end.
  @tag skip: not Electric.telemetry_enabled?()
  test "runtime config disables the tracing SDK when no span is exported" do
    for variable <- ~w(ELECTRIC_OTLP_ENDPOINT DATABASE_URL ELECTRIC_INSECURE ELECTRIC_SECRET) do
      original = System.get_env(variable)
      on_exit(fn -> set_env(variable, original) end)
    end

    set_env("DATABASE_URL", "postgresql://user:password@localhost:5432/db")
    set_env("ELECTRIC_INSECURE", "true")
    set_env("ELECTRIC_SECRET", nil)

    read_config = fn endpoint ->
      set_env("ELECTRIC_OTLP_ENDPOINT", endpoint)

      "config/runtime.exs"
      |> Config.Reader.read!(env: :prod, target: Mix.target())
      |> Keyword.fetch!(:opentelemetry)
    end

    assert Enum.sort(read_config.(nil)) == [processors: [], sdk_disabled: true]
    refute Keyword.has_key?(read_config.("http://localhost:4318"), :sdk_disabled)
  end

  defp runtime_option(variable, key) do
    original = System.get_env(variable)
    on_exit(fn -> set_env(variable, original) end)

    fn value ->
      set_env(variable, value)
      config = Config.Reader.read!("config/runtime.exs", env: :test, target: Mix.target())
      get_in(config, [:electric, key])
    end
  end

  defp set_env(key, nil), do: System.delete_env(key)
  defp set_env(key, value), do: System.put_env(key, value)

  describe "defaults" do
    # want to know what happens without our runtime environment
    # if any of the configuration options are missing defaults
    # then these configuration functions will raise
    setup do
      initial_config = Application.get_all_env(:electric)

      for {key, _} <- initial_config do
        Application.delete_env(:electric, key)
      end

      on_exit(fn ->
        Application.put_all_env([{:electric, initial_config}])
      end)

      [initial_config: initial_config]
    end

    test "api_server/0" do
      Electric.Application.api_server()
    end

    test "api_server/1 maps tcp_read_timeout to a top-level ThousandIsland option" do
      [{Bandit, bandit_opts}] = Electric.Application.api_server(tcp_read_timeout: 180_000)

      assert bandit_opts[:thousand_island_options][:read_timeout] == 180_000

      [{Bandit, default_opts}] = Electric.Application.api_server([])
      refute Keyword.has_key?(default_opts[:thousand_island_options], :read_timeout)
    end

    for {address, ipv6?} <- [{{127, 0, 0, 1}, true}, {{0, 0, 0, 0, 0, 0, 0, 1}, false}] do
      test "api_server/1 listens on #{:inet.ntoa(address)} only, with listen_on_ipv6?: #{ipv6?}" do
        address = unquote(Macro.escape(address))
        opts = [listen_address: address, listen_on_ipv6?: unquote(ipv6?), service_port: 0]

        [server] = Electric.Application.api_server(opts)

        assert {:ok, {^address, _port}} =
                 server |> start_supervised!() |> ThousandIsland.listener_info()

        [{Plug.Cowboy, cowboy_opts}] = Electric.Application.api_server(Plug.Cowboy, opts)
        assert cowboy_opts[:options][:ip] == address
        assert :inet6 in cowboy_opts[:options] == (tuple_size(address) == 8)
      end
    end

    test "prometheus_endpoint/1 listens on every interface, whatever the address of the API" do
      Application.put_env(:electric, :listen_address, {127, 0, 0, 1})
      on_exit(fn -> Application.delete_env(:electric, :listen_address) end)

      assert [{Bandit, metrics_opts}] = Electric.Application.prometheus_endpoint(9090)
      refute Keyword.has_key?(metrics_opts[:thousand_island_options][:transport_options], :ip)

      assert [{Bandit, api_opts}] = Electric.Application.api_server([])
      assert api_opts[:thousand_island_options][:transport_options][:ip] == {127, 0, 0, 1}
    end

    test "api_server/1 applies conn_max_requests to HTTP/1 connections only" do
      [{Bandit, bandit_opts}] = Electric.Application.api_server(tweaks: [conn_max_requests: 50])

      assert bandit_opts[:http_1_options][:max_requests] == 50
      refute Keyword.has_key?(bandit_opts[:http_2_options], :max_requests)

      [{Bandit, default_opts}] = Electric.Application.api_server([])
      refute Keyword.has_key?(default_opts[:http_1_options], :max_requests)
      refute Keyword.has_key?(default_opts[:http_2_options], :max_requests)
    end

    test "api_server/1 applies max_request_line_length to HTTP/1 connections" do
      [{Bandit, bandit_opts}] =
        Electric.Application.api_server(tweaks: [max_request_line_length: 65_536])

      assert bandit_opts[:http_1_options][:max_request_line_length] == 65_536

      [{Bandit, default_opts}] = Electric.Application.api_server([])
      refute Keyword.has_key?(default_opts[:http_1_options], :max_request_line_length)
    end

    @tag :request_value_redaction
    test "api_server/1 suppresses Bandit's formatted exception log when redacting request values" do
      [{Bandit, default_opts}] = Electric.Application.api_server([])
      refute Keyword.has_key?(default_opts, :http_options)

      probe = "sensitive_probe_value"
      {default_resp, default_log} = drive_bandit_error(default_opts, probe)
      assert default_resp =~ "500"
      assert default_log =~ probe

      Application.put_env(:electric, :telemetry_redact_request_values?, true)
      on_exit(fn -> Application.delete_env(:electric, :telemetry_redact_request_values?) end)
      [{Bandit, bandit_opts}] = Electric.Application.api_server([])
      assert bandit_opts[:http_options][:log_exceptions_with_status_codes] == []

      {redacted_resp, redacted_log} = drive_bandit_error(bandit_opts, probe)
      assert redacted_resp =~ "500"
      refute redacted_log =~ probe
      refute redacted_log =~ "controlled error"
    end

    test "api_server/1 limits the HTTP/2 reset-stream rate by default" do
      [{Bandit, default_opts}] = Electric.Application.api_server([])

      assert Keyword.fetch!(default_opts[:http_2_options], :max_reset_stream_rate) ==
               {10_000, 10_000}
    end

    test "api_server/1 applies http2_max_reset_stream_rate when configured" do
      [{Bandit, bandit_opts}] =
        Electric.Application.api_server(tweaks: [http2_max_reset_stream_rate: {500, 10_000}])

      assert bandit_opts[:http_2_options][:max_reset_stream_rate] == {500, 10_000}

      [{Bandit, disabled_opts}] =
        Electric.Application.api_server(tweaks: [http2_max_reset_stream_rate: :disabled])

      assert Keyword.fetch!(disabled_opts[:http_2_options], :max_reset_stream_rate) == nil
    end

    test "configuration/1", ctx do
      Electric.Application.configuration(
        Keyword.take(ctx.initial_config, [:replication_connection_opts])
      )
    end

    test "configuration/1 exposes the curated stack metrics to Prometheus", ctx do
      config =
        Electric.Application.configuration(
          Keyword.take(ctx.initial_config, [:replication_connection_opts])
        )

      assert config[:telemetry_opts][:additional_prometheus_metrics] ==
               Electric.StackSupervisor.Telemetry.prometheus_metrics()
    end

    test "api/0" do
      Electric.Application.api()
    end

    test "api_plug_opts/0" do
      Electric.Application.api_plug_opts()
    end

    test "api_plug_opts/0 keeps the configured secret out of the router options" do
      Application.put_env(:electric, :secret, "configured-secret-value")
      on_exit(fn -> Application.delete_env(:electric, :secret) end)
      router_opts = Electric.Application.api_plug_opts()

      refute inspect(router_opts, limit: :infinity) =~ "configured-secret-value"

      router_opts = Electric.Plug.Router.init(Keyword.put(router_opts, :api, nil))

      gate = fn token ->
        conn =
          Plug.Test.conn(:get, "/v1/shape?table=items")
          |> Plug.Conn.put_req_header("authorization", "Bearer " <> token)

        try do
          Electric.Plug.Router.call(conn, router_opts).status
        catch
          _kind, _reason -> :reached_handler
        end
      end

      assert gate.("configured-secret-value") == :reached_handler
      assert gate.("wrong-secret-value") == 401
    end
  end

  describe "parse_top_process_limit/1" do
    import Electric.Config, only: [parse_top_process_limit: 1]

    test "parses count:<N>" do
      assert {:ok, {:count, 5}} = parse_top_process_limit("count:5")
      assert {:ok, {:count, 100}} = parse_top_process_limit("count:100")
    end

    test "parses mem_percent:<N>" do
      assert {:ok, {:mem_percent, 1}} = parse_top_process_limit("mem_percent:1")
      assert {:ok, {:mem_percent, 50}} = parse_top_process_limit("mem_percent:50")
      assert {:ok, {:mem_percent, 100}} = parse_top_process_limit("mem_percent:100")
    end

    test "rejects count:0 and negative values" do
      assert {:error, "count value must be a positive integer, got: 0"} =
               parse_top_process_limit("count:0")

      assert {:error, "count value must be a positive integer, got: -1"} =
               parse_top_process_limit("count:-1")
    end

    test "rejects mem_percent out of 1..100 range" do
      assert {:error, "mem_percent value must be between 1 and 100, got: 0"} =
               parse_top_process_limit("mem_percent:0")

      assert {:error, "mem_percent value must be between 1 and 100, got: 101"} =
               parse_top_process_limit("mem_percent:101")
    end

    test "rejects non-integer values" do
      assert {:error, "count value must be a positive integer, got: abc"} =
               parse_top_process_limit("count:abc")

      assert {:error, "mem_percent value must be between 1 and 100, got: 3.5"} =
               parse_top_process_limit("mem_percent:3.5")
    end

    test "rejects unknown format" do
      assert {:error, msg} = parse_top_process_limit("foo")
      assert msg =~ "invalid top process limit"
      assert msg =~ "Expected format: count:<N> or mem_percent:<N>"
    end
  end

  describe "parse_http2_max_reset_stream_rate/1" do
    import Electric.Config, only: [parse_http2_max_reset_stream_rate: 1]

    test "parses <count>/<duration>" do
      assert {:ok, {500, 10_000}} = parse_http2_max_reset_stream_rate("500/10s")
      assert {:ok, {50, 1_000}} = parse_http2_max_reset_stream_rate("50/1000ms")
      assert {:ok, {1, 60_000}} = parse_http2_max_reset_stream_rate("1/1m")
    end

    test "accepts disabled" do
      assert {:ok, :disabled} = parse_http2_max_reset_stream_rate("disabled")
      assert {:ok, :disabled} = parse_http2_max_reset_stream_rate("DISABLED")
    end

    test "rejects invalid input" do
      for input <- ["", "500", "0/10s", "-5/10s", "abc/10s", "500/abc", "500/0s", "500/10s/1"] do
        assert {:error, msg} = parse_http2_max_reset_stream_rate(input)
        assert msg =~ "invalid HTTP/2 reset stream rate"
      end
    end
  end

  test "ELECTRIC_SSE_TIMEOUT is a time that a cache and a client can work with" do
    assert Electric.Config.parse_sse_timeout!("5min") == 300_000
    assert Electric.Config.parse_sse_timeout!("2s") == 2_000

    for bad <- ["1999ms", "0", "-5s", "soon", ""] do
      assert_raise Dotenvy.Error, ~r/2 seconds or more/, fn ->
        Electric.Config.parse_sse_timeout!(bad)
      end
    end
  end

  test "sse_timeout reaches the API" do
    assert Electric.Application.api_plug_opts(sse_timeout: 5_000)[:api].sse_timeout == 5_000
    assert Electric.Application.api_plug_opts([])[:api].sse_timeout == 60_000
  end

  describe "validations" do
    test "configuring deprecated FileStorage raises" do
      assert_raise RuntimeError, ~r/FileStorage storage is deprecated/, fn ->
        Electric.Application.configuration(
          storage: {Electric.ShapeCache.FileStorage, storage_dir: "./persistent"}
        )
      end
    end
  end

  describe "tweaks propagation" do
    setup do
      initial_config = Application.get_all_env(:electric)

      for {key, _} <- initial_config do
        Application.delete_env(:electric, key)
      end

      on_exit(fn ->
        Application.put_all_env([{:electric, initial_config}])
      end)

      [initial_config: initial_config]
    end

    test "configuration/1 is accepted by the StackSupervisor options schema", ctx do
      config =
        Electric.Application.configuration(
          Keyword.take(ctx.initial_config, [:replication_connection_opts])
        )

      assert {:ok, _} =
               NimbleOptions.validate(Map.new(config), Electric.StackSupervisor.opts_schema())
    end

    test "consumer_gc_heap_threshold opt is threaded into tweaks", ctx do
      threshold = 209_715_200

      config =
        Electric.Application.configuration(
          Keyword.merge(
            Keyword.take(ctx.initial_config, [:replication_connection_opts]),
            consumer_gc_heap_threshold: threshold
          )
        )

      assert Keyword.fetch!(config[:tweaks], :consumer_gc_heap_threshold) == threshold
    end

    test "subquery_buffer_max_transactions set in the app env reaches the tweaks", ctx do
      # What config/runtime.exs does with ELECTRIC_SUBQUERY_BUFFER_MAX_TRANSACTIONS.
      Application.put_env(:electric, :subquery_buffer_max_transactions, 3)

      config =
        Electric.Application.configuration(
          Keyword.take(ctx.initial_config, [:replication_connection_opts])
        )

      assert Keyword.fetch!(config[:tweaks], :subquery_buffer_max_transactions) == 3
    end

    test "subquery_buffer_max_transactions defaults to 1000 in tweaks", ctx do
      config =
        Electric.Application.configuration(
          Keyword.take(ctx.initial_config, [:replication_connection_opts])
        )

      assert Keyword.fetch!(config[:tweaks], :subquery_buffer_max_transactions) == 1000
    end

    test "consumer_gc_heap_threshold defaults to nil in tweaks", ctx do
      config =
        Electric.Application.configuration(
          Keyword.take(ctx.initial_config, [:replication_connection_opts])
        )

      assert Keyword.fetch!(config[:tweaks], :consumer_gc_heap_threshold) == nil
    end

    test "txn_buffer_max_changes opt is threaded into tweaks", ctx do
      config =
        Electric.Application.configuration(
          Keyword.merge(
            Keyword.take(ctx.initial_config, [:replication_connection_opts]),
            txn_buffer_max_changes: 10
          )
        )

      assert Keyword.fetch!(config[:tweaks], :txn_buffer_max_changes) == 10
    end

    test "txn_buffer_max_changes has a default in tweaks", ctx do
      config =
        Electric.Application.configuration(
          Keyword.take(ctx.initial_config, [:replication_connection_opts])
        )

      assert Keyword.fetch!(config[:tweaks], :txn_buffer_max_changes) == 250_000
    end

    test "the shape log bound opts are threaded into tweaks", ctx do
      config =
        Electric.Application.configuration(
          Keyword.merge(
            Keyword.take(ctx.initial_config, [:replication_connection_opts]),
            shape_log_max_bytes: 4096,
            shape_log_bound_mode: :enforce
          )
        )

      assert Keyword.fetch!(config[:tweaks], :shape_log_max_bytes) == 4096
      assert Keyword.fetch!(config[:tweaks], :shape_log_bound_mode) == :enforce
    end

    test "the shape log bound is off by default and reports when set", ctx do
      config =
        Electric.Application.configuration(
          Keyword.take(ctx.initial_config, [:replication_connection_opts])
        )

      assert Keyword.fetch!(config[:tweaks], :shape_log_max_bytes) == nil
      assert Keyword.fetch!(config[:tweaks], :shape_log_bound_mode) == :report
    end
  end

  describe "transaction size cap" do
    setup do
      initial_config = Application.get_all_env(:electric)

      for {key, _} <- initial_config do
        Application.delete_env(:electric, key)
      end

      on_exit(fn ->
        Application.put_all_env([{:electric, initial_config}])
      end)

      [initial_config: initial_config]
    end

    # Going over the cap drops the replication slot and purges every shape, so a large
    # transaction must not trip it unless an operator asked for one.
    test "is off by default", ctx do
      config =
        Electric.Application.configuration(
          Keyword.take(ctx.initial_config, [:replication_connection_opts])
        )

      assert Keyword.fetch!(config[:replication_opts], :max_txn_size) == nil
    end

    test "is passed through when set", ctx do
      config =
        Electric.Application.configuration(
          Keyword.merge(
            Keyword.take(ctx.initial_config, [:replication_connection_opts]),
            max_txn_size: 5000
          )
        )

      assert Keyword.fetch!(config[:replication_opts], :max_txn_size) == 5000
    end
  end

  describe "disk usage scan period" do
    setup do
      initial_config = Application.get_all_env(:electric)

      for {key, _} <- initial_config do
        Application.delete_env(:electric, key)
      end

      on_exit(fn ->
        Application.put_all_env([{:electric, initial_config}])
      end)

      [initial_config: initial_config]
    end

    test "is threaded into the telemetry options", ctx do
      config =
        Electric.Application.configuration(
          Keyword.merge(
            Keyword.take(ctx.initial_config, [:replication_connection_opts]),
            disk_usage_scan_period: 0
          )
        )

      assert Keyword.fetch!(
               config[:telemetry_opts][:intervals_and_thresholds],
               :disk_usage_scan_period
             ) ==
               0
    end
  end

  describe "replication heartbeat" do
    setup do
      initial_config = Application.get_all_env(:electric)

      for {key, _} <- initial_config do
        Application.delete_env(:electric, key)
      end

      on_exit(fn ->
        Application.put_all_env([{:electric, initial_config}])
      end)

      [initial_config: initial_config]
    end

    test "is off by default", ctx do
      config =
        Electric.Application.configuration(
          Keyword.take(ctx.initial_config, [:replication_connection_opts])
        )

      assert Keyword.fetch!(config[:replication_opts], :replication_heartbeat_interval) == 0
    end

    test "reaches the replication options", ctx do
      config =
        Electric.Application.configuration(
          Keyword.merge(
            Keyword.take(ctx.initial_config, [:replication_connection_opts]),
            replication_idle_timeout: 600_000,
            replication_heartbeat_interval: 150_000
          )
        )

      assert Keyword.fetch!(config[:replication_opts], :replication_heartbeat_interval) ==
               150_000
    end

    test "refuses an interval over half the idle timeout", ctx do
      assert_raise RuntimeError, ~r/ELECTRIC_REPLICATION_HEARTBEAT_INTERVAL/, fn ->
        Electric.Application.configuration(
          Keyword.merge(
            Keyword.take(ctx.initial_config, [:replication_connection_opts]),
            replication_idle_timeout: 600_000,
            replication_heartbeat_interval: 300_001
          )
        )
      end
    end
  end

  describe "parse_insecure!/1" do
    test "resolves recognised and unrecognised non-true values to secure" do
      for value <- ["no", "No", "0", "off", "false", "", "  ", "disabled", "garbage"] do
        refute Electric.Config.parse_insecure!(value), "expected #{inspect(value)} to be secure"
      end
    end

    test "resolves explicit true spellings to insecure" do
      for value <- ["true", "TRUE", "True", " true ", "1", "yes", "on"] do
        assert Electric.Config.parse_insecure!(value), "expected #{inspect(value)} to be insecure"
      end
    end
  end

  describe "parse_postgresql_uri/1 sslmode" do
    test "accepts verify-ca and verify-full" do
      assert {:ok, opts} =
               Electric.Config.parse_postgresql_uri(
                 "postgres://user@localhost/db?sslmode=verify-full"
               )

      assert opts[:sslmode] == :"verify-full"

      assert {:ok, opts} =
               Electric.Config.parse_postgresql_uri(
                 "postgres://user@localhost/db?sslmode=verify-ca"
               )

      assert opts[:sslmode] == :"verify-ca"
    end

    test "names each ignored query option in a warning, and never its value" do
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, opts} =
                   Electric.Config.parse_postgresql_uri(
                     "postgres://user@localhost/db?sslmod=require&password=hunter2"
                   )

          refute Keyword.has_key?(opts, :sslmode)
        end)

      assert log =~ "[warning]"
      assert log =~ ~s("sslmod")
      assert log =~ ~s("password")
      refute log =~ "hunter2"
      refute log =~ "require"
    end

    test "does not warn when sslmode is the only query option" do
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, [_ | _]} =
                   Electric.Config.parse_postgresql_uri(
                     "postgres://user@localhost/db?sslmode=require"
                   )
        end)

      refute log =~ "Ignoring unsupported options"
    end

    test "names a socket directory it ignores because the URL has a host" do
      uri = "postgres://user@localhost/db?host=/tmp/sockets"
      log = ExUnit.CaptureLog.capture_log(fn -> Electric.Config.parse_postgresql_uri(uri) end)
      assert log =~ ~s(Ignoring unsupported options in the database URL query: "host")

      uri = "postgres://user@/db?host=/tmp/sockets&sslmode=disable"
      log = ExUnit.CaptureLog.capture_log(fn -> Electric.Config.parse_postgresql_uri(uri) end)
      refute log =~ "Ignoring unsupported options"
    end

    test "a URL without a password gives options a stack accepts" do
      uri = "postgres://user@/db?host=/tmp/sockets"
      {:ok, opts} = Electric.Config.parse_postgresql_uri(uri)

      # What the stack does with them before it opens a connection
      obfuscated = Electric.Utils.obfuscate_password(opts)
      assert {:ok, _} = NimbleOptions.validate(obfuscated, Electric.connection_opts_schema())
      assert Electric.Utils.deobfuscate_password(obfuscated) == opts
      assert Electric.Utils.obfuscate_password(Map.new(opts)) == Map.new(opts)

      # Postgrex then adds the `PGPASSWORD` variable as it is, set or not
      for password <- [nil, "from the environment"] do
        completed = Keyword.put(opts, :password, password)
        assert Electric.Utils.deobfuscate_password(completed) == completed
      end
    end

    test "still rejects an unknown sslmode" do
      assert {:error, message} =
               Electric.Config.parse_postgresql_uri(
                 "postgres://user@localhost/db?sslmode=yesplease"
               )

      assert message =~ ~s(invalid "sslmode" value)
    end
  end

  describe "parse_postgresql_uri/1 channel_binding" do
    @url_keys [:hostname, :port, :database, :username, :password]

    test "reads libpq's values into options a stack accepts, without a warning" do
      for {value, mode} <- [{"disable", :disable}, {"prefer", :prefer}, {"require", :require}] do
        uri = "postgres://user:pass@localhost/db?sslmode=require&channel_binding=#{value}"

        log =
          ExUnit.CaptureLog.capture_log(fn ->
            assert {:ok, opts} = Electric.Config.parse_postgresql_uri(uri)
            assert [sslmode: :require, channel_binding: ^mode] = Keyword.drop(opts, @url_keys)
            assert {:ok, _} = NimbleOptions.validate(opts, Electric.connection_opts_schema())
          end)

        refute log =~ "Ignoring unsupported options"
      end
    end

    test "leaves the option out when the URL does" do
      uri = "postgres://user@localhost/db?sslmode=require"
      assert {:ok, opts} = Electric.Config.parse_postgresql_uri(uri)
      refute Keyword.has_key?(opts, :channel_binding)
    end

    test "keeps the option for a Unix socket, over which `require` cannot be met" do
      uri = "postgres://user@/db?host=/tmp/sockets&sslmode=disable&channel_binding=require"
      assert {:ok, opts} = Electric.Config.parse_postgresql_uri(uri)
      assert [channel_binding: :require] = Keyword.drop(opts, @url_keys)
    end

    test "rejects an unknown value, with and without a host" do
      for authority <- ["localhost/db?", "/db?host=/tmp/sockets&"], value <- ["", "off"] do
        uri = "postgres://user@#{authority}channel_binding=#{value}"

        assert Electric.Config.parse_postgresql_uri(uri) ==
                 {:error, "invalid \"channel_binding\" value: #{inspect(value)}"}
      end
    end
  end

  defmodule RaisingPlug do
    @behaviour Plug
    def init(opts), do: opts
    def call(conn, _opts), do: raise("controlled error: #{conn.query_string}")
  end

  defp drive_bandit_error(bandit_opts, probe) do
    id = {__MODULE__, make_ref()}

    opts =
      bandit_opts
      |> Keyword.merge(plug: RaisingPlug, port: 0, ip: :loopback, startup_log: false)
      |> Keyword.put(:thousand_island_options, [])

    pid = start_supervised!({Bandit, opts}, id: id)
    {:ok, {_ip, port}} = ThousandIsland.listener_info(pid)

    {response, log} =
      ExUnit.CaptureLog.with_log(fn ->
        {:ok, socket} =
          :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false], 5_000)

        try do
          :ok =
            :gen_tcp.send(
              socket,
              "GET /v1/shape?where=#{probe} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            )

          recv_all(socket, [])
        after
          :gen_tcp.close(socket)
        end
      end)

    :ok = stop_supervised(id)
    {response, log}
  end

  defp recv_all(socket, acc) do
    case :gen_tcp.recv(socket, 0, 5_000) do
      {:ok, chunk} -> recv_all(socket, [chunk | acc])
      {:error, :closed} -> acc |> Enum.reverse() |> IO.iodata_to_binary()
    end
  end
end
