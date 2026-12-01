defmodule Electric.Logger.JsonFormatterTest do
  use ExUnit.Case, async: true

  alias Electric.Logger.JsonFormatter

  @ts {{2026, 11, 27}, {20, 30, 12, 45}}

  describe "format/4" do
    test "maps every OTP and Elixir log level to Cloud Logging severity" do
      expected = [
        debug: "DEBUG",
        info: "INFO",
        notice: "NOTICE",
        warning: "WARNING",
        warn: "WARNING",
        error: "ERROR",
        critical: "CRITICAL",
        alert: "ALERT",
        emergency: "EMERGENCY"
      ]

      for {level, severity} <- expected do
        line =
          JsonFormatter.format(level, "hello", @ts, [])
          |> IO.iodata_to_binary()

        assert String.ends_with?(line, "\n")
        refute line |> String.trim_trailing("\n") |> String.contains?("\n")

        decoded = Jason.decode!(line)
        assert decoded["severity"] == severity
        assert decoded["message"] == "hello"
        assert decoded["time"] == "2026-11-27T20:30:12.045Z"
      end
    end

    test "strips ANSI escape sequences from message and string metadata" do
      ansi_msg = "\e[31mReplicationClient terminating\e[0m"

      line =
        JsonFormatter.format(:error, ansi_msg, @ts, request_id: "\e[33mreq-1\e[0m")
        |> IO.iodata_to_binary()

      decoded = Jason.decode!(line)
      assert decoded["severity"] == "ERROR"
      assert decoded["message"] == "ReplicationClient terminating"
      assert decoded["request_id"] == "req-1"
    end

    test "keeps multiline crash reports as a single valid JSON line" do
      crash =
        "GenServer {Electric.Replication.Client, nil} terminating\n" <>
          "** (stop) {:full_transaction_provenance_unavailable, :noproc}\n" <>
          "    (electric 1.8.0) lib/electric/replication/client.ex:412"

      line =
        JsonFormatter.format(:error, crash, @ts, pid: self(), shape_handle: "123-456")
        |> IO.iodata_to_binary()

      trimmed = String.trim_trailing(line, "\n")
      refute String.contains?(trimmed, "\n")

      decoded = Jason.decode!(trimmed)
      assert decoded["severity"] == "ERROR"
      assert decoded["message"] == crash
      assert decoded["pid"] == inspect(self())
      assert decoded["shape_handle"] == "123-456"
    end

    test "serializes diverse metadata safely without overwriting reserved keys" do
      metadata = [
        pid: self(),
        shape_handle: "h-1",
        request_id: "r-1",
        count: 42,
        ok: true,
        ignored: nil,
        tuple: {:a, 1},
        severity: "OVERRIDE_ATTEMPT",
        message: "OVERRIDE_ATTEMPT",
        time: "OVERRIDE_ATTEMPT"
      ]

      decoded =
        JsonFormatter.format(:warning, "kept", @ts, metadata)
        |> IO.iodata_to_binary()
        |> Jason.decode!()

      assert decoded["severity"] == "WARNING"
      assert decoded["message"] == "kept"
      assert decoded["time"] == "2026-11-27T20:30:12.045Z"
      assert decoded["pid"] == inspect(self())
      assert decoded["shape_handle"] == "h-1"
      assert decoded["request_id"] == "r-1"
      assert decoded["count"] == 42
      assert decoded["ok"] == true
      assert decoded["tuple"] == "{:a, 1}"
      refute Map.has_key?(decoded, "ignored")
    end

    test "falls back cleanly on invalid UTF-8 bytes without raising" do
      bad_bytes = <<0xFF, 0xFE, 0xFD>>

      line =
        JsonFormatter.format(:error, bad_bytes, @ts, shape_handle: bad_bytes)
        |> IO.iodata_to_binary()

      decoded = Jason.decode!(line)
      assert decoded["severity"] == "ERROR"
      assert is_binary(decoded["message"])
      assert decoded["shape_handle"] == inspect(bad_bytes)
    end
  end

  describe "Electric.Config.parse_log_format!/1" do
    test "accepts text and json with whitespace and case normalization" do
      assert Electric.Config.parse_log_format!("text") == :text
      assert Electric.Config.parse_log_format!("json") == :json
      assert Electric.Config.parse_log_format!(" JSON ") == :json
      assert Electric.Config.parse_log_format!("Text") == :text
    end

    test "rejects unknown formats with Dotenvy.Error" do
      assert_raise Dotenvy.Error, ~r/invalid log format/, fn ->
        Electric.Config.parse_log_format!("xml")
      end
    end
  end
end
