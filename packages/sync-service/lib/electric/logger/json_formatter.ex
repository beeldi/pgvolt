defmodule Electric.Logger.JsonFormatter do
  @moduledoc """
  Single-line JSON formatter for Elixir's `:default_formatter`.

  Emits GCP Cloud Logging compatible structured entries with a top-level
  `"severity"` field so Elixir warnings and errors land at native Cloud Logging
  severities instead of plaintext `DEFAULT`.
  """

  @ansi_regex ~r/\e\[[0-9;?]*[ -\/]*[@-~]/

  @spec format(Logger.level(), Logger.message(), Logger.Formatter.date_time_ms(), keyword()) ::
          iodata()
  def format(level, message, timestamp, metadata) do
    severity = severity_for(level)
    clean_message = message |> safe_to_string() |> strip_ansi()

    payload =
      metadata
      |> serialize_metadata()
      |> Map.merge(%{
        "severity" => severity,
        "message" => clean_message,
        "time" => format_timestamp(timestamp)
      })

    [Jason.encode_to_iodata!(payload), "\n"]
  rescue
    error ->
      fallback = %{
        "severity" => severity_for(level),
        "message" => safe_inspect(message),
        "formatter_error" => Exception.message(error)
      }

      [Jason.encode_to_iodata!(fallback), "\n"]
  end

  @spec severity_for(Logger.level()) :: String.t()
  def severity_for(:debug), do: "DEBUG"
  def severity_for(:info), do: "INFO"
  def severity_for(:notice), do: "NOTICE"
  def severity_for(:warning), do: "WARNING"
  def severity_for(:warn), do: "WARNING"
  def severity_for(:error), do: "ERROR"
  def severity_for(:critical), do: "CRITICAL"
  def severity_for(:alert), do: "ALERT"
  def severity_for(:emergency), do: "EMERGENCY"
  def severity_for(_other), do: "DEFAULT"

  defp strip_ansi(text), do: Regex.replace(@ansi_regex, text, "")

  defp safe_to_string(message) do
    text = IO.chardata_to_string(message)
    if String.valid?(text), do: text, else: safe_inspect(message)
  rescue
    _ -> safe_inspect(message)
  end

  defp safe_inspect(term) do
    inspect(term, printable_limit: :infinity, limit: 50)
  end

  defp format_timestamp({{year, month, day}, {hour, minute, second, millisecond}}) do
    [
      pad4(year),
      "-",
      pad2(month),
      "-",
      pad2(day),
      "T",
      pad2(hour),
      ":",
      pad2(minute),
      ":",
      pad2(second),
      ".",
      pad3(millisecond),
      "Z"
    ]
    |> IO.iodata_to_binary()
  end

  defp format_timestamp(_other), do: DateTime.utc_now() |> DateTime.to_iso8601()

  defp pad2(int), do: int |> Integer.to_string() |> String.pad_leading(2, "0")
  defp pad3(int), do: int |> Integer.to_string() |> String.pad_leading(3, "0")
  defp pad4(int), do: int |> Integer.to_string() |> String.pad_leading(4, "0")

  defp serialize_metadata(metadata) when is_list(metadata) do
    Enum.reduce(metadata, %{}, fn
      {_key, nil}, acc ->
        acc

      {key, value}, acc ->
        Map.put(acc, to_string(key), serialize_value(value))

      _, acc ->
        acc
    end)
  end

  defp serialize_metadata(_other), do: %{}

  defp serialize_value(value) when is_boolean(value) or is_integer(value) or is_float(value),
    do: value

  defp serialize_value(value) when is_binary(value) do
    if String.valid?(value), do: strip_ansi(value), else: safe_inspect(value)
  end

  defp serialize_value(value) when is_atom(value), do: Atom.to_string(value)
  defp serialize_value(value), do: safe_inspect(value)
end
