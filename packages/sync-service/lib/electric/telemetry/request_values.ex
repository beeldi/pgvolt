defmodule Electric.Telemetry.RequestValues do
  @moduledoc false

  def enabled?, do: Electric.Config.get_env(:telemetry_redact_request_values?)

  def summary(prefix, value) do
    %{"#{prefix}.present" => not is_nil(value), "#{prefix}.bytes" => bytes(value)}
  end

  def bytes(nil), do: 0
  def bytes(value) when is_binary(value), do: byte_size(value)
  def bytes(value), do: :erlang.external_size(value)

  def query_summary(query_string), do: "#{byte_size(query_string)} bytes"

  def error_type(%module{}, _kind), do: Atom.to_string(module)
  def error_type(_reason, kind), do: Atom.to_string(kind)

  def inspect_error(reason) do
    if enabled?(), do: Atom.to_string(tag(reason)), else: inspect(reason)
  end

  def error_message(exception) do
    if enabled?(), do: error_type(exception, :error), else: Exception.message(exception)
  end

  def format_error(kind, reason, stacktrace \\ []) do
    if enabled?(),
      do: error_type(reason, kind),
      else: Exception.format(kind, reason, stacktrace)
  end

  def exit_reason(reason) do
    if enabled?(), do: exit_tag(reason), else: reason
  end

  # The atom that names a term: the module of a struct, the tag of a tuple or an atom itself.
  def tag(%module{}), do: module
  def tag(term) when is_atom(term), do: term
  def tag(term) when is_tuple(term) and is_atom(elem(term, 0)), do: elem(term, 0)
  def tag(_term), do: :error

  # A stacktrace entry can carry the arguments passed to a function.
  def stacktrace_without_args(stacktrace), do: Enum.flat_map(stacktrace, &entry_without_args/1)

  defp exit_tag({:shutdown, _detail} = reason), do: reason

  defp exit_tag({error, stacktrace}) when is_list(stacktrace),
    do: {tag(error), stacktrace_without_args(stacktrace)}

  defp exit_tag({reason, {module, function, args}}) when is_list(args),
    do: {exit_tag(reason), {module, function, length(args)}}

  defp exit_tag(reason), do: tag(reason)

  defp entry_without_args({module, function, args, location}),
    do: [{module, function, arity(args), Keyword.take(location, [:file, :line])}]

  defp entry_without_args({function, args, location}),
    do: [{function, arity(args), Keyword.take(location, [:file, :line])}]

  defp entry_without_args(_entry), do: []

  defp arity(args) when is_list(args), do: length(args)
  defp arity(arity), do: arity
end
