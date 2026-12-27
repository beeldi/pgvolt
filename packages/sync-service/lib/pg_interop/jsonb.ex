defmodule PgInterop.Jsonb do
  @moduledoc false

  # jsonb compares containers by size first, then in storage order. An empty
  # array sorts before even a scalar null. SQL NULL is handled by the array.
  def compare(left, right) do
    compare_values(decode(left), decode(right))
  end

  defp decode(text) do
    {value, _, ""} = :json.decode(text, nil, %{integer: &number/1, float: &number/1})
    value
  end

  defp number(text), do: Decimal.new(text, max_digits: 147_455, max_exponent: 131_072)

  defp rank([]), do: 0
  defp rank(:null), do: 1
  defp rank(value) when is_binary(value), do: 2
  defp rank(%Decimal{}), do: 3
  defp rank(value) when is_boolean(value), do: 4
  defp rank(value) when is_list(value), do: 5
  defp rank(value) when is_map(value), do: 6

  defp compare_values(%Decimal{} = a, %Decimal{} = b), do: Decimal.compare(a, b)

  defp compare_values(a, b) when is_list(a) and is_list(b) do
    with :eq <- order(length(a), length(b)), do: compare_items(a, b)
  end

  defp compare_values(a, b) when is_non_struct_map(a) and is_non_struct_map(b) do
    with :eq <- order(map_size(a), map_size(b)), do: compare_items(fields(a), fields(b))
  end

  defp compare_values(a, b) do
    with :eq <- order(rank(a), rank(b)), do: order(a, b)
  end

  defp fields(value) do
    value
    |> Enum.sort_by(fn {key, _} -> {byte_size(key), key} end)
    |> Enum.flat_map(fn {key, item} -> [key, item] end)
  end

  defp compare_items([], []), do: :eq

  defp compare_items([a | left], [b | right]) do
    with :eq <- compare_values(a, b), do: compare_items(left, right)
  end

  defp order(a, b) when a < b, do: :lt
  defp order(a, b) when a > b, do: :gt
  defp order(_, _), do: :eq
end
