defmodule Electric.Replication.PostgresInterop.FloatText do
  @moduledoc """
  The text Postgres writes for a `real` or a `double precision` under `extra_float_digits = 1`.

  It is the shortest decimal strictly between the midpoints to the two neighbouring floats, the
  nearest one when several are as short. `Float.to_string/1` differs: it accepts a midpoint
  itself (`1.0e23`), always writes a fraction (`1.0`), and knows no single precision.
  """

  import Bitwise

  # An integer cast to a float type keeps its Elixir integer, and the bit syntax converts it.
  @spec float4(number()) :: String.t()
  def float4(value) do
    <<sign::1, exponent::8, fraction::23>> = <<value::float-32>>
    text(sign, exponent, fraction, 23, 6)
  end

  @spec float8(number()) :: String.t()
  def float8(value) do
    <<sign::1, exponent::11, fraction::52>> = <<value::float-64>>
    text(sign, exponent, fraction, 52, 15)
  end

  defp text(1, exponent, fraction, bits, max_digits),
    do: "-" <> text(0, exponent, fraction, bits, max_digits)

  defp text(0, 0, 0, _bits, _max_digits), do: "0"

  defp text(0, exponent, fraction, bits, max_digits) do
    bias = if bits == 23, do: 127, else: 1023
    mantissa = if exponent == 0, do: fraction, else: fraction + (1 <<< bits)
    power = max(exponent, 1) - bias - bits

    # A power of two is twice as close to the float below it as to the one above it.
    below = if fraction == 0 and exponent > 1, do: 1, else: 2

    # Quarters of the last bit, so that both midpoints are integers.
    {scale, denominator} =
      if power >= 2, do: {1 <<< (power - 2), 1}, else: {1, 1 <<< (2 - power)}

    low = (4 * mantissa - below) * scale
    value = 4 * mantissa * scale
    high = (4 * mantissa + 2) * scale

    highest = ceil(:math.log10(mantissa) + power * :math.log10(2)) + 1
    {digits, last_place} = shortest(low, value, high, denominator, highest)
    format(Integer.to_string(digits), last_place, max_digits)
  end

  defp shortest(low, value, high, denominator, place) do
    {factor, unit} =
      if place >= 0,
        do: {1, denominator * 10 ** place},
        else: {10 ** -place, denominator}

    digits = div(value * factor, unit)
    twice_rest = 2 * rem(value * factor, unit)
    down? = digits * unit > low * factor
    up? = (digits + 1) * unit < high * factor
    nearer_up? = twice_rest > unit or (twice_rest == unit and rem(digits, 2) == 1)

    cond do
      up? and (nearer_up? or not down?) -> {digits + 1, place}
      down? -> {digits, place}
      true -> shortest(low, value, high, denominator, place - 1)
    end
  end

  defp format(digits, last_place, max_digits) do
    length = byte_size(digits)
    exponent = length + last_place - 1

    cond do
      exponent < -4 or exponent >= max_digits -> scientific(digits, exponent)
      exponent < 0 -> "0." <> String.duplicate("0", -exponent - 1) <> digits
      last_place >= 0 -> digits <> String.duplicate("0", last_place)
      true -> with_point(digits, exponent + 1)
    end
  end

  defp scientific(digits, exponent) do
    sign = if exponent < 0, do: "-", else: "+"
    exponent = exponent |> abs() |> Integer.to_string() |> String.pad_leading(2, "0")
    with_point(digits, 1) <> "e" <> sign <> exponent
  end

  defp with_point(digits, position) when byte_size(digits) == position, do: digits

  defp with_point(digits, position) do
    {whole, fraction} = String.split_at(digits, position)
    whole <> "." <> fraction
  end
end
