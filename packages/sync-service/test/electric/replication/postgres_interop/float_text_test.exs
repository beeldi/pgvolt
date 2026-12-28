defmodule Electric.Replication.PostgresInterop.FloatTextTest do
  use ExUnit.Case, async: true

  alias Electric.Replication.PostgresInterop.FloatText

  # Expectations read off PostgreSQL 17.5 with `extra_float_digits = 1`.
  for {value, text} <- [
        {0, "0"},
        {-0.0, "-0"},
        {999_999_999_999_999, "999999999999999"},
        {9_007_199_254_740_993, "9.007199254740992e+15"},
        {123.25, "123.25"},
        {0.0001, "0.0001"},
        {0.00001, "1e-05"},
        {-1.5e-7, "-1.5e-07"},
        # `1e23` is exactly halfway between two doubles, and Postgres never writes a midpoint.
        {1.0e23, "9.999999999999999e+22"},
        {5.0e-324, "5e-324"},
        {1.7976931348623157e308, "1.7976931348623157e+308"}
      ] do
    test "writes the double #{value} as #{text}" do
      assert FloatText.float8(unquote(value)) == unquote(text)
    end
  end

  for {value, text} <- [
        {999_999, "999999"},
        {16_777_217, "1.6777216e+07"},
        {0.1, "0.1"},
        {1.5e10, "1.5000001e+10"},
        # A power of two, twice as close to the float below it as to the one above.
        {:math.pow(2, -96), "1.2621775e-29"},
        {3.4028234663852886e38, "3.4028235e+38"}
      ] do
    test "writes the real #{value} as #{text}" do
      assert FloatText.float4(unquote(value)) == unquote(text)
    end
  end
end
