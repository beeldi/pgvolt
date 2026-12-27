defmodule Electric.Replication.PostgresInterop.Casting do
  @int2_range -32768..32767
  @int4_range -2_147_483_648..2_147_483_647
  @int8_range -9_223_372_036_854_775_808..9_223_372_036_854_775_807

  defguard is_pg_int2(x) when is_integer(x) and x in @int2_range
  defguard is_pg_int4(x) when is_integer(x) and x in @int4_range
  defguard is_pg_int8(x) when is_integer(x) and x in @int8_range

  def values_distinct?(nil, nil, _), do: false
  def values_distinct?(v1, v2, _) when is_nil(v1) or is_nil(v2), do: true
  def values_distinct?(_, _, plain_comparison), do: plain_comparison

  def values_not_distinct?(v1, v2, plain_comparison),
    do: not values_distinct?(v1, v2, plain_comparison)

  def parse_int2(input) do
    case input |> String.trim() |> String.to_integer() do
      x when is_pg_int2(x) -> x
    end
  end

  def parse_int4(input) do
    case input |> String.trim() |> String.to_integer() do
      x when is_pg_int4(x) -> x
    end
  end

  def parse_int8(input) do
    case input |> String.trim() |> String.to_integer() do
      x when is_pg_int8(x) -> x
    end
  end

  def parse_float8(input) do
    case input |> String.trim() |> Float.parse() do
      {value, ""} -> value
    end
  end

  def numeric_precision_exceeded?(input) do
    [mantissa | _] = :binary.split(input, ["e", "E"])

    digits = :binary.replace(mantissa, ["+", "-", "."], "", [:global])

    byte_size(String.trim(digits, "0")) > 15 and
      Regex.match?(~r/\A[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?\z/, input)
  end

  # A nonzero numeric that underflows a float must not share zero's index key.
  def parse_numeric(input), do: input |> parse_float8() |> unsign_numeric_zero(input)

  def unsign_numeric_zero(value, input) when value == 0 do
    if nonzero_mantissa?(input) do
      {:ok, decimal} = Electric.Replication.Eval.SublinkKey.numeric(input)
      decimal
    else
      0.0
    end
  end

  def unsign_numeric_zero(value, _input), do: value

  def compare_numeric(left, right), do: Decimal.compare(decimal(left), decimal(right))

  # Only an underflow takes this path. Return to the usual representation
  # if the result fits, so a computed constant has the same index key as a row.
  def decimal_arithmetic(op, args) do
    result =
      case {op, args} do
        {~s|"+"|, [x]} -> x
        {~s|"-"|, [x]} -> Decimal.negate(x)
        {~s|"@"|, [x]} -> Decimal.abs(x)
        {~s|"+"|, [x, y]} -> Decimal.add(decimal(x), decimal(y))
        {~s|"-"|, [x, y]} -> Decimal.sub(decimal(x), decimal(y))
        {~s|"*"|, [x, y]} -> Decimal.mult(decimal(x), decimal(y))
      end

    result |> Decimal.to_string() |> parse_numeric()
  end

  defp decimal(%Decimal{} = value), do: value
  defp decimal(value) when is_float(value), do: Decimal.from_float(value)
  defp decimal(value), do: Decimal.new(value)

  defp nonzero_mantissa?(<<digit, _::binary>>) when digit in ?1..?9, do: true
  defp nonzero_mantissa?(<<exponent, _::binary>>) when exponent in [?e, ?E], do: false
  defp nonzero_mantissa?(<<_, rest::binary>>), do: nonzero_mantissa?(rest)
  defp nonzero_mantissa?(<<>>), do: false

  # `real` is IEEE single precision. Parsing it as a float8 leaves the double's
  # extra mantissa bits, so `0.1::float4` compared equal to `0.1::float8` where
  # Postgres calls them distinct. Round-trip through a 32-bit float to drop them.
  def parse_float4(input), do: narrow_float4(parse_float8(input))

  def narrow_float4(value) do
    <<narrowed::float-32>> = <<value::float-32>>
    if narrowed == 0 and value != 0, do: raise(ArithmeticError)
    narrowed
  end

  def numeric_literal_text(literal) do
    decimal = literal |> String.replace("_", "") |> Decimal.new()
    if decimal.exp < -16_383 or decimal.exp > 131_071, do: raise(ArithmeticError)
    decimal = if decimal.coef == 0, do: %{decimal | sign: 1}, else: decimal
    Decimal.to_string(decimal, :normal)
  end

  @true_inputs ~w|t tr tru true y ye yes on 1|
  @false_inputs ~w|f fa fal fals false n no of off 0|

  def parse_bool(input) do
    case input |> String.trim() |> String.downcase() do
      x when x in @true_inputs -> true
      x when x in @false_inputs -> false
    end
  end

  def parse_uuid(maybe_uuid) do
    {:ok, value} = Ecto.UUID.dump(maybe_uuid)
    value
  end

  def uuid_to_string(maybe_uuid) do
    {:ok, uuid} = Ecto.UUID.cast(maybe_uuid)
    uuid
  end

  def parse_date("epoch"), do: Date.from_iso8601!("1970-01-01")

  def parse_date(maybe_date) do
    case Date.from_iso8601!(String.trim(maybe_date)) do
      # PG doesn't support years <= 0, so neither do we
      %Date{year: year} = date when year > 0 -> date
    end
  end

  def parse_time(maybe_time) do
    trimmed = maybe_time |> String.trim() |> String.upcase()

    case String.split_at(trimmed, -2) do
      {time, meridiem} when meridiem in ["AM", "PM"] ->
        time |> parse_clock_time() |> shift_to_24_hour(meridiem)

      _ ->
        parse_clock_time(trimmed)
    end
  end

  defp parse_clock_time(time) do
    case time |> String.trim() |> String.split(":") do
      [hour, minute] -> Time.from_iso8601!("#{pad_hour(hour)}:#{minute}:00")
      [hour | rest] -> Time.from_iso8601!(Enum.join([pad_hour(hour) | rest], ":"))
    end
  end

  defp pad_hour(hour), do: String.pad_leading(hour, 2, "0")

  defp shift_to_24_hour(%Time{hour: 0} = time, "AM"), do: time
  defp shift_to_24_hour(%Time{hour: 0} = time, "PM"), do: Time.add(time, 12, :hour)
  defp shift_to_24_hour(%Time{hour: 12} = time, "AM"), do: %{time | hour: 0}
  defp shift_to_24_hour(%Time{hour: hour} = time, "AM") when hour in 1..11, do: time
  defp shift_to_24_hour(%Time{hour: 12} = time, "PM"), do: time

  defp shift_to_24_hour(%Time{hour: hour} = time, "PM") when hour in 1..11,
    do: Time.add(time, 12, :hour)

  def parse_timestamp("epoch"), do: DateTime.from_unix!(0) |> DateTime.to_naive()

  def parse_timestamp(maybe_timestamp) do
    NaiveDateTime.from_iso8601!(maybe_timestamp)
  end

  def parse_timestamptz("epoch"), do: DateTime.from_unix!(0) |> DateTime.to_naive()

  def parse_timestamptz(maybe_timestamp) do
    {:ok, datetime, _} = DateTime.from_iso8601(maybe_timestamp)
    datetime
  end

  @like_step_budget 1_000_000

  @doc """
  LIKE function from SQL. Case sensitive by default.

  ## Examples

      iex> like?("hello", "hell_")
      true

      iex> like?("helloo", "hell_")
      false

      iex> like?("helloo", "%o_")
      true

      iex> like?("HELLO", "hello")
      false

      iex> like?("HELLO", "hello", true)
      true
  """
  def like?(text, pattern, ignore_case? \\ false)
      when is_binary(text) and is_binary(pattern) and is_boolean(ignore_case?) do
    case compile_like_pattern(pattern, ignore_case?) do
      # A pattern ending mid-escape has nothing to make literal; answer false rather than raise so
      # neither side of the shape reads it as a match.
      :no_match ->
        false

      {:exact, segment} ->
        match_segment_exact?(text, segment, ignore_case?)

      {:wildcard, prefix, middles, suffix} ->
        with {:ok, rest} <- match_segment_prefix(text, prefix, ignore_case?),
             folded = if(ignore_case? and middles != [], do: ascii_downcase_bytes(rest)),
             steps = byte_size(rest) + @like_step_budget,
             {:ok, rest} <- match_middle_segments(rest, middles, ignore_case?, folded, steps) do
          match_segment_suffix?(rest, suffix, ignore_case?)
        else
          :nomatch -> false
        end
    end
  end

  # Parse a SQL LIKE/ILIKE pattern in one pass into `%`-delimited segments.
  # Adjacent `%` wildcards collapse; `\` escapes the next codepoint; a trailing lone `\` yields
  # `:no_match`. Each segment is `{tokens, codepoint_len}` where tokens are coalesced literals
  # and `{:skip, n}` runs of `_`. Because `%` matches any run of codepoints, greedy left-to-right
  # matching of middle segments followed by a suffix check is equivalent to full backtracking
  # without exponential blowup on patterns like `%a%a%...%c`.
  defp compile_like_pattern(pattern, ignore_case?) do
    case parse_like_segments(pattern, ignore_case?, [], 0, [], false) do
      :no_match ->
        :no_match

      {:exact, segment} ->
        {:exact, segment}

      {:wildcard, [prefix | rest]} ->
        {middles, suffix} = split_last(rest)
        middles = Enum.reject(middles, fn {tokens, _len} -> tokens == [] end)
        {:wildcard, prefix, middles, suffix}
    end
  end

  defp parse_like_segments(<<>>, ignore_case?, cur, len, segments, seen_pct?) do
    segment = finalize_like_segment(cur, len, ignore_case?)

    if seen_pct? do
      {:wildcard, Enum.reverse([segment | segments])}
    else
      {:exact, segment}
    end
  end

  defp parse_like_segments(<<?\\>>, _ignore_case?, _cur, _len, _segments, _seen_pct?),
    do: :no_match

  defp parse_like_segments(
         <<?\\, char::utf8, rest::binary>>,
         ignore_case?,
         cur,
         len,
         segments,
         seen_pct?
       ) do
    parse_like_segments(
      rest,
      ignore_case?,
      push_literal(cur, char, ignore_case?),
      len + 1,
      segments,
      seen_pct?
    )
  end

  defp parse_like_segments(<<?%, rest::binary>>, ignore_case?, cur, len, segments, _seen_pct?) do
    rest = skip_percents(rest)
    segment = finalize_like_segment(cur, len, ignore_case?)
    parse_like_segments(rest, ignore_case?, [], 0, [segment | segments], true)
  end

  defp parse_like_segments(<<?_, rest::binary>>, ignore_case?, cur, len, segments, seen_pct?) do
    parse_like_segments(rest, ignore_case?, push_skip(cur), len + 1, segments, seen_pct?)
  end

  defp parse_like_segments(
         <<char::utf8, rest::binary>>,
         ignore_case?,
         cur,
         len,
         segments,
         seen_pct?
       ) do
    parse_like_segments(
      rest,
      ignore_case?,
      push_literal(cur, char, ignore_case?),
      len + 1,
      segments,
      seen_pct?
    )
  end

  defp skip_percents(<<?%, rest::binary>>), do: skip_percents(rest)
  defp skip_percents(rest), do: rest

  defp push_skip([{:skip, n} | rest]), do: [{:skip, n + 1} | rest]
  defp push_skip(cur), do: [{:skip, 1} | cur]

  defp push_literal([{:lit, chars} | rest], char, false), do: [{:lit, [char | chars]} | rest]
  defp push_literal(cur, char, false), do: [{:lit, [char]} | cur]

  defp push_literal([{:ascii, bytes} | rest], char, true) when char < 128,
    do: [{:ascii, [ascii_downcase_byte(char) | bytes]} | rest]

  defp push_literal(cur, char, true) when char < 128,
    do: [{:ascii, [ascii_downcase_byte(char)]} | cur]

  defp push_literal(cur, char, true),
    do: [{:ci_cp, String.downcase(<<char::utf8>>)} | cur]

  defp finalize_like_segment(cur, len, _ignore_case?) do
    tokens =
      cur
      |> Enum.reverse()
      |> Enum.map(fn
        {:lit, chars} -> {:bin, chars |> Enum.reverse() |> List.to_string()}
        {:ascii, bytes} -> {:ci_bin, bytes |> Enum.reverse() |> :erlang.list_to_binary()}
        other -> other
      end)

    {tokens, len}
  end

  defp split_last([last]), do: {[], last}

  defp split_last([head | tail]) do
    {init, last} = split_last(tail)
    {[head | init], last}
  end

  defp match_segment_exact?(text, {tokens, _len}, ignore_case?) do
    case match_tokens_prefix(text, tokens, ignore_case?) do
      {:ok, <<>>} -> true
      _ -> false
    end
  end

  defp match_segment_prefix(text, {[], 0}, _ignore_case?), do: {:ok, text}

  defp match_segment_prefix(text, {tokens, _len}, ignore_case?),
    do: match_tokens_prefix(text, tokens, ignore_case?)

  defp match_tokens_prefix(rest, [], _ignore_case?), do: {:ok, rest}

  defp match_tokens_prefix(text, [{:bin, bin} | tokens], false) do
    case text do
      <<^bin::binary, rest::binary>> -> match_tokens_prefix(rest, tokens, false)
      _ -> :nomatch
    end
  end

  defp match_tokens_prefix(text, [{:ci_bin, lower_bin} | tokens], true) do
    size = byte_size(lower_bin)

    if byte_size(text) >= size and
         ascii_ci_prefix_equal?(text, lower_bin, 0, size) do
      match_tokens_prefix(binary_part(text, size, byte_size(text) - size), tokens, true)
    else
      :nomatch
    end
  end

  defp match_tokens_prefix(<<cp::utf8, rest::binary>>, [{:ci_cp, lower_str} | tokens], true) do
    if cp >= 128 and String.downcase(<<cp::utf8>>) == lower_str do
      match_tokens_prefix(rest, tokens, true)
    else
      :nomatch
    end
  end

  defp match_tokens_prefix(<<>>, [{:ci_cp, _} | _], true), do: :nomatch

  defp match_tokens_prefix(text, [{:skip, n} | tokens], ignore_case?) do
    case drop_codepoints(text, n) do
      {:ok, rest} -> match_tokens_prefix(rest, tokens, ignore_case?)
      :nomatch -> :nomatch
    end
  end

  defp match_middle_segments(rest, [], _ignore_case?, _folded, _steps), do: {:ok, rest}

  defp match_middle_segments(rest, [segment | tail], ignore_case?, folded, steps) do
    case find_segment_earliest(rest, segment, ignore_case?, folded, steps) do
      {:ok, next_rest} ->
        match_middle_segments(next_rest, tail, ignore_case?, folded, steps)

      {:ok, next_rest, steps} ->
        match_middle_segments(next_rest, tail, ignore_case?, folded, steps)

      :nomatch ->
        :nomatch
    end
  end

  defp find_segment_earliest(text, {[{:skip, n}], _len}, _ignore_case?, _folded, _steps) do
    drop_codepoints(text, n)
  end

  defp find_segment_earliest(text, {[{:bin, bin}], _len}, false, _folded, _steps) do
    case :binary.match(text, bin) do
      {pos, len} ->
        after_pos = pos + len
        {:ok, binary_part(text, after_pos, byte_size(text) - after_pos)}

      :nomatch ->
        :nomatch
    end
  end

  defp find_segment_earliest(text, {[{:bin, bin} | rest_tokens], _len}, false, _folded, steps) do
    find_anchored_binary(text, bin, rest_tokens, 0, steps)
  end

  defp find_segment_earliest(
         text,
         {[{:skip, n}, {:bin, bin} | rest_tokens], _len},
         false,
         _folded,
         steps
       ) do
    case drop_codepoints(text, n) do
      {:ok, after_skip} -> find_anchored_binary(after_skip, bin, rest_tokens, 0, steps)
      :nomatch -> :nomatch
    end
  end

  defp find_segment_earliest(text, {[{:ci_bin, lower_bin}], _len}, true, folded, _steps) do
    case :binary.match(folded_suffix(folded, text), lower_bin) do
      {pos, len} ->
        after_pos = pos + len
        {:ok, binary_part(text, after_pos, byte_size(text) - after_pos)}

      :nomatch ->
        :nomatch
    end
  end

  defp find_segment_earliest(
         text,
         {[{:ci_bin, lower_bin} | rest_tokens], _len},
         true,
         folded,
         steps
       ) do
    find_anchored_ci_binary(text, folded_suffix(folded, text), lower_bin, rest_tokens, 0, steps)
  end

  defp find_segment_earliest(
         text,
         {[{:skip, n}, {:ci_bin, lower_bin} | rest_tokens], _len},
         true,
         folded,
         steps
       ) do
    case drop_codepoints(text, n) do
      {:ok, after_skip} ->
        find_anchored_ci_binary(
          after_skip,
          folded_suffix(folded, after_skip),
          lower_bin,
          rest_tokens,
          0,
          steps
        )

      :nomatch ->
        :nomatch
    end
  end

  defp find_segment_earliest(text, {tokens, _len}, ignore_case?, _folded, steps) do
    scan_codepoints_for_tokens(text, tokens, ignore_case?, steps)
  end

  # Every remainder is a suffix of the text `folded` was made from, and folding keeps byte offsets.
  defp folded_suffix(folded, text),
    do: binary_part(folded, byte_size(folded) - byte_size(text), byte_size(text))

  defp find_anchored_binary(text, bin, rest_tokens, start, steps) do
    text_size = byte_size(text)

    if start + byte_size(bin) > text_size do
      :nomatch
    else
      case :binary.match(text, bin, scope: {start, text_size - start}) do
        {pos, len} ->
          after_pos = pos + len
          tail = binary_part(text, after_pos, text_size - after_pos)

          case walk_tokens(tail, rest_tokens, false, steps) do
            {:ok, remaining, steps} -> {:ok, remaining, steps}
            {:nomatch, steps} -> find_anchored_binary(text, bin, rest_tokens, pos + 1, steps)
          end

        :nomatch ->
          :nomatch
      end
    end
  end

  defp find_anchored_ci_binary(text, lowered_text, lower_bin, rest_tokens, start, steps) do
    text_size = byte_size(text)

    if start + byte_size(lower_bin) > text_size do
      :nomatch
    else
      case :binary.match(lowered_text, lower_bin, scope: {start, text_size - start}) do
        {pos, len} ->
          after_pos = pos + len
          tail = binary_part(text, after_pos, text_size - after_pos)

          case walk_tokens(tail, rest_tokens, true, steps) do
            {:ok, remaining, steps} ->
              {:ok, remaining, steps}

            {:nomatch, steps} ->
              find_anchored_ci_binary(text, lowered_text, lower_bin, rest_tokens, pos + 1, steps)
          end

        :nomatch ->
          :nomatch
      end
    end
  end

  defp scan_codepoints_for_tokens(text, tokens, ignore_case?, steps) do
    case walk_tokens(text, tokens, ignore_case?, steps) do
      {:ok, remaining, steps} ->
        {:ok, remaining, steps}

      {:nomatch, steps} ->
        case text do
          <<_cp::utf8, next::binary>> ->
            scan_codepoints_for_tokens(next, tokens, ignore_case?, steps)

          <<>> ->
            :nomatch
        end
    end
  end

  defp walk_tokens(_text, _tokens, _ignore_case?, steps) when steps < 0,
    do: raise(ArgumentError, "the LIKE pattern takes too many steps to match this text")

  defp walk_tokens(text, [], _ignore_case?, steps), do: {:ok, text, steps}

  defp walk_tokens(text, [token | tokens], ignore_case?, steps) do
    case match_tokens_prefix(text, [token], ignore_case?) do
      {:ok, rest} -> walk_tokens(rest, tokens, ignore_case?, steps - token_steps(token))
      :nomatch -> {:nomatch, steps - token_steps(token)}
    end
  end

  defp token_steps({:skip, n}), do: n
  defp token_steps({:ci_cp, _}), do: 1
  defp token_steps({_, bin}), do: byte_size(bin)

  defp match_segment_suffix?(_text, {[], 0}, _ignore_case?), do: true

  defp match_segment_suffix?(text, {[{:bin, bin}], _len}, false) do
    bin_size = byte_size(bin)
    text_size = byte_size(text)
    text_size >= bin_size and binary_part(text, text_size - bin_size, bin_size) == bin
  end

  defp match_segment_suffix?(text, {[{:ci_bin, lower_bin}], _len}, true) do
    bin_size = byte_size(lower_bin)
    text_size = byte_size(text)

    text_size >= bin_size and
      ascii_ci_prefix_equal?(
        binary_part(text, text_size - bin_size, bin_size),
        lower_bin,
        0,
        bin_size
      )
  end

  defp match_segment_suffix?(text, {tokens, len}, ignore_case?) do
    case trailing_codepoints_slice(text, len) do
      {:ok, tail} -> match_segment_exact?(tail, {tokens, len}, ignore_case?)
      :nomatch -> false
    end
  end

  # Two-cursor UTF-8 window: advances `lead` by `n` codepoints, then steps `lead` and `lag`
  # together until `lead` reaches the end of the binary, yielding the exact last `n` codepoints
  # in O(byte_size(text)) time and O(1) memory.
  defp trailing_codepoints_slice(text, n) do
    case drop_codepoints(text, n) do
      {:ok, lead} -> {:ok, advance_window(lead, text)}
      :nomatch -> :nomatch
    end
  end

  defp advance_window(<<>>, lag), do: lag

  defp advance_window(<<_::utf8, lead::binary>>, <<_::utf8, lag::binary>>),
    do: advance_window(lead, lag)

  defp drop_codepoints(text, 0), do: {:ok, text}
  defp drop_codepoints(<<_::utf8, rest::binary>>, n), do: drop_codepoints(rest, n - 1)
  defp drop_codepoints(<<>>, _n), do: :nomatch

  defp ascii_ci_prefix_equal?(_text, _lower_bin, size, size), do: true

  defp ascii_ci_prefix_equal?(text, lower_bin, idx, size) do
    if ascii_downcase_byte(:binary.at(text, idx)) == :binary.at(lower_bin, idx) do
      ascii_ci_prefix_equal?(text, lower_bin, idx + 1, size)
    else
      false
    end
  end

  defp ascii_downcase_byte(b) when b >= ?A and b <= ?Z, do: b + 32
  defp ascii_downcase_byte(b), do: b

  # Folding only ASCII A-Z preserves every byte offset and UTF-8 codepoint boundary
  # (multibyte UTF-8 sequences use bytes >= 0x80 exclusively).
  defp ascii_downcase_bytes(bin) do
    for <<b <- bin>>, into: <<>>, do: <<ascii_downcase_byte(b)>>
  end

  def ilike?(text, pattern), do: like?(text, pattern, true)

  @doc """
  The Postgres OR operator, which has some specific behaviour when
  comparing NULLs with booleans.

  ## Examples

      iex> pg_or(true, false)
      true

      iex> pg_or(false, false)
      false

      iex> pg_or(nil, true)
      true

      iex> pg_or(nil, false)
      nil

      iex> pg_or(nil, nil)
      nil
  """
  @spec pg_or(boolean() | nil, boolean() | nil) :: boolean() | nil
  def pg_or(a, b)
  def pg_or(nil, true), do: true
  def pg_or(nil, _), do: nil
  def pg_or(true, nil), do: true
  def pg_or(_, nil), do: nil
  def pg_or(a, b), do: Kernel.or(a, b)

  @doc """
  Orders two rows given whether their first pair is equal, how that pair orders,
  and how the pairs after it do.

  ## Examples

      iex> row_order(true, false, true)
      true

      iex> row_order(false, true, false)
      true

      iex> row_order(nil, nil, true)
      nil
  """
  @spec row_order(boolean() | nil, boolean() | nil, boolean() | nil) :: boolean() | nil
  def row_order(equal, first, rest), do: if(equal, do: rest, else: first)

  @doc """
  The Postgres AND operator, which has some specific behaviour when
  comparing NULLs with booleans.

  ## Examples

      iex> pg_and(true, true)
      true

      iex> pg_and(true, false)
      false

      iex> pg_and(false, false)
      false

      iex> pg_and(nil, true)
      nil

      iex> pg_and(nil, false)
      false

      iex> pg_and(nil, nil)
      nil
  """
  @spec pg_and(boolean() | nil, boolean() | nil) :: boolean() | nil
  def pg_and(a, b)
  def pg_and(nil, false), do: false
  def pg_and(nil, _), do: nil
  def pg_and(false, nil), do: false
  def pg_and(_, nil), do: nil
  def pg_and(a, b), do: Kernel.and(a, b)

  @doc """
  The Postgres `IS NULL` and `IS UNKNOWN` tests, and their negations: never unknown themselves.
  The parser stores them by name, so a shape the catalog keeps still runs them on a later release.

  ## Examples

      iex> pg_is_null(nil)
      true

      iex> pg_is_not_null(false)
      true
  """
  @spec pg_is_null(term()) :: boolean()
  def pg_is_null(value), do: is_nil(value)

  @spec pg_is_not_null(term()) :: boolean()
  def pg_is_not_null(value), do: not is_nil(value)

  @doc """
  The Postgres `IS TRUE` and `IS FALSE` tests, and their negations, which read an unknown as
  neither true nor false.

  ## Examples

      iex> pg_is_not_true(nil)
      true

      iex> pg_is_false(nil)
      false
  """
  @spec pg_is_true(boolean() | nil) :: boolean()
  def pg_is_true(value), do: value == true

  @spec pg_is_not_true(boolean() | nil) :: boolean()
  def pg_is_not_true(value), do: value != true

  @spec pg_is_false(boolean() | nil) :: boolean()
  def pg_is_false(value), do: value == false

  @spec pg_is_not_false(boolean() | nil) :: boolean()
  def pg_is_not_false(value), do: value != false

  @doc """
  Fold the results of `x <op> ANY (array)` the way Postgres does: it is the n-ary `OR`,
  so one unknown comparison makes the whole thing unknown unless another is already true.
  `Enum.any?/1` treats that unknown as false and answers false, which under a `NOT`
  becomes true where Postgres stays unknown.

  Results arrive nested when the array was multidimensional, and Postgres asks the question
  of every element regardless of dimension, so they are flattened first.

  ## Examples

      iex> pg_any([false, true])
      true

      iex> pg_any([false, nil])
      nil

      iex> pg_any([true, nil])
      true

      iex> pg_any([false, false])
      false

      iex> pg_any([])
      false

      iex> pg_any([[false], [true]])
      true
  """
  @spec pg_any([boolean() | nil] | [list()]) :: boolean() | nil
  def pg_any(results),
    do: results |> PgInterop.Array.elements() |> List.flatten() |> Enum.reduce(false, &pg_or/2)

  @doc """
  Fold the results of `x <op> ALL (array)` the way Postgres does: it is the n-ary `AND`,
  so one unknown comparison makes the whole thing unknown unless another is already false.

  ## Examples

      iex> pg_all([true, true])
      true

      iex> pg_all([true, nil])
      nil

      iex> pg_all([false, nil])
      false

      iex> pg_all([true, false])
      false

      iex> pg_all([])
      true

      iex> pg_all([[true], [nil]])
      nil
  """
  @spec pg_all([boolean() | nil] | [list()]) :: boolean() | nil
  def pg_all(results),
    do: results |> PgInterop.Array.elements() |> List.flatten() |> Enum.reduce(true, &pg_and/2)
end
