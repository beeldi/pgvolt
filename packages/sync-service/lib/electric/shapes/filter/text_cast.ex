defmodule Electric.Shapes.Filter.TextCast do
  @moduledoc """
  Leaves the plain casts to text out of a where clause, without parsing it.

  `Filter` reads the text of a clause to tell whether an earlier release can have folded one of its
  constants into another value. A cast to text is a sign of that, since the text of a numeric
  constant now keeps its scale, and so is a bracket, since slices and concatenations changed. Three
  casts hold no such constant: a column cast to text, a string cast to text, and an array of strings
  cast to `text[]`.

  `drop/2` removes those three and keeps everything else, for the caller to read. It is one-sided:
  a text it cannot split into tokens (an escape, a comment, a parameter) comes back whole.
  """

  defguardp is_letter(c) when c in ?a..?z or c in ?A..?Z or c == ?_
  defguardp is_word(c) when is_letter(c) or c in ?0..?9

  @spec drop(String.t(), %{optional([String.t()]) => term()}) :: String.t()
  def drop(query, used_refs) when is_binary(query) and is_map(used_refs) do
    case walk(query, used_refs, <<>>) do
      :error -> query
      kept -> kept
    end
  end

  defp walk(<<>>, _refs, kept), do: kept
  defp walk(<<"--", _::binary>>, _refs, _kept), do: :error
  defp walk(<<"/*", _::binary>>, _refs, _kept), do: :error
  defp walk(<<?&, c, _::binary>>, _refs, _kept) when c in ~c"'\"", do: :error

  # What follows is the name of a type or the end of a dotted name, not a column.
  defp walk(<<"::", rest::binary>>, refs, kept),
    do: walk_past_name(rest, refs, <<kept::binary, "::">>)

  defp walk(<<?., rest::binary>>, refs, kept),
    do: walk_past_name(rest, refs, <<kept::binary, ?.>>)

  defp walk(<<?', rest::binary>>, refs, kept) do
    with {:ok, string, rest} <- string(rest) do
      case text_cast(rest) do
        {:ok, rest} -> walk(rest, refs, kept)
        :error -> walk(rest, refs, <<kept::binary, ?', string::binary, ?'>>)
      end
    end
  end

  defp walk(<<c, _::binary>> = text, refs, kept) when is_letter(c) or c == ?" do
    with {:ok, name, spelling, rest} <- name(text) do
      dropped = if spelling == "ARRAY", do: text_array(rest), else: column_cast(name, rest, refs)

      case dropped do
        {:ok, rest} -> walk(rest, refs, kept)
        :error -> walk(rest, refs, <<kept::binary, spelling::binary>>)
      end
    end
  end

  defp walk(<<c, _::binary>> = text, refs, kept) when c in ?0..?9 do
    size = word_size(text, 0)
    <<number::binary-size(^size), rest::binary>> = text
    walk(rest, refs, <<kept::binary, number::binary>>)
  end

  defp walk(<<c, rest::binary>>, refs, kept) when c in ~c" \t\n\r()[],=<>!&|@~+-*/%^#?:",
    do: walk(rest, refs, <<kept::binary, c>>)

  defp walk(_other, _refs, _kept), do: :error

  defp walk_past_name(<<c, _::binary>> = text, refs, kept) when is_letter(c) or c == ?" do
    with {:ok, _name, spelling, rest} <- name(text),
         do: walk(rest, refs, <<kept::binary, spelling::binary>>)
  end

  defp walk_past_name(text, refs, kept), do: walk(text, refs, kept)

  defp column_cast(name, rest, refs),
    do: if(is_map_key(refs, [name]), do: text_cast(rest), else: :error)

  defp text_cast(<<"::text", rest::binary>>), do: type_end(rest)
  defp text_cast(_rest), do: :error

  defp text_array(<<"[]::text[]", rest::binary>>), do: type_end(rest)
  defp text_array(<<?[, rest::binary>>), do: text_elements(rest)
  defp text_array(_rest), do: :error

  defp text_elements(<<?', rest::binary>>) do
    with {:ok, _string, rest} <- string(rest) do
      rest =
        case text_cast(rest) do
          {:ok, rest} -> rest
          :error -> rest
        end

      case rest do
        <<", ", rest::binary>> -> text_elements(rest)
        <<"]::text[]", rest::binary>> -> type_end(rest)
        _ -> :error
      end
    end
  end

  defp text_elements(_rest), do: :error

  # `::text[]`, `::text_pair` and `::text.name` are other types
  defp type_end(<<c, _::binary>>) when is_word(c) or c in ~c"[.$(\"" or c >= 0x80, do: :error
  defp type_end(rest), do: {:ok, rest}

  # What a backslash means depends on the kind of string, which is the parser's to say.
  defp string(text), do: string(text, text, 0)

  defp string(<<"''", rest::binary>>, text, size), do: string(rest, text, size + 2)

  defp string(<<?', rest::binary>>, text, size), do: {:ok, binary_part(text, 0, size), rest}
  defp string(<<?\\, _::binary>>, _text, _size), do: :error
  defp string(<<_, rest::binary>>, text, size), do: string(rest, text, size + 1)
  defp string(<<>>, _text, _size), do: :error

  defp name(<<?", rest::binary>>) do
    case :binary.split(rest, "\"") do
      # a doubled quote is an escaped one: the name does not end here
      [_name, <<?", _::binary>>] -> :error
      [name, rest] -> {:ok, name, <<?", name::binary, ?">>, rest}
      _ -> :error
    end
  end

  # Postgres folds an unquoted name to lower case.
  defp name(text) do
    size = word_size(text, 0)
    <<word::binary-size(^size), rest::binary>> = text

    case rest do
      # `$` and the bytes past ASCII carry a name on, and a quote makes the word a prefix, as `E'..'`
      <<c, _::binary>> when c in ~c"$'\"" or c >= 0x80 -> :error
      _ -> {:ok, String.downcase(word, :ascii), word, rest}
    end
  end

  defp word_size(<<c, rest::binary>>, size) when is_word(c), do: word_size(rest, size + 1)
  defp word_size(_rest, size), do: size
end
