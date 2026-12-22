defmodule PgInterop.Interval.PostgresAndSQLParserTest do
  use ExUnit.Case, async: true
  alias PgInterop.Interval
  alias PgInterop.Interval.PostgresAndSQLParser
  doctest PgInterop.Interval.PostgresAndSQLParser, import: true

  describe "ago" do
    test "negates the interval once" do
      assert {{:ok, minus_one_day}, {:ok, one_day}} =
               {PostgresAndSQLParser.parse("1 day ago"), PostgresAndSQLParser.parse("-1 day ago")}

      assert {minus_one_day, one_day} == {Interval.parse!("P-1D"), Interval.parse!("P1D")}
    end

    test "a second ago is invalid input, as Postgres reads it" do
      assert {:error, "invalid input syntax at `ago`"} =
               PostgresAndSQLParser.parse("1 day ago ago")
    end
  end

  describe "whitespace and length" do
    test "a long whitespace run parses as one space, as Postgres reads it" do
      run = String.duplicate(" \t", 256 * 1024)

      assert {PostgresAndSQLParser.parse(run <> "1" <> run <> "day" <> run <> "2 s" <> run),
              PostgresAndSQLParser.parse(run <> "1 day 2 s ago" <> run)} ==
               {{:ok, Interval.parse!("P1DT2S")}, {:ok, Interval.parse!("P-1DT-2S")}}
    end

    test "every whitespace Postgres skips separates parts" do
      assert PostgresAndSQLParser.parse("1\nday\r2\vhours\f3\tmin") ==
               {:ok, Interval.parse!("P1DT2H3M")}
    end

    test "a field Postgres still accepts parses, and text past the bound is refused" do
      assert PostgresAndSQLParser.parse(String.duplicate("0", 240) <> "1 day") ==
               {:ok, Interval.parse!("P1D")}

      assert PostgresAndSQLParser.parse(String.duplicate("1 ", 600) <> "day") ==
               {:error, "invalid input syntax"}
    end
  end
end
