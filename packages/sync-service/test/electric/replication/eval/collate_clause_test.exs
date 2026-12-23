defmodule Electric.Replication.Eval.CollateClauseTest do
  use ExUnit.Case, async: true

  alias Electric.Replication.Eval.Parser
  alias Electric.Replication.Eval.Runner
  alias Electric.Replication.Eval.Expr

  defp matches?(query, record) do
    query
    |> Parser.parse_and_validate_expression!(refs: %{["x"] => :text})
    |> Runner.execute_for_record(record)
  end

  describe "ordering in a new shape" do
    @refs %{["x"] => :text}

    for query <- [
          "x < 'm'",
          "x <= 'm'",
          "x > 'm'",
          "x >= 'm'",
          "x BETWEEN 'a' AND 'z'",
          "x NOT BETWEEN SYMMETRIC 'a' AND 'z'",
          "greatest(x, 'a') = 'm'",
          "least(x, 'z') = 'm'",
          "x < ANY(ARRAY['m', 'z'])",
          "x > ALL(ARRAY['a', 'b'])"
        ] do
      test "requires byte order for #{query}" do
        assert {:error, message} =
                 Parser.parse_and_validate_expression(unquote(query), refs: @refs)

        assert message =~ ~s|add COLLATE "C" to the column|
      end
    end

    test "distinguishes inherited column collations from the database default" do
      refs = %{["x"] => :varchar, ["y"] => :text}

      opts = [
        refs: refs,
        collations: %{["x"] => false, ["y"] => nil},
        default_collation_byte_order?: true
      ]

      assert {:error, _} = Parser.parse_and_validate_expression("coalesce(x, y) > 'a'", opts)
      assert {:ok, _} = Parser.parse_and_validate_expression("y > 'a'", opts)

      assert {:ok, _} =
               Parser.parse_and_validate_expression(~s|coalesce(x COLLATE "C", y) > 'a'|, opts)
    end

    test "a clause keeps the same tree whether or not the collations were known" do
      query = ~s|x COLLATE "C" >= 'a' AND y > 'b' AND x = 'c'|
      refs = %{["x"] => :text, ["y"] => :text}

      created =
        Parser.parse_and_validate_expression!(query,
          refs: refs,
          collations: %{["x"] => false, ["y"] => true}
        )

      restored = Parser.parse_and_validate_expression!(query, refs: refs, validate_live?: false)

      assert created.eval == restored.eval
    end

    test "accepts unaffected operations and can reload an existing unpinned filter" do
      query = "x > 'a'"
      assert {:error, _} = Parser.parse_and_validate_expression(query, refs: @refs)

      assert {:ok, %Expr{}} =
               Expr.from_json_safe(%{
                 "query" => query,
                 "used_refs" => [[["x"], "text"]],
                 "version" => 1
               })

      for predicate <- ["x = 'a'", "x IN ('a', 'b')", "x LIKE 'a%'", "x IS NULL"] do
        assert {:ok, _} = Parser.parse_and_validate_expression(predicate, refs: @refs)
      end
    end
  end

  # Measured on postgres:17 with datcollate=en_US.utf8:
  #   SELECT 'B' >= 'a'                  -> t   (collated)
  #   SELECT ('B' COLLATE "C") >= 'a'    -> f   (byte order)
  # This evaluator only ever produces the byte-order answer, so a shape that means byte order needs
  # to be able to say so -- otherwise Postgres builds the snapshot with one ordering and the live
  # tail is filtered with another.
  describe "comparison under a nondeterministic collation in a new shape" do
    @nondeterministic [
      refs: %{["x"] => :text, ["y"] => :text},
      nondeterministic_collations: [["x"]]
    ]

    for query <- [
          "x = 'North'",
          "x <> 'North'",
          "x IN ('north', 'south')",
          "x NOT IN ('north')",
          "x = ANY(ARRAY['north'])",
          "x LIKE 'n%'",
          "lower(x) = 'north'",
          "ARRAY[x] @> ARRAY['north']",
          "(y, x) = ('a', 'north')",
          "(y, x) IN (('a', 'north'))"
        ] do
      test "is refused for #{query}" do
        assert {:error, message} =
                 Parser.parse_and_validate_expression(unquote(query), @nondeterministic)

        assert message =~ ~s|needs a deterministic collation|
      end
    end

    test "is accepted pinned to byte order, or on another column" do
      for query <- [~s|x COLLATE "C" = 'North'|, ~s|x COLLATE "POSIX" IN ('north')|, "y = 'a'"] do
        assert {:ok, _} = Parser.parse_and_validate_expression(query, @nondeterministic)
      end
    end
  end

  describe "COLLATE \"C\"" do
    test "parses and evaluates as byte order, matching Postgres under COLLATE \"C\"" do
      assert {:ok, false} = matches?(~s|"x" COLLATE "C" >= 'a'|, %{"x" => "B"})
      assert {:ok, true} = matches?(~s|"x" COLLATE "C" < 'a'|, %{"x" => "B"})
    end

    test "POSIX is accepted as the same ordering" do
      assert {:ok, false} = matches?(~s|"x" COLLATE "POSIX" >= 'a'|, %{"x" => "B"})
    end

    test "works in the range form a partitioned shape uses" do
      assert {:ok, true} =
               matches?(~s|"x" COLLATE "C" >= 'A' AND "x" COLLATE "C" < 'c'|, %{"x" => "B"})

      assert {:ok, false} =
               matches?(~s|"x" COLLATE "C" >= 'a' AND "x" COLLATE "C" < 'c'|, %{"x" => "B"})
    end
  end

  describe "a type that has no collation" do
    test "is refused, as Postgres refuses it" do
      for {type, name} <- [
            {:int4, "int4"},
            {{:array, :int4}, "int4[]"},
            {{:enum, "mood"}, "enum mood"}
          ] do
        assert {:error, message} =
                 Parser.parse_and_validate_expression(~s|"x" COLLATE "C" IS NULL|,
                   refs: %{["x"] => type}
                 )

        assert message =~ "collations are not supported by type #{name}"
      end
    end
  end

  describe "any other collation" do
    test "is refused rather than silently evaluated as byte order" do
      assert {:error, message} =
               Parser.parse_and_validate_expression(~s|"x" COLLATE "en_US" >= 'a'|,
                 refs: %{["x"] => :text}
               )

      assert message =~ "COLLATE"
      assert message =~ "byte-wise"
    end

    test "a collation named C outside pg_catalog is refused" do
      assert {:error, message} =
               Parser.parse_and_validate_expression(~s|"x" COLLATE public."C" >= 'a'|,
                 refs: %{["x"] => :text}
               )

      assert message =~ ~s|COLLATE "public.C" is not supported|
    end

    test "pg_catalog's own C collation is accepted" do
      assert {:ok, false} = matches?(~s|"x" COLLATE pg_catalog."C" >= 'a'|, %{"x" => "B"})
    end

    test "a schema-qualified non-C collation is refused too" do
      assert {:error, _} =
               Parser.parse_and_validate_expression(~s|"x" COLLATE pg_catalog."default" >= 'a'|,
                 refs: %{["x"] => :text}
               )
    end
  end
end
