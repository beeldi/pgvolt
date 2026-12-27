defmodule Electric.Shapes.Filter.TextCastTest do
  @moduledoc """
  A clause whose casts to text are all plain is stripped without a parse. That is only right while
  a parse of its text gives the tree it was added under: the removal parses that text, and a tree
  with other index keys would leave the shape routed or take a sibling out with it.
  """
  use ExUnit.Case, async: false
  use ExUnitProperties
  use Repatch.ExUnit

  alias Electric.Replication.Changes.NewRecord
  alias Electric.Replication.Eval.Parser
  alias Electric.Shapes.Filter
  alias Electric.Shapes.Filter.TextCast
  alias Electric.Shapes.Shape
  alias Electric.Shapes.WhereClause
  alias Support.StubInspector

  @inspector StubInspector.new(
               tables: ["employees"],
               columns: [
                 %{name: "id", type: "text", pk_position: 0},
                 %{name: "firmId", type: "text"},
                 %{name: "status", type: "employee_status", type_kind: :enum},
                 %{name: "divisionIds", type: "_text", array_type: "text", array_dimensions: 1},
                 %{name: "deletedAt", type: "timestamptz"}
               ]
             )

  @perimeters [
    ~s|"firmId" = 'F0' AND "status"::text <> 'DONE'|,
    ~s|"firmId" = 'F0' AND "deletedAt" IS NULL AND "status"::text IN ('PENDING', 'BLOCKED')|,
    ~s|"firmId" = 'F0' AND ("status"::text = 'DONE' OR "deletedAt" IS NOT NULL)|,
    ~s|"divisionIds" && ARRAY['d1', 'd2']::text[] AND "deletedAt" IS NULL AND 'epoch:000001' = 'epoch:000001'|,
    ~s|("firmId" IN ('F0', 'F1') OR "divisionIds" && ARRAY['d1']::text[]) AND "deletedAt" IS NULL|,
    ~s|"firmId" = 'F0' AND ("divisionIds" <@ ARRAY['d1', 'd2']::text[] AND NOT ("divisionIds" = '{}'))|,
    ~s|"firmId" = 'F0' AND (array_ndims("divisionIds") IS NULL OR "divisionIds" && ARRAY['d1']::text[])|,
    ~s|"firmId" = '1.50'::text AND "divisionIds" @> ARRAY['1.5'::text, '[real]']::text[]|
  ]

  test "a clause whose casts to text are plain is not parsed in full" do
    for where <- @perimeters do
      {filter, full_parses} = add_counting_full_parses([{:shape, shape(where)}])

      assert {where, full_parses} == {where, 0}
      assert %{where: %{eval: :parse_from_query}} = Filter.get_shape(filter, :shape)
    end
  end

  test "a clause with a constant that can fold to another value is still parsed in full" do
    for where <- [
          "id = 1.50::text",
          "id = (1.50)::text",
          "id = '1.50'::float8::text",
          "id = (1 + 1)::text",
          "id = lower(1.50::text)",
          ~s|"firmId"::text = 'F0' AND id = 1.50::text|,
          ~s|"divisionIds" = ARRAY[1.50]::text[]|,
          ~s|"divisionIds" = ARRAY['a', NULL]::text[]|,
          ~s|"divisionIds" = ARRAY['a']::text[] \|\| NULL::text|,
          ~s|id = (ARRAY['a', 'b']::text[])[1]|,
          ~s|"divisionIds" = (ARRAY['a', 'b']::text[])[1:1]|
        ] do
      {_filter, full_parses} = add_counting_full_parses([{:shape, shape(where)}])
      assert {where, full_parses} == {where, 1}
    end
  end

  property "a clause stripped without a parse routes rows as a full parse of it does" do
    check all wheres <- list_of(where(), min_length: 1, max_length: 6),
              records <- list_of(record(), length: 6) do
      shapes = wheres |> Enum.with_index() |> Map.new(fn {where, id} -> {id, shape(where)} end)
      parsed = Map.new(shapes, fn {id, shape} -> {id, %{shape | where: full_parse(shape)}} end)

      {filter, full_parses} = add_counting_full_parses(shapes)
      assert {wheres, full_parses} == {wheres, 0}

      parsed_filter = Enum.reduce(parsed, Filter.new(), &add/2)
      assert routes(filter, records) == routes(parsed_filter, records)
      assert routes(filter, records) == evaluated(parsed, records)

      {removed, kept} = Map.split_with(parsed, fn {id, _} -> rem(id, 2) == 0 end)
      for {id, _} <- removed, do: Filter.remove_shape(filter, id)
      assert routes(filter, records) == evaluated(kept, records)

      for {id, _} <- kept, do: Filter.remove_shape(filter, id)
      assert Filter.active_shapes(filter) == []
      assert :ets.info(filter.eq_index_table, :size) == 0
      assert :ets.info(filter.incl_index_table, :size) == 0
    end
  end

  describe "drop/2" do
    @refs Map.new(~w(id firmId b e5 float8 text), &{[&1], :text})

    test "leaves out the plain casts and keeps the rest" do
      for {text, kept} <- [
            {~s|"firmId"::text = 'F0'|, " = 'F0'"},
            {"lower(ID::text) = 'a::text'", "lower() = 'a::text'"},
            {"id = 'it''s 1.50'::text", "id = "},
            {"id = ANY (ARRAY['a', 'b'::text]::text[])", "id = ANY ()"},
            {"id = ANY (ARRAY[]::text[])", "id = ANY ()"},
            {"id::text = 'é' AND 1.50::text = id", " = 'é' AND 1.50::text = id"}
          ] do
        assert TextCast.drop(text, @refs) == kept
      end
    end

    test "keeps a cast that is not a plain one" do
      for text <- [
            "id = 1.50::text",
            "id = 1e5::text",
            "id = (1.50)::text",
            "id = '1.50'::float8::text",
            ~s|id = 1::"float8"::text|,
            "a.b::text = id",
            "unknown::text = id",
            "id = NULL::text",
            "id::text[] = id",
            "id::text_pair = id",
            "id = ANY (ARRAY[1.50, 2]::text[])",
            "id = ANY (ARRAY['a', NULL]::text[])",
            "id = ANY (ARRAY['a']::varchar[])",
            "id = ANY ('{a}'::text[])"
          ] do
        assert TextCast.drop(text, @refs) == text
      end
    end

    test "gives back whole a text it cannot split into tokens" do
      for text <- [
            "id::text = E'a\\' AND id = '",
            "id::text = 'a\\' AND id = '",
            "id::text = $1",
            "id::text = $$'$$",
            "id::text = b -- 'a",
            "id::text = b /* 'a */",
            "id::text = U&'\\0061'",
            ~s|id::text = "a""b"|,
            "id::text = é",
            "id::text = 'a"
          ] do
        assert TextCast.drop(text, @refs) == text
      end
    end
  end

  # Values that would call for a parse if they stood anywhere but inside a plain cast.
  @texts ["d1", "d2", "1.5", "1.50", "1e-5", "it's", "[d1]", "d1||d2", "real", "::text", ""]
  @firms ["F0", "F1", "F2"]
  @statuses ["PENDING", "BLOCKED", "DONE"]

  defp where do
    tree(condition(), fn inner ->
      one_of([
        map({inner, inner}, fn {a, b} -> "(#{a} AND #{b})" end),
        map({inner, inner}, fn {a, b} -> "(#{a} OR #{b})" end),
        map(inner, &"NOT (#{&1})")
      ])
    end)
  end

  defp condition do
    one_of([
      map({member_of(["=", "<>"]), member_of(@statuses)}, fn {op, status} ->
        ~s|"status"::text #{op} '#{status}'|
      end),
      map(literals(@statuses), &~s|"status"::text IN (#{&1})|),
      map(member_of(@texts), &~s|"firmId" = #{literal(&1)}::text|),
      map(literals(@firms), &~s|"firmId"::text IN (#{&1})|),
      map(literals(@firms), &~s|"firmId" IN (#{&1})|),
      map({member_of(["&&", "@>", "<@", "="]), literals(@texts)}, fn {op, texts} ->
        ~s|"divisionIds" #{op} ARRAY[#{texts}]::text[]|
      end),
      member_of([~s|"deletedAt" IS NULL|, ~s|"deletedAt" IS NOT NULL|])
    ])
  end

  defp literals(values) do
    values
    |> member_of()
    |> list_of(min_length: 1, max_length: 3)
    |> map(&Enum.map_join(&1, ", ", fn value -> literal(value) end))
  end

  defp literal(value), do: "'" <> String.replace(value, "'", "''") <> "'"

  defp record do
    fixed_map(%{
      "id" => constant("1"),
      "firmId" => member_of([nil | @firms ++ @texts]),
      "status" => member_of([nil | @statuses]),
      "divisionIds" =>
        one_of([constant(nil), map(list_of(member_of(@texts), max_length: 3), &array/1)]),
      "deletedAt" => member_of([nil, "2026-01-01 00:00:00+00"])
    })
  end

  defp array(values), do: "{" <> Enum.map_join(values, ",", &~s|"#{&1}"|) <> "}"

  defp shape(where), do: Shape.new!("employees", where: where, inspector: @inspector)

  defp full_parse(%Shape{where: %{query: query, used_refs: used_refs}}) do
    {:ok, where} = Parser.parse_and_validate_expression(query, refs: used_refs)
    where
  end

  defp add({id, shape}, filter), do: Filter.add_shape(filter, id, shape)

  defp add_counting_full_parses(shapes) do
    parent = self()

    Repatch.patch(Parser, :parse_and_validate_expression, [force: true], fn query, opts ->
      send(parent, :full_parse)
      Repatch.real(Parser.parse_and_validate_expression(query, opts))
    end)

    filter = Enum.reduce(shapes, Filter.new(), &add/2)
    Repatch.restore(Parser, :parse_and_validate_expression, 2)
    {filter, count_full_parses(0)}
  end

  defp count_full_parses(count) do
    receive do
      :full_parse -> count_full_parses(count + 1)
    after
      0 -> count
    end
  end

  defp routes(filter, records) do
    for record <- records do
      Filter.affected_shapes(filter, %NewRecord{relation: {"public", "employees"}, record: record})
    end
  end

  defp evaluated(shapes, records) do
    for record <- records do
      for {id, shape} <- shapes,
          WhereClause.includes_record?(shape.where, record),
          into: MapSet.new(),
          do: id
    end
  end
end
