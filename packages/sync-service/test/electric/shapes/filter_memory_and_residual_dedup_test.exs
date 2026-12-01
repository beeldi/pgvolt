defmodule Electric.Shapes.FilterMemoryAndResidualDedupTest do
  @moduledoc """
  Pins the memory bounds and correctness invariants of Filter's ETS representation:
  - Per-table residual interning deduplicates identical leaf residuals across shapes whose
    clauses place the residual at different byte offsets, and drains cleanly on removal.
  - Per-table shape template interning avoids copying the static `%Shape{}` metadata
    (selected columns, flags, locale) into every row of `shapes_table`, and drains cleanly.
  - Shared leaf residuals evaluate once per distinct clause per node while preserving
    fail-open inexactness and per-shape subquery isolation.
  - Routing memo generation invalidation stays exact across adds, removals, drains, and
    stale-key overwrites without double-counting retained binary bytes.
  """
  use ExUnit.Case, async: false
  use Repatch.ExUnit

  alias Electric.Replication.Changes.Column
  alias Electric.Replication.Changes.NewRecord
  alias Electric.Replication.Changes.Relation
  alias Electric.Shapes.Filter
  alias Electric.Shapes.Shape
  alias Electric.Shapes.WhereClause
  alias Support.StubInspector

  @wordsize :erlang.system_info(:wordsize)

  @wide_columns [
                  %{name: "id", type: "text", pk_position: 0},
                  %{name: "firmId", type: "text"},
                  %{name: "divisionId", type: "text"},
                  %{name: "categoryId", type: "text"},
                  %{name: "deletedAt", type: "timestamptz"},
                  %{name: "num", type: "int8"}
                ] ++
                  (for i <- 1..34 do
                     %{name: "attr_#{String.pad_leading("#{i}", 2, "0")}", type: "text"}
                   end)

  @inspector StubInspector.new(tables: ["employees", "departments"], columns: @wide_columns)

  defp in_clause(offset, count) do
    values =
      Enum.map_join(offset..(offset + count - 1), ", ", fn i ->
        "'d#{String.pad_leading("#{rem(i, 400)}", 4, "0")}'"
      end)

    ~s|"firmId" = 'F0' AND "divisionId" IN (#{values}) AND "deletedAt" IS NULL|
  end

  defp ets_bytes(nil), do: 0
  defp ets_bytes(table), do: :ets.info(table, :memory) * @wordsize

  test "residual interning bounds per-branch memory across shapes with different clause lengths" do
    shape_count = 200
    base_divs = 40

    {filter, total_branches} =
      Enum.reduce(1..shape_count, {Filter.new(), 0}, fn i, {f, branches} ->
        # Varying IN-list lengths place `"deletedAt" IS NULL` at distinct AST byte offsets.
        div_count = base_divs + rem(i, 15)
        shape = Shape.new!("employees", where: in_clause(i * 3, div_count), inspector: @inspector)
        {Filter.add_shape(f, "h-#{i}", shape), branches + div_count}
      end)

    other_bytes = ets_bytes(filter.other_shapes_table)
    residuals_bytes = ets_bytes(filter.residuals_table)
    where_cond_bytes = ets_bytes(filter.where_cond_table)

    bytes_per_branch = div(other_bytes + residuals_bytes + where_cond_bytes, total_branches)

    assert bytes_per_branch < 220,
           "expected < 220 B/branch with residual interning and lazy where_cond, got #{bytes_per_branch} B/branch " <>
             "(other=#{other_bytes}, residuals=#{residuals_bytes}, where_cond=#{where_cond_bytes}, branches=#{total_branches})"

    # All 200 shapes share one canonical `"deletedAt" IS NULL` entry (forward + reverse row).
    assert :ets.info(filter.residuals_table, :size) == 2

    # Draining removes every interned residual row.
    drained =
      Enum.reduce(1..shape_count, filter, fn i, f -> Filter.remove_shape(f, "h-#{i}") end)

    assert :ets.info(drained.other_shapes_table, :size) == 0
    assert :ets.info(drained.residuals_table, :size) == 0
    assert :ets.info(drained.where_cond_table, :size) == 0
    assert :ets.info(drained.eq_index_table, :size) == 0
  end

  test "shape template interning bounds shapes_table memory on wide tables and drains cleanly" do
    shape_count = 400

    filter =
      Enum.reduce(1..shape_count, Filter.new(), fn i, f ->
        where = ~s|"firmId" = 'F#{rem(i, 10)}' AND "divisionId" = 'd#{i}'|
        shape = Shape.new!("employees", where: where, inspector: @inspector)
        Filter.add_shape(f, "h-#{i}", shape)
      end)

    shapes_bytes = ets_bytes(filter.shapes_table)
    templates_bytes = ets_bytes(filter.shape_templates_table)
    bytes_per_shape = div(shapes_bytes + templates_bytes, shape_count)

    assert bytes_per_shape < 650,
           "expected < 650 B/shape with template interning on a 40-column table, got #{bytes_per_shape} B/shape " <>
             "(shapes=#{shapes_bytes}, templates=#{templates_bytes})"

    assert :ets.info(filter.shape_templates_table, :size) == 2

    # `get_shape/2` still returns the full reconstructed `%Shape{}` with stripped where AST.
    reconstructed = Filter.get_shape(filter, "h-1")
    assert %Shape{root_table: {"public", "employees"}, selected_columns: cols} = reconstructed
    assert length(cols) == 40
    assert %{eval: :parse_from_query} = reconstructed.where

    drained =
      Enum.reduce(1..shape_count, filter, fn i, f -> Filter.remove_shape(f, "h-#{i}") end)

    assert :ets.info(drained.shapes_table, :size) == 0
    assert :ets.info(drained.shape_templates_table, :size) == 0
  end

  test "identical residuals on a shared leaf evaluate once per change and preserve inexactness" do
    # 20 shapes land on `(firmId='F0', divisionId='d0')` with `"deletedAt" IS NULL` at
    # differing offsets, plus 1 shape with no residual, 1 with a distinct residual, and 1
    # whose residual fails to parse `"not-a-number"` as int8.
    filter =
      Enum.reduce(1..20, Filter.new(), fn i, f ->
        extra = Enum.map_join(1..i, ", ", &"'d#{&1}'")
        where = ~s|"firmId" = 'F0' AND "divisionId" IN ('d0', #{extra}) AND "deletedAt" IS NULL|

        Filter.add_shape(
          f,
          "soft-#{i}",
          Shape.new!("employees", where: where, inspector: @inspector)
        )
      end)
      |> Filter.add_shape(
        "plain",
        Shape.new!("employees",
          where: ~s|"firmId" = 'F0' AND "divisionId" = 'd0'|,
          inspector: @inspector
        )
      )
      |> Filter.add_shape(
        "cat",
        Shape.new!("employees",
          where: ~s|"firmId" = 'F0' AND "divisionId" = 'd0' AND "categoryId" != 'skip'|,
          inspector: @inspector
        )
      )

    parent = self()

    Repatch.patch(WhereClause, :includes_record_result, fn where, record, subq_fn ->
      send(parent, :eval_called)
      Repatch.real(WhereClause.includes_record_result(where, record, subq_fn))
    end)

    live = %NewRecord{
      relation: {"public", "employees"},
      record: %{
        "id" => "e1",
        "firmId" => "F0",
        "divisionId" => "d0",
        "categoryId" => "ok",
        "deletedAt" => nil
      }
    }

    {matched, exact?} = Filter.affected_shapes_exact(filter, live)
    assert exact?
    assert MapSet.size(matched) == 22

    # 2 distinct non-nil residuals (`deletedAt IS NULL` and `categoryId != 'skip'`), evaluated once each.
    assert drain_eval_count(0) == 2

    deleted = %NewRecord{
      relation: {"public", "employees"},
      record: %{
        "id" => "e1",
        "firmId" => "F0",
        "divisionId" => "d0",
        "categoryId" => "skip",
        "deletedAt" => "2026-01-01T00:00:00Z"
      }
    }

    {matched_deleted, exact_deleted?} = Filter.affected_shapes_exact(filter, deleted)
    assert exact_deleted?
    assert matched_deleted == MapSet.new(["plain"])
    assert drain_eval_count(0) == 2

    # Two shapes sharing an unevaluable residual both fail open and mark routing inexact.
    inexact_filter =
      Filter.new()
      |> Filter.add_shape(
        "num-1",
        Shape.new!("employees",
          where: ~s|"firmId" = 'F0' AND "num" > 5|,
          inspector: @inspector
        )
      )
      |> Filter.add_shape(
        "num-2",
        Shape.new!("employees",
          where: ~s|"firmId" = 'F0' AND "divisionId" IN ('d0', 'd1') AND "num" > 5|,
          inspector: @inspector
        )
      )

    bad_num = %NewRecord{
      relation: {"public", "employees"},
      record: %{"id" => "e2", "firmId" => "F0", "divisionId" => "d0", "num" => "not-a-number"}
    }

    {inexact_matched, inexact_flag?} = Filter.affected_shapes_exact(inexact_filter, bad_num)
    refute inexact_flag?
    assert inexact_matched == MapSet.new(["num-1", "num-2"])
  end

  test "relation change checks handle multiple interned templates on the same table" do
    s_all_1 = Shape.new!("employees", where: ~s|"firmId" = 'F0'|, inspector: @inspector)
    s_all_2 = Shape.new!("employees", where: ~s|"firmId" = 'F1'|, inspector: @inspector)

    s_narrow =
      Shape.new!("employees",
        where: ~s|"firmId" = 'F0'|,
        columns: ["id", "firmId"],
        inspector: @inspector
      )

    filter =
      Filter.new()
      |> Filter.add_shape("all-1", s_all_1)
      |> Filter.add_shape("all-2", s_all_2)
      |> Filter.add_shape("narrow", s_narrow)

    rel_attr_changed = %Relation{
      id: s_all_1.root_table_id,
      schema: "public",
      table: "employees",
      columns:
        Enum.map(@wide_columns, fn col ->
          %Column{name: col.name, type_oid: 25}
        end),
      affected_columns: ["attr_01"]
    }

    assert Filter.affected_shapes(filter, rel_attr_changed) == MapSet.new(["all-1", "all-2"])

    rel_id_changed = %{rel_attr_changed | affected_columns: ["firmId"]}

    assert Filter.affected_shapes(filter, rel_id_changed) ==
             MapSet.new(["all-1", "all-2", "narrow"])
  end

  test "routing memo generation invalidation stays exact across table drain, re-add, and wide overwrites" do
    filter =
      Filter.new(filter_routing_memo: true)
      |> Filter.add_shape(
        "e1",
        Shape.new!("employees", where: ~s|"firmId" = 'F0'|, inspector: @inspector)
      )
      |> Filter.add_shape(
        "d1",
        Shape.new!("departments", where: ~s|"firmId" = 'F0'|, inspector: @inspector)
      )

    emp_change = %NewRecord{relation: {"public", "employees"}, record: %{"firmId" => "F0"}}
    dept_change = %NewRecord{relation: {"public", "departments"}, record: %{"firmId" => "F0"}}

    assert Filter.affected_shapes(filter, emp_change) == MapSet.new(["e1"])
    assert Filter.affected_shapes(filter, dept_change) == MapSet.new(["d1"])

    # Drain employees completely while departments remains populated, then re-add on employees.
    filter = Filter.remove_shape(filter, "e1")
    assert Filter.affected_shapes(filter, emp_change) == MapSet.new()
    assert Filter.affected_shapes(filter, dept_change) == MapSet.new(["d1"])

    filter =
      Filter.add_shape(
        filter,
        "e2",
        Shape.new!("employees", where: ~s|"firmId" = 'F0'|, inspector: @inspector)
      )

    assert Filter.affected_shapes(filter, emp_change) == MapSet.new(["e2"])

    # Overwriting a stale wide key does not double-count `route_memo_bytes`.
    wide_val = :binary.copy("w", 256 * 1024)
    wide_change = %NewRecord{relation: {"public", "employees"}, record: %{"firmId" => wide_val}}
    assert Filter.affected_shapes(filter, wide_change) == MapSet.new()
    bytes_before = :counters.get(filter.route_memo_bytes, 1)

    filter =
      Filter.add_shape(
        filter,
        "e3",
        Shape.new!("employees", where: ~s|"firmId" = 'F1'|, inspector: @inspector)
      )

    assert Filter.affected_shapes(filter, wide_change) == MapSet.new()
    assert :counters.get(filter.route_memo_bytes, 1) == bytes_before

    # Draining all tables clears the memo and byte counter completely.
    filter =
      filter
      |> Filter.remove_shape("e2")
      |> Filter.remove_shape("e3")
      |> Filter.remove_shape("d1")

    assert :ets.info(filter.route_memo_table, :size) == 0
    assert :ets.info(filter.route_fields_table, :size) == 0
    assert :counters.get(filter.route_memo_bytes, 1) == 0
  end

  test "concurrent per-table adds stay race-free across residuals, templates, and route_memo" do
    tables = for i <- 1..8, do: "tbl_#{i}"
    inspector = StubInspector.new(tables: tables, columns: @wide_columns)
    filter = Filter.new(filter_routing_memo: true)

    tasks =
      for t <- tables do
        Task.async(fn ->
          for i <- 1..25 do
            shape = Shape.new!(t, where: in_clause(i, 10), inspector: inspector)
            Filter.add_shape(filter, "#{t}-#{i}", shape)
          end
        end)
      end

    Enum.each(tasks, &Task.await(&1, 15_000))

    assert length(Filter.active_shapes(filter)) == 200

    for t <- tables do
      change = %NewRecord{
        relation: {"public", t},
        record: %{"firmId" => "F0", "divisionId" => "d0010", "deletedAt" => nil}
      }

      refute MapSet.size(Filter.affected_shapes(filter, change)) == 0
    end

    Enum.each(Filter.active_shapes(filter), &Filter.remove_shape(filter, &1))

    for table <- [
          filter.shapes_table,
          filter.shape_templates_table,
          filter.tables_table,
          filter.where_cond_table,
          filter.other_shapes_table,
          filter.residuals_table,
          filter.eq_index_table,
          filter.incl_index_table,
          filter.incl_index_paths_table,
          filter.relation_index_table,
          filter.route_fields_table,
          filter.route_memo_table
        ] do
      assert :ets.info(table, :size) == 0
    end
  end

  defp drain_eval_count(n) do
    receive do
      :eval_called -> drain_eval_count(n + 1)
    after
      0 -> n
    end
  end
end
