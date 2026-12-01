defmodule Electric.ShapeCache.ShapeStatus.ShapeDbMetadataReadsTest do
  # A boot asks the store two things about every shape that the shape itself does not answer: its
  # digest and whether its snapshot completed. Both used to go through the rows, so through every
  # stored shape: the whole table to list their metadata, and all of them held in
  # memory at once to find the snapshots that never completed.
  use ExUnit.Case, async: true

  import ExUnit.CaptureIO
  import Support.ComponentSetup

  alias Electric.ShapeCache.ShapeStatus.ShapeDb
  alias Electric.ShapeCache.ShapeStatus.ShapeDb.WriteBuffer
  alias Electric.Shapes.Shape
  alias Support.StubInspector

  @moduletag :tmp_dir
  @moduletag shape_db_opts: [exclusive_mode: true]

  @inspector StubInspector.new(
               tables: ["items"],
               columns: [
                 %{name: "id", type: "int8", pk_position: 0},
                 %{name: "value", type: "text"}
               ]
             )

  setup [:with_stack_id_from_test, :with_shape_db]

  describe "query plans" do
    test "defaults to synchronous=NORMAL", ctx do
      assert "NORMAL" = ShapeDb.Connection.default!(:synchronous)

      assert {:ok, [1]} =
               ShapeDb.Connection.checkout!(ctx.stack_id, :check_sync, fn conn ->
                 ShapeDb.Connection.fetch_one(conn.conn, "PRAGMA synchronous", [])
               end)
    end

    test "schema version 5 uses WITHOUT ROWID and drops redundant indexes", ctx do
      {version, table_sql, index_names} =
        ShapeDb.Connection.checkout!(ctx.stack_id, :check_schema, fn conn ->
          {:ok, [version]} = ShapeDb.Connection.fetch_one(conn.conn, "PRAGMA user_version", [])

          {:ok, [table_sql]} =
            ShapeDb.Connection.fetch_one(
              conn.conn,
              "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'shapes'",
              []
            )

          {:ok, index_names} =
            ShapeDb.Connection.fetch_all(
              conn.conn,
              "SELECT name FROM sqlite_master WHERE type = 'index' AND name NOT LIKE 'sqlite_%'",
              [],
              fn [name] -> name end
            )

          {version, table_sql, MapSet.new(index_names)}
        end)

      assert version == 5
      assert table_sql =~ "WITHOUT ROWID"
      assert table_sql =~ "source_positions"

      for dropped <- [
            "shapes_handle_idx",
            "shapes_handle_cover_idx",
            "shapes_comparable_cover_idx",
            "relation_handle_idx"
          ] do
        refute MapSet.member?(index_names, dropped), "expected #{dropped} to be dropped"
      end

      for kept <- [
            "shapes_comparable_idx",
            "shapes_snapshot_idx",
            "shapes_full_xid_idx",
            "relation_oid_idx"
          ] do
        assert MapSet.member?(index_names, kept), "expected #{kept} to exist"
      end
    end

    test "the metadata walk reads indexes alone", ctx do
      assert [_ | _] = plan = query_plan(ctx.stack_id, "list_shape_meta")
      assert Enum.all?(plan, &(&1 =~ "USING COVERING INDEX")), inspect(plan)
    end

    test "comparable handle lookup reads shapes_comparable_idx as a covering index", ctx do
      assert [_ | _] = plan = query_plan(ctx.stack_id, "handle_lookup")
      assert Enum.all?(plan, &(&1 =~ "USING COVERING INDEX shapes_comparable_idx")), inspect(plan)
    end

    test "the incomplete snapshots are read from an index alone", ctx do
      assert [_ | _] = plan = query_plan(ctx.stack_id, "select_incomplete")
      assert Enum.all?(plan, &(&1 =~ "USING COVERING INDEX")), inspect(plan)
    end

    test "select_invalid reads only covering indexes without scanning the shapes table", ctx do
      assert [_ | _] = plan = query_plan(ctx.stack_id, "select_invalid")

      table_ops = Enum.filter(plan, &(&1 =~ ~r/\b(SCAN|SEARCH)\b/))
      assert length(table_ops) == 2, inspect(plan)
      assert Enum.all?(table_ops, &(&1 =~ "USING COVERING INDEX")), inspect(plan)
      assert Enum.any?(table_ops, &(&1 =~ "shapes_snapshot_idx")), inspect(plan)
      assert Enum.any?(table_ops, &(&1 =~ "shapes_full_xid_idx")), inspect(plan)
    end
  end

  describe "complete and incomplete snapshots" do
    setup ctx do
      shapes =
        for n <- 1..20 do
          shape = Shape.new!("items", inspector: @inspector, where: "id = #{n}")
          handle = "handle-#{n}"
          {:ok, digest} = ShapeDb.add_shape(ctx.stack_id, shape, handle)
          complete? = rem(n, 3) != 0
          if complete?, do: :ok = ShapeDb.mark_snapshot_complete(ctx.stack_id, handle)
          {handle, digest, complete?}
        end

      :ok = WriteBuffer.flush_sync(ctx.stack_id)

      %{shapes: shapes}
    end

    test "reduce_shape_meta/3 reports the digest and the flag of each shape", ctx do
      assert ShapeDb.reduce_shape_meta(ctx.stack_id, [], &[&1 | &2]) |> Enum.sort() ==
               Enum.sort(ctx.shapes)
    end

    # full-xid positions enabled: no stored shape is unsupported, only the flag decides
    test "validate_existing_shapes/1 removes the incomplete shapes", ctx do
      Electric.StackConfig.put(ctx.stack_id, :feature_flags, ["full_xid_source_positions"])
      incomplete = for {handle, _digest, false} <- ctx.shapes, do: handle
      complete = for {_handle, _digest, true} = shape <- ctx.shapes, do: shape

      assert {:ok, removed, 14} = ShapeDb.validate_existing_shapes(ctx.stack_id)
      assert Enum.sort(removed) == Enum.sort(incomplete)

      assert ShapeDb.reduce_shape_meta(ctx.stack_id, [], &[&1 | &2]) |> Enum.sort() ==
               Enum.sort(complete)
    end

    test "validate_existing_shapes/1 removes incomplete and full_xid shapes when flag is off",
         ctx do
      Electric.StackConfig.put(ctx.stack_id, :feature_flags, [])

      full_xid_shape =
        %{
          Shape.new!("items", inspector: @inspector, where: "id = 999")
          | source_positions: :full_xid,
            source_generation: "source-generation"
        }

      {:ok, _digest} = ShapeDb.add_shape(ctx.stack_id, full_xid_shape, "handle-full-xid")
      :ok = ShapeDb.mark_snapshot_complete(ctx.stack_id, "handle-full-xid")
      :ok = WriteBuffer.flush_sync(ctx.stack_id)

      incomplete = for {handle, _digest, false} <- ctx.shapes, do: handle
      complete = for {_handle, _digest, true} = shape <- ctx.shapes, do: shape

      assert {:ok, removed, 14} = ShapeDb.validate_existing_shapes(ctx.stack_id)
      assert Enum.sort(removed) == Enum.sort(["handle-full-xid" | incomplete])

      assert ShapeDb.reduce_shape_meta(ctx.stack_id, [], &[&1 | &2]) |> Enum.sort() ==
               Enum.sort(complete)
    end
  end

  # The plan lines `ShapeDb.explain/1` prints for one named statement.
  defp query_plan(stack_id, statement) do
    output = capture_io(fn -> :ok = ShapeDb.explain(stack_id) end)

    case Regex.run(~r/#{statement}.*?: \[[^\]]*\] ([^\n]*)/s, strip_ansi(output)) do
      [_, plan] -> String.split(plan, ", ", trim: true)
      nil -> []
    end
  end

  defp strip_ansi(text), do: String.replace(text, ~r/\e\[[0-9;]*m/, "")
end
