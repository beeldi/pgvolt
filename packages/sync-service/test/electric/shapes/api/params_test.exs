defmodule Electric.Shapes.Api.ParamsTest do
  use ExUnit.Case, async: true
  use Repatch.ExUnit

  import Support.ComponentSetup

  alias Electric.Postgres.Inspector
  alias Electric.ShapeCache.ShapeStatus
  alias Electric.Shapes.Api
  alias Electric.Shapes.Api.Params
  alias Electric.Shapes.Api.Params.JsonOrMapStringParams
  alias Electric.Shapes.Shape

  describe "JsonOrMapStringParams.cast/1" do
    test "stringifies scalar values from a JSON object" do
      assert {:ok, %{"1" => "value", "2" => "3", "3" => "true", "4" => ""}} =
               JsonOrMapStringParams.cast(~s|{"1": "value", "2": 3, "3": true, "4": null}|)
    end

    test "stringifies scalar values from a map" do
      assert {:ok, %{"1" => "value", "2" => "3"}} =
               JsonOrMapStringParams.cast(%{"1" => "value", "2" => 3})
    end

    test "rejects a nested object or array instead of raising on it" do
      # `to_string/1` raises on a map rather than answering with something a changeset can carry,
      # so casting one used to come back as a crash rather than as a rejected request.
      assert {:error, message: message} = JsonOrMapStringParams.cast(~s|{"1": {"a": "b"}}|)
      assert message =~ "must be strings, numbers, booleans or null"

      assert {:error, message: _} = JsonOrMapStringParams.cast(%{"1" => %{"a" => "b"}})
      assert {:error, message: _} = JsonOrMapStringParams.cast(~s|{"1": ["a", "b"]}|)
    end

    test "rejects JSON that is not an object" do
      assert {:error, message: "params must be a JSON object"} =
               JsonOrMapStringParams.cast(~s|["a"]|)

      assert {:error, message: "params must be valid JSON"} = JsonOrMapStringParams.cast("{")
    end
  end

  describe "ColumnList.cast/1" do
    test "accepts non-empty list of non-empty strings and rejects non-string elements" do
      assert {:ok, ["id", "name"]} = Params.ColumnList.cast(["id", "name"])
      assert :error = Params.ColumnList.cast([])
      assert :error = Params.ColumnList.cast(["id", 123])
      assert :error = Params.ColumnList.cast(["id", nil])

      assert {:error, message: "Invalid zero-length identifier"} =
               Params.ColumnList.cast(["id", ""])
    end
  end

  describe "steady-state shape param validation cache" do
    @describetag :tmp_dir

    @inspector Support.StubInspector.new(
                 tables: [{1, {"public", "employees"}}],
                 columns: [
                   %{name: "id", type: "int8", pk_position: 0, type_id: {20, 1}},
                   %{name: "division_id", type: "int8", pk_position: nil, type_id: {20, 1}}
                 ]
               )

    setup [
      :with_stack_id_from_test,
      :with_persistent_kv,
      :with_pure_file_storage,
      :with_shape_status
    ]

    setup %{stack_id: stack_id} do
      shape = Shape.new!("employees", where: "division_id = 1", inspector: @inspector)
      {:ok, handle} = ShapeStatus.add_shape(stack_id, shape)

      api = %Api{
        configured: true,
        stack_id: stack_id,
        inspector: @inspector,
        feature_flags: []
      }

      %{api: api, handle: handle, shape: shape}
    end

    test "reuses validated shape definition without re-parsing on steady-state polls", %{
      api: api,
      handle: handle,
      shape: expected_shape
    } do
      raw = %{
        "table" => "employees",
        "where" => "division_id = 1",
        "handle" => handle,
        "offset" => "0_0"
      }

      assert {:ok, %Params{shape_definition: ^expected_shape}} = Params.validate(api, raw)

      calls = :counters.new(1, [])

      Repatch.patch(Shape, :new, fn table, opts ->
        :counters.add(calls, 1, 1)
        Repatch.real(Shape.new(table, opts))
      end)

      assert {:ok, %Params{shape_definition: ^expected_shape}} = Params.validate(api, raw)
      assert :counters.get(calls, 1) == 0
    end

    test "invalidates cached validation when shape is removed or schema is cleaned", %{
      api: api,
      handle: handle,
      stack_id: stack_id
    } do
      raw = %{
        "table" => "employees",
        "where" => "division_id = 1",
        "handle" => handle,
        "offset" => "0_0"
      }

      assert {:ok, _} = Params.validate(api, raw)

      calls = :counters.new(1, [])

      Repatch.patch(Shape, :new, fn table, opts ->
        :counters.add(calls, 1, 1)
        Repatch.real(Shape.new(table, opts))
      end)

      # Hit before invalidation
      assert {:ok, _} = Params.validate(api, raw)
      assert :counters.get(calls, 1) == 0

      # Schema clean invalidates the cache
      Inspector.clean(1, {Support.StubInspector, [stack_id: stack_id]})
      assert {:ok, _} = Params.validate(api, raw)
      assert :counters.get(calls, 1) == 1

      # Re-cached after miss
      assert {:ok, _} = Params.validate(api, raw)
      assert :counters.get(calls, 1) == 1

      # Shape removal invalidates the cache
      :ok = ShapeStatus.remove_shape(stack_id, handle)
      assert {:ok, _} = Params.validate(api, raw)
      assert :counters.get(calls, 1) == 2
    end

    test "does not cache mismatched handle definitions or serve stale params across distinct queries",
         %{api: api, handle: handle} do
      mismatched_raw = %{
        "table" => "employees",
        "where" => "division_id = 2",
        "handle" => handle,
        "offset" => "0_0"
      }

      assert {:ok, %Params{shape_definition: shape_2}} = Params.validate(api, mismatched_raw)

      calls = :counters.new(1, [])

      Repatch.patch(Shape, :new, fn table, opts ->
        :counters.add(calls, 1, 1)
        Repatch.real(Shape.new(table, opts))
      end)

      # Mismatched handle was not cached (prevents cache pollution)
      assert {:ok, %Params{shape_definition: ^shape_2}} = Params.validate(api, mismatched_raw)
      assert :counters.get(calls, 1) == 1
    end
  end
end
