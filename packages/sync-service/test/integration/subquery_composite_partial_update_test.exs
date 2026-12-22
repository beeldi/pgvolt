defmodule Electric.Integration.SubqueryCompositePartialUpdateTest do
  use ExUnit.Case, async: false

  import Support.ComponentSetup
  import Support.DbSetup
  import Support.DbStructureSetup
  import Support.IntegrationSetup
  import Support.StreamConsumer

  alias Electric.Client
  alias Electric.Client.Message.ChangeMessage
  alias Electric.Client.Message.ControlMessage
  alias Electric.Client.ShapeDefinition

  @moduletag :tmp_dir
  @moduletag with_sql: [
               "CREATE TABLE firms (id int PRIMARY KEY, active boolean NOT NULL)",
               ~s|CREATE TABLE divisions (id text PRIMARY KEY, "firmId" int NOT NULL, number int NOT NULL)|,
               ~s|CREATE TABLE employees (id int PRIMARY KEY, "firmId" int NOT NULL, "divisionNumber" int NOT NULL)|,
               "INSERT INTO firms VALUES (1, true), (2, false)",
               "INSERT INTO divisions VALUES ('north', 1, 2)",
               "INSERT INTO employees VALUES (10, 1, 2), (11, 1, 5), (12, 2, 5)"
             ]

  @where ~s|("firmId", "divisionNumber") IN (SELECT "firmId", number FROM divisions WHERE "firmId" IN (SELECT id FROM firms WHERE active))|

  setup [:with_unique_db, :with_sql_execute, :with_complete_stack, :with_electric_client]

  test "an update of one selected column spliced with a nested move-in moves the rows",
       %{client: client, db_conn: db} do
    with_consumer Client.stream(client, ShapeDefinition.new!("employees", where: @where),
                    live: true
                  ) do
      assert_insert(consumer, %{"id" => 10})
      assert_up_to_date(consumer)

      {:ok, _} =
        Postgrex.transaction(db, fn conn ->
          Postgrex.query!(conn, "UPDATE firms SET active = true WHERE id = 2", [])
          Postgrex.query!(conn, "UPDATE divisions SET number = 5 WHERE id = 'north'", [])
        end)

      assert {:ok, messages} =
               await_count(consumer, 2,
                 match: &(not match?(%ControlMessage{control: :up_to_date}, &1))
               )

      assert messages |> Enum.map(&change/1) |> Enum.sort() == [delete: 10, insert: 11]
    end
  end

  defp change(%ChangeMessage{headers: %{operation: operation}, value: %{"id" => id}}),
    do: {operation, id}

  defp change(message), do: message
end
