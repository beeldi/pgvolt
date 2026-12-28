defmodule Electric.Replication.ShapeLogCollector.AffectedColumns do
  @moduledoc false

  require Logger
  alias Electric.Postgres.Inspector
  alias Electric.Replication.Changes.{Column, Relation}

  def init(%{id_to_table_info: id_to_table_info, table_to_id: table_to_id})
      when is_map(id_to_table_info) and is_map(table_to_id) do
    {:ok, %{id_to_table_info: id_to_table_info, table_to_id: table_to_id}}
  end

  def transform_relation(
        %Relation{schema: schema, table: table, id: id} = rel,
        %{
          id_to_table_info: id_to_table_info,
          table_to_id: table_to_id
        } = state
      ) do
    schema_table = {schema, table}

    existing_id = Map.get(table_to_id, schema_table)
    existing_rel = Map.get(id_to_table_info, id)

    case {existing_id, existing_rel} do
      # New relation, register it
      {nil, nil} ->
        # Publishing this terminates every shape on the table, and the three publishing branches are
        # indistinguishable downstream -- a reproduction can only tell them apart from here.
        Logger.debug(fn ->
          "Relation #{schema}.#{table} (#{id}) is untracked: terminating its shapes as new"
        end)

        {:new, rel, add_relation(state, id, rel)}

      # Relation identity matches known, let's compare columns
      {^id, %Relation{schema: ^schema, table: ^table}} ->
        case find_differing_columns(existing_rel, rel) do
          # No noticeable changes to the relation, continue as-is
          [] ->
            {:unchanged, rel, state}

          affected_cols ->
            Logger.debug(fn ->
              "Relation #{schema}.#{table} (#{id}) changed columns #{inspect(affected_cols)}"
            end)

            updated_rel = %{rel | affected_columns: affected_cols}
            {:changed, updated_rel, add_relation(state, id, rel)}
        end

      # Some part of identity changed, update the state and pass it through
      {_, _} ->
        Logger.debug(fn ->
          "Relation identity changed: #{existing_id}/#{inspect(existing_rel)} -> #{inspect(rel)}"
        end)

        {:identity_changed, rel,
         state
         |> delete_tracked_relation(schema_table_key(existing_rel), existing_id)
         |> add_relation(id, rel)}
    end
  end

  # What the rows and keys of a shape depend on beside the type of a column. A type modifier or a
  # NOT NULL alone does not start a shape over.
  @compared_fields [
    :generated_from,
    :deterministic_collation,
    :collation_byte_order
  ]

  @doc """
  The names of the columns that differ between two readings of a table by the inspector, or that
  only one of them has, and of every column of the key if it is not the same.

  They differ by type, place in the primary key, collation or the columns they are generated from.
  A relation message carries the type only.
  """
  @spec changed_columns([Inspector.column_info()], [Inspector.column_info()]) :: [String.t()]
  def changed_columns(known_columns, columns) do
    retyped =
      find_differing_columns(
        %Relation{columns: describe_columns(known_columns)},
        %Relation{columns: describe_columns(columns)}
      )

    known = Map.new(known_columns, &{&1.name, &1})

    redefined =
      for %{name: name} = column <- columns,
          is_map_key(known, name),
          redefined?(known[name], column),
          do: name

    Enum.uniq(retyped ++ redefined ++ rekeyed(known_columns, columns))
  end

  # A row goes by its whole key, so a column that joins or leaves the key renames the rows of every
  # shape on the table, also of those that do not read that column.
  defp rekeyed(known_columns, columns) do
    known_key = Inspector.get_pk_cols(known_columns)
    key = Inspector.get_pk_cols(columns)

    if known_key == key, do: [], else: known_key ++ key
  end

  # A cache written before the inspector read a field has no value to compare for it.
  defp redefined?(known, column) do
    Enum.any?(@compared_fields, fn field ->
      is_map_key(known, field) and known[field] != Map.get(column, field)
    end)
  end

  @doc """
  The columns the inspector read, as a relation message describes them.
  """
  @spec describe_columns([Inspector.column_info()]) :: [Column.t()]
  def describe_columns(columns) do
    Enum.map(columns, fn %{name: name, type_id: {type_oid, _type_mod}} ->
      %Column{name: name, type_oid: type_oid}
    end)
  end

  defp schema_table_key(%Relation{schema: schema, table: table}), do: {schema, table}
  defp schema_table_key(nil), do: nil

  defp add_relation(state, id, rel) do
    state
    |> put_in([:table_to_id, schema_table_key(rel)], id)
    |> put_in([:id_to_table_info, id], rel)
  end

  defp delete_tracked_relation(state, schema_table, id) do
    state
    |> update_in([:table_to_id], &Map.delete(&1, schema_table))
    |> update_in([:id_to_table_info], &Map.delete(&1, id))
  end

  defp find_differing_columns(%Relation{columns: old_cols}, %Relation{columns: new_cols})
       when old_cols == new_cols,
       do: []

  defp find_differing_columns(%Relation{columns: old_cols}, %Relation{columns: new_cols}) do
    (old_cols ++ new_cols)
    |> Enum.reduce(%{}, fn
      %{name: name, type_oid: type_oid}, acc when is_map_key(acc, name) ->
        # We're seeing column with this name for a second time, so we can remove it from the diff if type oid is the same
        if acc[name] == type_oid, do: Map.delete(acc, name), else: acc

      %{name: name, type_oid: type_oid}, acc ->
        # If we're seeing column with this name for a first time, it'll either stay if it's present only in one set,
        # or be deleted if seen again
        Map.put(acc, name, type_oid)
    end)
    |> Map.keys()
  end
end
