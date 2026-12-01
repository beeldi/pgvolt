defmodule Electric.LogItems do
  alias Electric.Replication.Changes
  alias Electric.Replication.LogOffset
  alias Electric.Shapes.Shape

  @moduledoc """
  Defines the structure and how to create the items in the log that the electric client reads.

  The log_item() data structure is a map for ease of consumption in the Elixir code,
  however when JSON encoded it's the format that the electric
  client accepts.
  """

  def encode_changes(changes, xid, full_xid, shape) do
    if Map.get(shape, :source_positions, :legacy) == :full_xid and is_nil(full_xid) do
      raise ArgumentError, "full_xid shapes require full transaction provenance before appending"
    end

    txids = List.wrap(xid)
    txids8 = if full_xid, do: [Integer.to_string(full_xid)]
    replica = shape.replica

    Enum.flat_map_reduce(changes, 0, fn
      %Changes.PreparedChange{log_items: log_items, total_size: size}, total_size ->
        {log_items, total_size + size}

      %Changes.FramedBlock{} = block, total_size ->
        {[block], total_size + block.payload_size}

      change, total_size ->
        pk_cols = Shape.pk(shape, change.relation)

        change
        |> build_log_items(txids, txids8, pk_cols, replica)
        |> Enum.map_reduce(total_size, fn {offset,
                                           %{key: key, headers: %{operation: operation}} = item},
                                          size ->
          json = Jason.encode!(item)
          {{offset, key, operation, json}, size + byte_size(json)}
        end)
    end)
  end

  defp put_if_true(map, key, value) do
    if value, do: Map.put(map, key, value), else: map
  end

  defp put_if_true(map, key, condition, value) do
    if condition, do: Map.put(map, key, value), else: map
  end

  @type log_item ::
          {LogOffset.t(),
           %{
             key: String.t(),
             value: map(),
             headers: map()
           }}

  @spec from_change(
          Changes.data_change(),
          txids :: nil | non_neg_integer() | [non_neg_integer(), ...],
          pk_cols :: [String.t()],
          replica :: Shape.replica()
        ) :: [log_item(), ...]
  def from_change(change, txids, pk_cols, replica) do
    build_log_items(change, List.wrap(txids), nil, pk_cols, replica)
  end

  defp build_log_items(%Changes.NewRecord{} = change, txids, txids8, _pk_cols, _replica) do
    headers =
      %{
        operation: :insert,
        txids: txids,
        relation: Tuple.to_list(change.relation),
        lsn: Integer.to_string(change.log_offset.tx_offset),
        op_position: change.log_offset.op_offset
      }
      |> put_if_true(:txids8, txids8)
      |> put_if_true(:last, change.last?)
      |> put_if_true(:tags, change.move_tags != [], change.move_tags)
      |> put_if_true(
        :active_conditions,
        change.active_conditions != [],
        change.active_conditions
      )

    [{change.log_offset, %{key: change.key, value: change.record, headers: headers}}]
  end

  defp build_log_items(%Changes.DeletedRecord{} = change, txids, txids8, pk_cols, replica) do
    headers =
      %{
        operation: :delete,
        txids: txids,
        relation: Tuple.to_list(change.relation),
        lsn: Integer.to_string(change.log_offset.tx_offset),
        op_position: change.log_offset.op_offset
      }
      |> put_if_true(:txids8, txids8)
      |> put_if_true(:last, change.last?)
      |> put_if_true(:tags, change.move_tags != [], change.move_tags)
      |> put_if_true(
        :active_conditions,
        change.active_conditions != [],
        change.active_conditions
      )

    [
      {change.log_offset,
       %{
         key: change.key,
         value: take_pks_or_all(change.old_record, pk_cols, replica),
         headers: headers
       }}
    ]
  end

  # `old_key` is nil when it's unchanged. This is not possible when there is no PK defined.
  defp build_log_items(
         %Changes.UpdatedRecord{old_key: nil} = change,
         txids,
         txids8,
         pk_cols,
         replica
       ) do
    headers =
      %{
        operation: :update,
        txids: txids,
        relation: Tuple.to_list(change.relation),
        lsn: Integer.to_string(change.log_offset.tx_offset),
        op_position: change.log_offset.op_offset
      }
      |> put_if_true(:txids8, txids8)
      |> put_if_true(:last, change.last?)
      |> put_if_true(:tags, change.move_tags != [], change.move_tags)
      |> put_if_true(:removed_tags, change.move_tags != [], change.removed_move_tags)
      |> put_if_true(
        :active_conditions,
        change.active_conditions != [],
        change.active_conditions
      )

    item = build_update_item(change, headers, pk_cols, replica)
    [{change.log_offset, item}]
  end

  defp build_log_items(%Changes.UpdatedRecord{} = change, txids, txids8, pk_cols, replica) do
    new_offset = LogOffset.increment(change.log_offset)
    relation = Tuple.to_list(change.relation)

    delete_headers =
      %{
        operation: :delete,
        txids: txids,
        relation: relation,
        key_change_to: change.key,
        lsn: Integer.to_string(change.log_offset.tx_offset),
        op_position: change.log_offset.op_offset
      }
      |> put_if_true(:txids8, txids8)
      |> put_if_true(
        :tags,
        change.move_tags != [],
        change.move_tags ++ change.removed_move_tags
      )
      |> put_if_true(
        :active_conditions,
        change.active_conditions != [],
        change.active_conditions
      )

    insert_headers =
      %{
        operation: :insert,
        txids: txids,
        relation: relation,
        key_change_from: change.old_key,
        lsn: Integer.to_string(new_offset.tx_offset),
        op_position: new_offset.op_offset
      }
      |> put_if_true(:txids8, txids8)
      |> put_if_true(:last, change.last?)
      |> put_if_true(:tags, change.move_tags != [], change.move_tags)
      |> put_if_true(
        :active_conditions,
        change.active_conditions != [],
        change.active_conditions
      )

    [
      {change.log_offset,
       %{
         key: change.old_key,
         value: take_pks_or_all(change.old_record, pk_cols, replica),
         headers: delete_headers
       }},
      {new_offset,
       %{
         key: change.key,
         value: change.record,
         headers: insert_headers
       }}
    ]
  end

  def expected_offset_after_split(%Changes.UpdatedRecord{old_key: x, log_offset: offset})
      when not is_nil(x),
      do: LogOffset.increment(offset)

  def expected_offset_after_split(%{log_offset: offset}), do: offset

  defp take_pks_or_all(record, _pks, :full), do: record
  defp take_pks_or_all(record, [], :default), do: record
  defp take_pks_or_all(record, pks, :default), do: Map.take(record, pks)

  defp build_update_item(
         %{key: key, record: record, changed_columns: changed_columns},
         headers,
         pk_cols,
         :default
       ) do
    %{
      key: key,
      headers: headers,
      value: Map.take(record, Enum.concat(pk_cols, changed_columns))
    }
  end

  defp build_update_item(
         %{key: key, record: record, old_record: old_record, changed_columns: changed_columns},
         headers,
         _pk_cols,
         :full
       ) do
    %{
      key: key,
      headers: headers,
      value: record,
      old_value: Map.take(old_record, MapSet.to_list(changed_columns))
    }
  end

  def merge_updates(u1, u2) when is_map_key(u1, "old_value") or is_map_key(u2, "old_value") do
    %{
      "key" => u1["key"],
      "headers" => Map.take(u1["headers"], ["operation", "relation"]),
      "value" => Map.merge(u1["value"], u2["value"]),
      # When merging old values, we give preference to the older u1
      "old_value" => Map.merge(u2["old_value"] || %{}, u1["old_value"] || %{})
    }
  end

  def merge_updates(u1, u2) do
    %{
      "key" => u1["key"],
      "headers" => Map.take(u1["headers"], ["operation", "relation"]),
      "value" => Map.merge(u1["value"], u2["value"])
    }
  end

  def keep_generic_headers(item) do
    Map.update!(item, "headers", &Map.take(&1, ["operation", "relation"]))
  end
end
