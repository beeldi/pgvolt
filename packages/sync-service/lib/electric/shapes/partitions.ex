defmodule Electric.Shapes.Partitions do
  @moduledoc ~S"""
  Keeps track of shapes defined on partitioned tables and re-writes
  transactions to send an equivalent change on the root partitioned table for
  every change to a partition of that table.
  """
  alias Electric.Postgres.Inspector
  alias Electric.Replication.Changes.Relation
  alias Electric.Replication.Changes.TruncatedRelation
  alias Electric.Replication.Changes.TransactionFragment

  defstruct [:inspector, active: 0, partitions: %{}, partition_ownership: %{}]

  @type partition_table :: Electric.relation()
  @type root_table :: Electric.relation()
  @type shape_id :: term()
  @type t :: %__MODULE__{
          inspector: Inspector.inspector(),
          active: non_neg_integer(),
          partitions: %{partition_table() => [root_table()]},
          partition_ownership: %{Electric.relation() => MapSet.t(shape_id())}
        }
  @type options :: [{:inspector, Inspector.inspector()}]

  @spec new(options()) :: t()
  def new(opts) when is_list(opts) do
    {:ok, inspector} = Keyword.fetch(opts, :inspector)
    %__MODULE__{inspector: inspector}
  end

  @doc """
  Update the partition information table with the given shape.

  If the shape is  defined on a partitioned table (not a partition of that
  table) then this will expand the mapping function to add a change to the
  partition root for every change to a partition of that root.
  """
  @spec add_shape(t(), shape_id(), Electric.Shapes.Shape.t()) ::
          {:ok, t()} | {:error, term()}
  def add_shape(%__MODULE__{} = state, shape_id, shape) do
    add_shapes(state, {shape.root_table_id, shape.root_table}, MapSet.new([shape_id]))
  end

  @doc """
  Introspects a root table ahead of `add_shape/3` or `add_shapes/3`, from any process, for the
  inspector to have it cached by then. Whatever the introspection finds, or fails to, is left to
  them.
  """
  @spec preload_root_table(t(), Electric.relation_id()) :: :ok
  def preload_root_table(%__MODULE__{inspector: inspector}, root_table_id) do
    _ = Inspector.load_relation_info(root_table_id, inspector)
    :ok
  end

  @doc """
  `add_shape/3` for every shape in `shape_ids`, all of them on the same root table, with one
  introspection of that table.
  """
  @spec add_shapes(t(), Electric.oid_relation(), MapSet.t(shape_id())) ::
          {:ok, t()} | {:error, term()}
  def add_shapes(%__MODULE__{} = state, {root_table_id, root_table}, shape_ids) do
    case Inspector.load_relation_info(root_table_id, state.inspector) do
      {:ok, relation} ->
        children = List.wrap(Map.get(relation, :children, []))

        state =
          state
          |> Map.update!(:partitions, fn partitions ->
            Enum.reduce(children, partitions, fn child, partitions ->
              # a partition of a partition is below more than one table that shapes can be on
              Map.update(partitions, child, [root_table], &Enum.uniq([root_table | &1]))
            end)
          end)
          |> Map.update!(:partition_ownership, fn ownership ->
            [root_table | children]
            |> Enum.reduce(ownership, fn relation, relation_ownership ->
              Map.update(
                relation_ownership,
                relation,
                shape_ids,
                &MapSet.union(&1, shape_ids)
              )
            end)
          end)
          |> update_active()

        {:ok, state}

      :table_not_found ->
        # tables that don't exist will be caught later in the stack (hard to
        # run a snapshot against a non-existent table)
        {:ok, state}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Remove a shape that was previously added under the given id.

  If that shape was defined on a partitioned table, this will clean up the
  partition mapping table.
  """
  @spec remove_shape(t(), shape_id()) :: t()
  def remove_shape(%__MODULE__{} = state, shape_id) do
    state
    |> Map.update!(:partition_ownership, fn ownership ->
      Map.new(ownership, fn {relation, shape_ids} ->
        {relation, MapSet.delete(shape_ids, shape_id)}
      end)
    end)
    |> clean_up_partitions()
  end

  defp clean_up_partitions(state) do
    {empty, full} =
      Enum.split_with(state.partition_ownership, fn {_relation, shape_ids} ->
        MapSet.size(shape_ids) == 0
      end)

    remove_relations = Enum.map(empty, &elem(&1, 0))

    %{state | partition_ownership: Map.new(full)}
    |> Map.update!(:partitions, fn partitions ->
      Enum.reduce(remove_relations, partitions, &Map.delete(&2, &1))
    end)
    |> update_active()
  end

  defp update_active(state) do
    %{state | active: map_size(state.partitions)}
  end

  @doc """
  Handle relation changes from the replication stream,
  expanding changes to partitions into the partition root as appropriate.
  """
  @spec handle_relation(t(), Relation.t()) :: {:ok, t()} | {:error, term()}
  def handle_relation(%__MODULE__{} = state, %Relation{} = relation) do
    table = table(relation)

    case load_roots(state, relation.id) do
      {:ok, []} ->
        # not a partition (any more): a detached partition, a plain table recreated under a
        # dropped partition's name, or a table dropped (or dropped and recreated under a new oid)
        # between the relation message being written to the WAL and us introspecting it. It must
        # stop sending its changes to the old root
        {:ok, forget_partition(state, table)}

      {:ok, roots} ->
        {:ok, state |> Map.update!(:partitions, &Map.put(&1, table, roots)) |> update_active()}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # The tables a table is a partition of, from its parent up to the root
  defp load_roots(state, relation_id) do
    with {:ok, %{parent: {_, _} = parent}} <-
           Inspector.load_relation_info(relation_id, state.inspector),
         {:ok, {parent_id, _}} <- Inspector.load_relation_oid(parent, state.inspector),
         {:ok, roots} <- load_roots(state, parent_id) do
      {:ok, [parent | roots]}
    else
      {:ok, _not_a_partition} -> {:ok, []}
      :table_not_found -> {:ok, []}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  The tables that changes to `relation` are expanded to: the ones it is a partition of.
  """
  @spec roots(t(), partition_table()) :: [root_table()]
  def roots(%__MODULE__{partitions: partitions}, relation), do: Map.get(partitions, relation, [])

  @doc """
  Whether any shape reads `relation`, directly or as a partition of its root table.
  """
  @spec read_by_shapes?(t(), Electric.relation()) :: boolean()
  def read_by_shapes?(%__MODULE__{partition_ownership: ownership}, relation),
    do: is_map_key(ownership, relation)

  # Changes are mapped to their root by table name, so a stale entry would send the changes of the
  # next table with that name to the old root. Only the mapping goes: `partition_ownership` keeps
  # the old root's claim, so re-attaching the table maps it back.
  defp forget_partition(state, table) do
    state |> Map.update!(:partitions, &Map.delete(&1, table)) |> update_active()
  end

  @doc """
  Handle transaction fragments from the replication stream, updating the partition mapping as appropriate.
  """

  # no shapes on partitioned tables is probably the overwhelming majority of
  # cases, so let's shortcut to avoid churn
  @spec handle_txn_fragment(t(), TransactionFragment.t()) :: {t(), TransactionFragment.t()}
  def handle_txn_fragment(%__MODULE__{active: 0} = state, %TransactionFragment{} = txn_fragment) do
    {state, txn_fragment}
  end

  def handle_txn_fragment(
        %__MODULE__{} = state,
        %TransactionFragment{changes: changes} = txn_fragment
      ) do
    {state, %{txn_fragment | changes: expand_changes(changes, state)}}
  end

  defp expand_changes(changes, %__MODULE__{} = state) do
    Enum.flat_map(changes, &expand_change(&1, state))
  end

  # Truncate handling:
  # - Truncate partition root: truncation of the root plus all partitions
  #   if you truncate the root then your basically emptying it and all partitions
  #
  # - Truncate partition: truncate that partition plus the partition root
  #   truncating a partition empties it and also invalidates the contents of
  #   any shapes on the root. other partitions are untouched as, by definition,
  #   they don't overlap with the truncated partition.
  defp expand_change(%TruncatedRelation{relation: relation} = change, state) do
    [
      change
      | state |> truncation_dependencies(relation) |> Enum.map(&%{change | relation: &1})
    ]
  end

  defp expand_change(%{relation: relation} = change, state) do
    [
      change
      | state.partitions
        |> Map.get(relation, [])
        |> Enum.map(&%{change | relation: &1})
    ]
  end

  defp table(%{schema: schema, table: table}), do: {schema, table}

  defp truncation_dependencies(state, root_or_partition) do
    state.partitions
    |> Map.get(root_or_partition, [])
    |> MapSet.new()
    |> MapSet.union(
      state
      |> invert_partition_map()
      |> Map.get(root_or_partition, [])
      |> MapSet.new()
    )
    |> MapSet.delete(root_or_partition)
    |> MapSet.to_list()
  end

  defp invert_partition_map(%__MODULE__{partitions: partitions}) do
    Enum.reduce(partitions, %{}, fn {partition, roots}, inverted when is_list(roots) ->
      Enum.reduce(roots, inverted, fn root, inverted ->
        Map.update(inverted, root, [partition], &[partition | &1])
      end)
    end)
  end
end
