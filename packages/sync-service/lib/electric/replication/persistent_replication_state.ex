defmodule Electric.Replication.PersistentReplicationState do
  require Logger
  alias Electric.PersistentKV
  alias Electric.Postgres.Inspector
  alias Electric.Replication.Changes

  @type opts() :: [
          stack_id: String.t(),
          persistent_kv: Electric.PersistentKV.t()
        ]

  @base_tracked_relations %{
    table_to_id: %{},
    id_to_table_info: %{}
  }

  @typedoc """
  `uncompared_columns` is there while a relation is handled: per table, the columns its shapes were
  built with, until they have been compared with the current ones.
  """
  @type tracked_relations :: %{
          required(:table_to_id) => %{{String.t(), String.t()} => Changes.relation_id()},
          required(:id_to_table_info) => %{Changes.relation_id() => Changes.Relation.t()},
          optional(:uncompared_columns) => %{
            Changes.relation_id() => {{String.t(), String.t()}, [Inspector.column_info(), ...]}
          }
        }

  @spec set_tracked_relations(tracked_relations, opts()) :: :ok
  def set_tracked_relations(tracked_relations, opts) do
    set("tracked_relations", tracked_relations, opts)
  end

  @spec get_tracked_relations(opts()) :: tracked_relations()
  def get_tracked_relations(opts) do
    case get("tracked_relations", opts) do
      {:ok, tracked_relations} ->
        tracked_relations

      {:error, :not_found} ->
        @base_tracked_relations

      {:error, reason} ->
        Logger.warning(
          "Could not read the tracked relations (#{inspect(reason)}), starting from empty. " <>
            "They are repopulated from the replication stream."
        )

        @base_tracked_relations
    end
  end

  @spec reset(opts()) :: :ok
  def reset(opts) do
    set_tracked_relations(@base_tracked_relations, opts)
  end

  @spec set(String.t(), any(), opts()) :: :ok
  defp set(key, value, opts) do
    persistent_kv = Access.fetch!(opts, :persistent_kv)
    stack_id = Access.fetch!(opts, :stack_id)
    PersistentKV.set(persistent_kv, "#{stack_id}:#{key}", value)
  end

  @spec get(String.t(), opts()) :: {:ok, any()} | {:error, term()}
  defp get(key, opts) do
    persistent_kv = Access.fetch!(opts, :persistent_kv)
    stack_id = Access.fetch!(opts, :stack_id)
    PersistentKV.get(persistent_kv, "#{stack_id}:#{key}")
  end
end
