defmodule Electric.Replication.Eval.Parser do
  require Logger

  alias Electric.Replication.Eval.Walker
  alias Electric.Utils
  alias Electric.Replication.PostgresInterop.Casting
  import Electric.Replication.PostgresInterop.Casting
  alias Electric.Replication.Eval.Env
  alias Electric.Replication.Eval.Lookups
  alias Electric.Replication.Eval.Expr

  defmodule Const do
    defstruct [:value, :type, :meta, location: 0]

    defimpl Inspect do
      import Inspect.Algebra

      def inspect(%Const{value: value}, opts) do
        concat(["#Const(", to_doc(value, opts), ")"])
      end
    end

    defimpl Electric.Shapes.Shape.Comparable do
      def comparable(%Const{} = const), do: %{const | location: 0}
    end
  end

  defmodule UnknownConst do
    defstruct [:value, :meta, location: 0]

    defimpl Electric.Shapes.Shape.Comparable do
      def comparable(%UnknownConst{} = unknown_const), do: %{unknown_const | location: 0}
    end
  end

  defmodule Ref do
    defstruct [:path, :type, :collation, location: 0]

    defimpl Inspect do
      import Inspect.Algebra

      def inspect(%Ref{path: path}, _opts) do
        concat(["#Ref(", Enum.join(path, "."), ")"])
      end
    end

    defimpl Electric.Shapes.Shape.Comparable do
      def comparable(%Ref{} = ref), do: %{ref | location: 0}
    end
  end

  defmodule Array do
    defstruct [:elements, :type, location: 0]

    defimpl Inspect do
      import Inspect.Algebra

      def inspect(%Array{elements: elements}, opts) do
        concat(["#Array(", to_doc(elements, opts), ")"])
      end
    end

    defimpl Electric.Shapes.Shape.Comparable do
      def comparable(%Array{} = array), do: %{array | location: 0}
    end
  end

  defmodule RowExpr do
    defstruct [:elements, :type, :location]
  end

  defmodule Func do
    defstruct [
      :args,
      :type,
      :implementation,
      :name,
      strict?: true,
      immutable?: true,
      # Allows treating one argument position as an array-mapped input without introducing
      # anonymous function nodes into the eval AST.
      map_over_array_in_pos: nil,
      # Variadic arguments are packed into a single array-like AST node at this position.
      variadic_arg: nil,
      location: 0
    ]

    defimpl Inspect do
      import Inspect.Algebra

      def inspect(%Func{args: args, name: name}, opts) do
        concat(["Func(", name, ")", to_doc(args, opts)])
      end
    end

    defimpl Electric.Shapes.Shape.Comparable do
      alias Electric.Shapes.Shape.Comparable

      def comparable(%Func{} = func),
        do: %{func | location: 0, args: Enum.map(func.args, &Comparable.comparable/1)}
    end

    @doc """
    Apply a function to already-evaluated arguments.

    Shared by the parser's constant folding and the runner so the two cannot answer the same
    call differently -- they did, and both were wrong the same way.

    `strict?` is checked per element in the array-mapped case, not once over the whole array.
    The array itself is not nil, so a caller's own strictness check passes and every element
    reaches the operator, nils included -- and a strict operator must answer unknown for those
    rather than compare them.
    """
    @spec apply_to(%__MODULE__{}, [term()]) :: term()
    def apply_to(func, args)

    def apply_to(%__MODULE__{type: :numeric, name: op, map_over_array_in_pos: nil} = func, args)
        when op in [~s|"+"|, ~s|"-"|, ~s|"*"|, ~s|"@"|] do
      if Enum.any?(args, &is_struct(&1, Decimal)) do
        Casting.decimal_arithmetic(op, args)
      else
        numeric_arithmetic(func, args)
      end
    end

    def apply_to(%__MODULE__{map_over_array_in_pos: nil} = func, args),
      do: invoke(func.implementation, args)

    def apply_to(%__MODULE__{map_over_array_in_pos: pos} = func, args) do
      apply_to_element = &invoke(func.implementation, List.replace_at(args, pos, &1))

      mapper =
        case func.strict? do
          true ->
            fn
              nil -> nil
              element -> apply_to_element.(element)
            end

          false ->
            apply_to_element
        end

      case Enum.at(args, pos) do
        # A cast keeps an array's lower bounds, and `ANY`/`ALL` read only its elements.
        %PgInterop.Array.Bounded{elements: elements} = array ->
          %{array | elements: Electric.Utils.deep_map(elements, mapper)}

        array ->
          Electric.Utils.deep_map(array, mapper)
      end
    end

    defp numeric_arithmetic(func, args) do
      case invoke(func.implementation, args) do
        value when value === -0.0 ->
          if Enum.any?(args, &(&1 === 0.0 or &1 === 0)), do: 0.0, else: value

        value ->
          value
      end
    end

    # Stored comparisons, including ANY and ALL, carry the Kernel function itself.
    # A Decimal must compare by value even when the other operand is a number.
    @numeric_orders %{
      &Kernel.==/2 => [:eq],
      &Kernel.!=/2 => [:lt, :gt],
      &Kernel.</2 => [:lt],
      &Kernel.<=/2 => [:lt, :eq],
      &Kernel.>/2 => [:gt],
      &Kernel.>=/2 => [:gt, :eq]
    }

    defp invoke(fun, [left, right] = args)
         when is_function(fun, 2) and (is_struct(left, Decimal) or is_struct(right, Decimal)) do
      case @numeric_orders do
        %{^fun => orders} -> Casting.compare_numeric(left, right) in orders
        _ -> apply(fun, args)
      end
    end

    defp invoke({module, fun}, args), do: apply(module, fun, args)
    defp invoke({module, fun, extra_args}, args), do: apply(module, fun, args ++ extra_args)
    defp invoke(fun, args), do: apply(fun, args)
  end

  @valid_types (Electric.Postgres.supported_types() ++
                  Electric.Postgres.supported_types_only_in_functions())
               |> Enum.map(&Atom.to_string/1)

  @type tree_part :: %Const{} | %Ref{} | %Func{} | %Array{}
  @type refs_map :: %{optional([String.t(), ...]) => Env.pg_type()}
  @type parse_opt ::
          {:env, Env.t()}
          | {:refs, refs_map()}
          | {:params, %{String.t() => String.t()}}
          | {:validate_live?, boolean()}
          | {:collations, %{optional([String.t()]) => boolean() | nil}}
          | {:default_collation_byte_order?, boolean()}
          | {:nondeterministic_collations, [[String.t()]]}
          | {:max_depth, pos_integer() | :infinity}

  @prefix_length String.length("SELECT 1 WHERE ")

  # The longest query libpg_query reads, the prefix above included: it refuses 64 KB.
  @max_query_bytes 65_535

  # `x IN (...)`, `BETWEEN SYMMETRIC` and `IS DISTINCT FROM` repeat their operands in the tree.
  @max_expanded_terms 150_000

  @doc """
  The longest where clause, in bytes, that the parser reads.
  """
  @spec max_where_bytes() :: pos_integer()
  def max_where_bytes, do: @max_query_bytes - @prefix_length

  def validate_order_by(order_by, columns) do
    wrapper = "SELECT 1 ORDER BY #{order_by}"

    case PgQuery.parse(wrapper) do
      {:ok, %{stmts: [%{stmt: %{node: {:select_stmt, stmt}}}]}} ->
        do_validate_order_by(stmt, columns)

      {:ok, _} ->
        {:error, "Unexpected `;` in order by"}

      {:error, %{cursorpos: loc, message: reason}} when is_integer(loc) ->
        {:error, "At location #{loc}: #{reason}"}

      {:error, %{message: reason}} ->
        {:error, reason}
    end
  end

  defp do_validate_order_by(%PgQuery.SelectStmt{sort_clause: sort_clause} = select_stmt, columns) do
    with :ok <- sort_keys_only(select_stmt),
         {:ok, _} <-
           Walker.reduce(
             %Array{elements: sort_clause},
             &check_valid_refs/3,
             :ok,
             Map.new(columns, fn %{name: name} -> {[name], :unknown} end)
           ),
         {:ok, deparsed} <- deparse_order_by(sort_clause) do
      {:ok, deparsed}
    else
      {:error, {location, reason}} ->
        {:error, "At location #{location}: #{reason}"}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @order_by_fields [:target_list, :sort_clause, :__uf__]
  @sort_keys_only Map.drop(
                    %PgQuery.SelectStmt{op: :SETOP_NONE, limit_option: :LIMIT_OPTION_DEFAULT},
                    @order_by_fields
                  )

  defp sort_keys_only(select_stmt) do
    if Map.drop(select_stmt, @order_by_fields) == @sort_keys_only,
      do: :ok,
      else: {:error, "malformed query ending with SQL clauses"}
  end

  defp deparse_order_by(sort_clause) do
    %PgQuery.ParseResult{
      version: 170_007,
      stmts: [
        %PgQuery.RawStmt{
          stmt: %PgQuery.Node{node: {:select_stmt, %PgQuery.SelectStmt{sort_clause: sort_clause}}}
        }
      ]
    }
    |> PgQuery.protobuf_to_query()
    |> case do
      {:ok, "SELECT ORDER BY " <> order_by_part} ->
        {:ok, order_by_part}

      {:ok, _} ->
        {:error, "Failed to extract ORDER BY clause from deparsed query"}

      {:error, reason} ->
        {:error, "Failed to deparse ORDER BY: #{inspect(reason)}"}
    end
  end

  defp check_valid_refs(%PgQuery.ColumnRef{} = ref, _, refs) do
    with {:ok, {%Ref{}, _}} <- query_to_ast(ref, %{refs: refs}) do
      {:ok, :ok}
    end
  end

  defp check_valid_refs(%PgQuery.ParamRef{number: number, location: location}, _, _) do
    {:error, {location, "parameter $#{number} is not supported in ORDER BY clauses"}}
  end

  # Structural nodes that are always present in valid ORDER BY clauses
  defp check_valid_refs(%PgQuery.SortBy{}, _, _), do: {:ok, :ok}
  # Postgres alone sorts a subset, so unlike in a where clause any collation it knows is fine. Its
  # answer to a schema would tell a client which schemas the database has.
  defp check_valid_refs(%PgQuery.CollateClause{collname: name, location: location}, _, _) do
    case Enum.map(name, fn %PgQuery.Node{node: {:string, %{sval: part}}} -> part end) do
      [_name] ->
        {:ok, :ok}

      ["pg_catalog", _name] ->
        {:ok, :ok}

      _ ->
        {:error, {location, "a collation is named without its schema, unless it is pg_catalog"}}
    end
  end

  defp check_valid_refs(%PgQuery.Node{}, _, _), do: {:ok, :ok}
  defp check_valid_refs(%PgQuery.String{}, _, _), do: {:ok, :ok}
  defp check_valid_refs(%PgQuery.A_Const{}, _, _), do: {:ok, :ok}
  defp check_valid_refs(%Array{}, _, _), do: {:ok, :ok}

  # Reject everything else: subqueries, function calls, type casts, expressions, etc.
  defp check_valid_refs(%{location: location} = node, _, _) do
    {:error,
     {location, "#{node_type_name(node)} expressions are not allowed in ORDER BY clauses"}}
  end

  defp check_valid_refs(node, _, _) do
    {:error, {0, "#{node_type_name(node)} expressions are not allowed in ORDER BY clauses"}}
  end

  defp node_type_name(%struct{}), do: struct |> Module.split() |> List.last()
  defp node_type_name(_), do: "unknown"

  def extract_subqueries(ast) do
    with {:ok, subqueries} <-
           Walker.reduce(
             ast,
             fn
               %PgQuery.SubLink{subselect: %{node: {:select_stmt, stmt}}}, acc, _ ->
                 {:ok, [stmt | acc]}

               _, acc, _ ->
                 {:ok, acc}
             end,
             []
           ) do
      # Reverse to match the order they're encountered during AST traversal
      {:ok, Enum.reverse(subqueries)}
    end
  end

  def extract_parts_from_select(select) when is_binary(select) do
    case PgQuery.parse(select) do
      {:ok, %{stmts: [%{stmt: %{node: {:select_stmt, stmt}}}]}} ->
        extract_parts_from_select(stmt)

      {:ok, _} ->
        {:error, "Expected exactly one SELECT statement"}

      {:error, %{cursorpos: loc, message: reason}} when is_integer(loc) ->
        {:error, "At location #{loc}: #{reason}"}

      {:error, %{message: reason}} ->
        {:error, reason}
    end
  end

  def extract_parts_from_select(%PgQuery.SelectStmt{} = stmt) do
    with {:ok, columns} <- extract_columns(stmt.target_list),
         {:ok, from} <- extract_from(stmt.from_clause),
         :ok <- validate_select_stmt(stmt) do
      {:ok, {columns, from, stmt.where_clause}}
    end
  end

  defp validate_select_stmt(%PgQuery.SelectStmt{} = stmt)
       when stmt.distinct_clause != []
       when stmt.group_clause != []
       when stmt.having_clause != nil
       when stmt.window_clause != []
       when stmt.limit_offset != nil
       when stmt.sort_clause != []
       when stmt.locking_clause != []
       when stmt.with_clause != nil do
    {:error, "SELECT statement must not contain any clauses"}
  end

  defp validate_select_stmt(%PgQuery.SelectStmt{}), do: :ok

  defp extract_columns(target_list) do
    Enum.reduce_while(target_list, {:ok, []}, fn elem, {:ok, acc} ->
      case elem do
        %{
          node:
            {:res_target,
             %PgQuery.ResTarget{
               val: %{
                 node:
                   {:column_ref,
                    %PgQuery.ColumnRef{
                      fields: [
                        %{node: {:string, %PgQuery.String{sval: column_name}}}
                      ]
                    }}
               }
             }}
        } ->
          {:cont, {:ok, [column_name | acc]}}

        %{node: {:res_target, %PgQuery.ResTarget{location: loc}}} ->
          {:halt, {:error, "At location #{loc}: Expected a plain column reference"}}
      end
    end)
    |> case do
      {:ok, acc} -> {:ok, Enum.reverse(acc)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp extract_from(from_clause) do
    case from_clause do
      [
        %PgQuery.Node{
          node:
            {:range_var,
             %PgQuery.RangeVar{
               relname: table_name,
               schemaname: schema_name
             }}
        }
      ] ->
        schema_name = if schema_name == "", do: "public", else: schema_name
        {:ok, {schema_name, table_name}}

      _ ->
        {:error, "Expected a single table reference"}
    end
  end

  @doc """
  Parses a query into a Postgres AST
  """
  def parse_query(query, opts \\ [])
  def parse_query(nil, _opts), do: {:ok, nil}

  def parse_query(query, opts) when is_binary(query) do
    with :ok <- check_where_nesting(query, opts), do: get_where_internal_ast(query)
  end

  def parse_query(ast, _opts) when is_map(ast), do: {:ok, ast}

  # The clause is turned back into SQL by libpg_query (`rebuild_query_with_substituted_parts/2`),
  # which recurses on the C stack of the scheduler thread running it, one frame per level, and
  # checks no depth of its own. This limit keeps that recursion well inside the stack; no
  # hand-written clause comes near it. Every field is walked, the body of a subquery included,
  # since the deparser descends into all of them.
  #
  # `max_depth: :infinity` is for the text of a clause a shape was created with, read again: it was
  # turned back into SQL once already, so the limit would only refuse a shape created before it.
  @max_expression_depth 100

  def validate_where_ast(ast, opts) do
    max_depth = Keyword.get(opts, :max_depth, @max_expression_depth)

    if max_depth == :infinity or nested_within?(ast, max_depth) do
      validate_shallow_where_ast(ast, opts)
    else
      {:error, "the where clause nests deeper than #{max_depth} levels"}
    end
  end

  defp nested_within?(%PgQuery.Node{node: {_kind, inner}}, budget),
    do: budget > 0 and nested_within?(inner, budget - 1)

  defp nested_within?(%_{} = node, budget),
    do: node |> Map.from_struct() |> Map.values() |> nested_within?(budget)

  defp nested_within?(list, budget) when is_list(list),
    do: Enum.all?(list, &nested_within?(&1, budget))

  defp nested_within?(_value, _budget), do: true

  # libpg_query parses on the scheduler's C stack; the default one overflows from a scanned depth of 2,400.
  @max_scanned_where_depth 1_000
  @max_scanned_order_by_depth 100

  @doc false
  @spec check_order_by_nesting(String.t()) :: :ok | {:error, String.t()}
  def check_order_by_nesting(order_by) do
    check_scanned_depth(
      order_by,
      @max_scanned_order_by_depth,
      "the order by clause nests deeper than #{@max_scanned_order_by_depth} levels"
    )
  end

  defp check_where_nesting(query, opts) do
    case Keyword.get(opts, :max_depth, @max_expression_depth) do
      :infinity ->
        :ok

      max_depth ->
        check_scanned_depth(
          query,
          @max_scanned_where_depth,
          "the where clause nests deeper than #{max_depth} levels"
        )
    end
  end

  defp check_scanned_depth(text, limit, message) do
    case PgQuery.Parser.scan_query(text) do
      {:ok, scan_result} ->
        if scanned_depth(scan_result) > limit, do: {:error, message}, else: :ok

      {:error, _} ->
        :ok
    end
  end

  @scan_openers [:ASCII_40, :ASCII_91, :CASE]
  @scan_closers [:ASCII_41, :ASCII_93, :END_P]
  @scan_separators [:ASCII_44, :AND, :OR, :WHEN, :THEN, :ELSE]

  defp scanned_depth(scan_result) do
    scan_result
    |> scanned_tokens([])
    |> Enum.reduce([{0, 0, 0}], &scan_token/2)
    |> close_scanned_groups()
  end

  defp scanned_tokens(<<>>, tokens), do: Enum.reverse(tokens)

  defp scanned_tokens(<<2::5, 2::3, rest::binary>>, tokens) do
    {size, rest} = Protox.Varint.decode(rest)
    <<token::binary-size(^size), rest::binary>> = rest
    scanned_tokens(rest, [PgQuery.ScanToken.decode!(token).token | tokens])
  end

  defp scanned_tokens(scan_result, tokens) do
    {tag, wire_type, rest} = Protox.Decode.parse_key(scan_result)
    {_value, rest} = Protox.Decode.parse_unknown(tag, wire_type, rest)
    scanned_tokens(rest, tokens)
  end

  defp scan_token(token, [{seg, child, done} | parents]) when token in @scan_openers,
    do: [{0, 0, 0}, {seg + 1, child, done} | parents]

  defp scan_token(token, [group, {seg, child, done} | parents]) when token in @scan_closers,
    do: [{seg, max(child, scanned_group_depth(group)), done} | parents]

  defp scan_token(token, [{seg, child, done} | parents]) when token in @scan_separators,
    do: [{1, 0, max(done, seg + child)} | parents]

  defp scan_token(_token, [{seg, child, done} | parents]), do: [{seg + 1, child, done} | parents]

  defp scanned_group_depth({seg, child, done}), do: 1 + max(done, seg + child)

  defp close_scanned_groups([group]), do: scanned_group_depth(group)

  defp close_scanned_groups([group, {seg, child, done} | parents]),
    do: close_scanned_groups([{seg, max(child, scanned_group_depth(group)), done} | parents])

  defp validate_shallow_where_ast(ast, opts) do
    params = Keyword.get(opts, :params, %{})
    refs = Keyword.get(opts, :refs, %{})
    env = Keyword.get(opts, :env, Env.new())
    sublink_queries = Keyword.get(opts, :sublink_queries, %{})

    env = %{
      env
      | collations: Keyword.get(opts, :collations, %{}),
        default_collation_byte_order?: Keyword.get(opts, :default_collation_byte_order?, false),
        nondeterministic_collations:
          MapSet.new(Keyword.get(opts, :nondeterministic_collations, []))
    }

    env = parser_env(env, Keyword.get(opts, :validate_live?, true))

    context = %{
      params: params,
      refs: refs,
      env: env,
      max_expanded_terms:
        if(Keyword.get(opts, :max_depth) == :infinity, do: :infinity, else: @max_expanded_terms)
    }

    with {:ok, value, computed_params} <- parse_where_stmt(ast, context),
         :ok <- validate_subquery_coalesce(value, sublink_queries, env) do
      {updated_query, qualified_sql} =
        rebuild_query_with_substituted_parts(ast, {params, computed_params, sublink_queries})

      used_refs = find_refs(value)

      with :ok <- validate_refs_castable(used_refs, env) do
        {:ok,
         %Expr{
           query: updated_query,
           qualified_sql: qualified_sql,
           eval: value,
           returns: value.type,
           used_refs: used_refs
         }}
      end
    else
      {:error, {loc, reason}} ->
        {:error, "At location #{max(loc - @prefix_length, 0)}: #{reason}"}
    end
  end

  defp parser_env(env, true), do: env

  # SQL-only subsets and reparsing stored clauses keep the previous literal handling.
  defp parser_env(env, false), do: %{env | validate_live?: false}

  # Every reference to a column of the filtered row is cast from its replication-stream text
  # before the expression runs, and one uncastable reference fails that cast for the whole
  # expression. Routing reads the failure as a match and the consumer-side evaluation reads it
  # as a non-match, so the shape would keep serving a snapshot that no live change can ever
  # update. Refuse the filter instead — the same class as the json/jsonb and bytea drops, closed
  # at the only point where it is still visible to whoever wrote the filter.
  defp validate_refs_castable(used_refs, env) do
    used_refs
    |> Env.uncastable_refs(env)
    |> case do
      [] ->
        :ok

      uncastable ->
        {:error,
         "Cannot filter on " <>
           Enum.map_join(uncastable, ", ", fn {[column], type} ->
             ~s|"#{column}" of type #{readable_type(type)}|
           end) <> ": Electric cannot parse values of that type from the replication stream"}
    end
  end

  defp readable_type({:array, subtype}), do: "#{readable_type(subtype)}[]"
  defp readable_type({:enum, name}), do: to_string(name)
  defp readable_type(type), do: to_string(type)

  @doc """
  Parses and validates a WHERE clause in PostgreSQL SQL syntax.

  Returns a tuple of `{:ok, Expr.t()}` or `{:error, String.t()}`.

  Query may contain `$1` parameter references, which will be taken from a `params` keyword argument.
  `params` must be a map with both strings and values as keys. Because we're using this query later in
  places that won't support parameter references, the `Expr` will have a `query` field that contains
  normalized query with parameters substrituted with strings with explicit type casts. For example:

  ```elixir
  {:ok, %Expr{query: "1 > '0'::int4"}} =
    Parser.parse_and_validate_expression("1 > $1", params: %{"1" => "0"})

  Query will be always be normalized, i.e. extra whitespace removed and keywords converted to upper case.
  ```
  """
  @spec parse_and_validate_expression(String.t(), [parse_opt()]) ::
          {:ok, Expr.t()} | {:error, String.t()}
  def parse_and_validate_expression(query, opts \\ [])
      when is_binary(query) and is_list(opts) do
    with :ok <- check_where_nesting(query, opts),
         {:ok, ast} <- get_where_internal_ast(query) do
      validate_where_ast(ast, opts)
    end
  end

  @spec parse_and_validate_expression!(String.t(), [parse_opt()]) :: Expr.t()
  def parse_and_validate_expression!(query, opts \\ []) when is_list(opts) do
    {:ok, value} = parse_and_validate_expression(query, opts)
    value
  end

  defp get_where_internal_ast(query) do
    case PgQuery.parse("SELECT 1 WHERE #{query}") do
      {:ok, %{stmts: [%{stmt: %{node: {:select_stmt, stmt}}}]}} ->
        extract_clause(stmt, :where_clause)

      {:ok, %{stmts: _}} ->
        {:error, ~s'unescaped ";" causing statement split'}

      {:error, %{cursorpos: loc, message: reason}} when is_integer(loc) ->
        {:error, "At location #{loc}: #{reason}"}

      {:error, %{message: reason}} ->
        {:error, reason}
    end
  end

  @empty_list_clauses [
    :distinct_clause,
    :group_clause,
    :window_clause,
    :sort_clause,
    :locking_clause,
    :from_clause
  ]
  @nil_clauses [:having_clause, :limit_clause, :with_clause, :where_clause]
  @all_clauses @empty_list_clauses ++ @nil_clauses

  defp extract_clause(stmt, clause) when clause in @all_clauses do
    empty_list_extra_suffixes =
      stmt
      |> Map.take(@empty_list_clauses -- [clause])
      |> Enum.find(fn {_, value} -> value != [] end)

    nil_extra_suffixes =
      stmt
      |> Map.take(@nil_clauses -- [clause])
      |> Enum.find(fn {_, value} -> not is_nil(value) end)

    if is_nil(empty_list_extra_suffixes) and is_nil(nil_extra_suffixes) do
      {:ok, Map.fetch!(stmt, clause)}
    else
      {:error, "malformed query ending with SQL clauses"}
    end
  end

  defp parse_where_stmt(stmt, %{env: env} = context) do
    with {:ok, {ast, %{resolved_params: resolved_params}}} <- query_to_ast(stmt, context),
         :ok <- refuse_rows([ast]),
         {:ok, result} <- reduce_node(ast, env) do
      case result do
        %UnknownConst{} = unknown -> {:ok, infer_unknown(unknown), resolved_params}
        value -> {:ok, value, resolved_params}
      end
    end
  end

  defp query_to_ast(stmt, context) do
    max_terms = Map.get(context, :max_expanded_terms, @max_expanded_terms)

    Walker.accumulating_fold(
      stmt,
      fn node, children, acc, ctx ->
        with :ok <- validate_row_position(node, children),
             do: node_to_ast(node, children, acc, ctx)
      end,
      fn preimage, postimage, _, acc, _ ->
        with {:ok, acc} <- maybe_save_used_param(acc, postimage, max_terms) do
          if is_struct(preimage, PgQuery.SubLink) do
            {:ok, %{acc | encountered_sublinks: acc.encountered_sublinks + 1}}
          else
            {:ok, acc}
          end
        else
          {:error, :too_many_terms} ->
            {:error,
             {Map.get(preimage, :location, 0),
              "the where clause expands to more than #{max_terms} terms once repeated operands are counted"}}

          error ->
            error
        end
      end,
      %{used_params: MapSet.new(), resolved_params: %{}, encountered_sublinks: 0},
      context
    )
  end

  # The evaluator has no composite values. A row can be compared with other rows, looked up in a
  # subquery and tested for null, each of which works on its elements; it has no meaning elsewhere.
  @row_operator_kinds [
    :AEXPR_OP,
    :AEXPR_IN,
    :AEXPR_BETWEEN,
    :AEXPR_NOT_BETWEEN,
    :AEXPR_BETWEEN_SYM,
    :AEXPR_NOT_BETWEEN_SYM
  ]

  defp validate_row_position(%PgQuery.A_Expr{kind: kind}, _) when kind in @row_operator_kinds,
    do: :ok

  defp validate_row_position(%struct{}, _)
       when struct in [PgQuery.Node, PgQuery.List, PgQuery.NullTest, PgQuery.SubLink],
       do: :ok

  defp validate_row_position(_node, children),
    do: children |> Map.values() |> List.flatten() |> refuse_rows()

  defp refuse_rows(nodes) do
    case Enum.find(nodes, &is_struct(&1, RowExpr)) do
      nil -> :ok
      %RowExpr{location: location} -> {:error, {location, "a row is not supported here"}}
    end
  end

  defp maybe_save_used_param(acc, postimage, max_terms) when is_struct(postimage) do
    acc
    |> count_used_param(postimage)
    |> save_used_param(postimage, max_terms)
  end

  defp maybe_save_used_param(acc, _, _), do: {:ok, acc}

  defp count_used_param(acc, %UnknownConst{meta: %{param_ref: ref}}),
    do:
      Map.update(acc, :used_params, MapSet.new([to_string(ref)]), &MapSet.put(&1, to_string(ref)))

  defp count_used_param(acc, _), do: acc

  defp save_used_param(acc, param, max_terms) do
    # Given an AST, we want to find any arguments that used to be refs but got replaced.
    # We'll save them so that they can be reused thus avoiding type conflicts.
    # Main mapper from query to AST can return nested AST, so we need to accumulating_fold the
    # returned AST. We're also double-checking that any const we see matches other consts
    # in case there is a type mismatch within one AST level.
    Walker.reduce(
      param,
      fn
        _, {_acc, terms}, _ when is_integer(max_terms) and terms >= max_terms ->
          {:error, :too_many_terms}

        %Const{meta: %{param_ref: ref}, type: type} = const, {acc, terms}, _ ->
          case Map.fetch(acc.resolved_params, ref) do
            {:ok, %Const{type: ^type}} ->
              {:ok, {acc, terms + 1}}

            :error ->
              {:ok,
               {%{acc | resolved_params: Map.put(acc.resolved_params, ref, %{const | meta: %{}})},
                terms + 1}}

            {:ok, %Const{type: other_type}} ->
              {:error, "type conflict for $#{ref}: #{readable(type)} and #{readable(other_type)}"}
          end

        _, {acc, terms}, _ ->
          {:ok, {acc, terms + 1}}
      end,
      {acc, 0}
    )
    |> without_term_count()
  end

  defp without_term_count({:ok, {acc, _terms}}), do: {:ok, acc}
  defp without_term_count(error), do: error

  @exact_integer_cast "exact_integer_cast"

  defp reduce_node(%Const{} = const, env), do: validate_exact_integers(const, env)
  defp reduce_node(%Ref{} = ref, _env), do: {:ok, ref}
  defp reduce_node(%UnknownConst{} = unknown, _env), do: {:ok, unknown}

  defp reduce_node(%Array{elements: elements} = array, env) do
    with {:ok, elements} <- Utils.map_while_ok(elements, &reduce_node(&1, env)),
         {:ok, reduced} <- do_maybe_reduce(%{array | elements: elements}) do
      validate_exact_integers(reduced, env)
    end
  end

  defp reduce_node(%RowExpr{elements: elements} = row_expr, env) do
    with {:ok, elements} <- Utils.map_while_ok(elements, &reduce_node(&1, env)) do
      do_maybe_reduce(%{row_expr | elements: elements})
    end
  end

  defp reduce_node(
         %Func{name: "coalesce", variadic_arg: 0, args: [%Array{} = variadic_args]} = func,
         env
       ) do
    case reduce_coalesce_elements(variadic_args.elements, [], env) do
      {:ok, {:const, const}} ->
        {:ok, const}

      {:ok, {:elements, elements}} ->
        {:ok, %{func | args: [%{variadic_args | elements: elements}]}}

      {:ok, :all_nil} ->
        {:ok, %Const{type: func.type, location: func.location, value: nil}}

      {:error, {_loc, _message}} = error ->
        error
    end
  end

  defp reduce_node(%Func{name: @exact_integer_cast, args: [arg]}, env) do
    with {:ok, reduced} <- reduce_node(arg, env),
         :ok <- check_exact_integers(reduced) do
      {:ok, reduced}
    end
  end

  defp reduce_node(%Func{args: args} = func, env) do
    with {:ok, args} <- Utils.map_while_ok(args, &reduce_node(&1, env)),
         :ok <- validate_folded_cast(func, args, env),
         {:ok, reduced} <- do_maybe_reduce(%{func | args: args}) do
      validate_exact_integers(reduced, env)
    end
  end

  defp reduce_coalesce_elements([], _reduced_prefix, _env), do: {:ok, :all_nil}

  defp reduce_coalesce_elements([arg | rest], reduced_prefix, env) do
    with {:ok, reduced_arg} <- reduce_node(arg, env) do
      case reduced_arg do
        %Const{value: nil} ->
          reduce_coalesce_elements(rest, [reduced_arg | reduced_prefix], env)

        %Const{} = const ->
          {:ok, {:const, const}}

        other ->
          {:ok, {:elements, Enum.reverse([other | reduced_prefix]) ++ rest}}
      end
    end
  end

  @spec node_to_ast(struct(), map(), map(), map()) ::
          {:ok, %UnknownConst{} | tree_part()}
          | {:error, {non_neg_integer(), String.t()}}
  defp node_to_ast(node, children, accumulators, ctx)
  defp node_to_ast(%PgQuery.Node{}, %{node: node}, _, _), do: {:ok, node}

  defp node_to_ast(%PgQuery.A_Const{isnull: true, location: loc}, _, _, _),
    do: {:ok, %UnknownConst{value: nil, location: loc}}

  defp node_to_ast(%PgQuery.A_Const{val: {:sval, struct}, location: loc}, _, _, _),
    do: {:ok, %UnknownConst{value: Map.fetch!(struct, :sval), location: loc}}

  defp node_to_ast(%PgQuery.A_Const{val: {kind, struct}, location: loc}, _, _, %{env: env}),
    do: make_const(kind, Map.fetch!(struct, kind), loc, env)

  defp node_to_ast(
         %PgQuery.A_ArrayExpr{location: loc},
         %{elements: elements},
         _,
         %{env: env}
       ) do
    element_len = length(elements)

    case Lookups.pick_union_type(elements, env) do
      {:ok, type} ->
        with {:ok, elements} <-
               cast_unknowns(elements, List.duplicate(type, element_len), env),
             {:ok, elements} <-
               try_cast_implicit(elements, List.duplicate(type, element_len), env) do
          {:ok,
           %Array{elements: elements, type: {:array, extract_base_type_name(type)}, location: loc}}
        end

      {:error, type, candidate} ->
        {:error,
         {loc, "ARRAY types #{readable(type)} and #{readable(candidate)} cannot be matched"}}
    end
  end

  defp node_to_ast(
         %PgQuery.A_Indirection{},
         %{arg: %{type: {:array, inner_type} = array_type} = arg, indirection: indirections},
         _,
         _
       ) do
    # If any of the indirections are slices, every access is treated as a slice access
    # (e.g. `a[1:2][3]` is treated by PG as `a[1:2][1:3]` implicitly).
    if Enum.any?(indirections, &(&1.type == {:internal, :slice})) do
      {:ok,
       %Func{
         location: arg.location,
         args: [
           arg,
           %Array{
             elements: indirections,
             type: {:internal, :slice_access},
             location: arg.location
           }
         ],
         type: array_type,
         name: "slice_access",
         implementation: &PgInterop.Array.slice_access/2,
         variadic_arg: 1
       }}
    else
      {:ok,
       %Func{
         location: arg.location,
         args: [
           arg,
           %Array{
             elements: indirections,
             type: {:internal, :index_access},
             location: arg.location
           }
         ],
         type: inner_type,
         name: "index_access",
         implementation: &PgInterop.Array.index_access/2,
         variadic_arg: 1
       }}
    end
  end

  defp node_to_ast(
         %PgQuery.A_Indices{is_slice: is_slice},
         %{lidx: lower_idx, uidx: upper_idx},
         _,
         %{env: env}
       ) do
    lower_idx =
      lower_idx || %Const{value: :unspecified, type: {:internal, :slice_boundary}, location: 0}

    upper_idx =
      upper_idx || %Const{value: :unspecified, type: {:internal, :slice_boundary}, location: 0}

    with {:ok, [lower_idx, upper_idx]} <-
           cast_unknowns([lower_idx, upper_idx], List.duplicate(:int8, 2), env),
         {:ok, [lower_idx, upper_idx]} <- round_numerics([lower_idx, upper_idx]),
         {:ok, [lower_idx, upper_idx]} <-
           try_cast_implicit([lower_idx, upper_idx], List.duplicate(:int8, 2), env) do
      if is_slice do
        {:ok,
         %Func{
           location: upper_idx.location,
           args: [lower_idx, upper_idx],
           type: {:internal, :slice},
           name: "internal_slice",
           implementation: &__MODULE__.build_slice_structure/2
         }}
      else
        {:ok,
         %Func{
           location: upper_idx.location,
           args: [upper_idx],
           type: {:internal, :index},
           name: "internal_index",
           implementation: &__MODULE__.build_index_structure/1
         }}
      end
    end
  end

  defp node_to_ast(%PgQuery.ColumnRef{location: loc}, %{fields: ref}, _, %{refs: refs}) do
    case Map.fetch(refs, ref) do
      {:ok, type} ->
        {:ok, %Ref{path: ref, type: type, location: loc}}

      :error ->
        message = "unknown reference #{identifier(ref)}"

        message =
          if match?([_], ref) and is_map_key(refs, ["this", List.first(ref)]),
            do: message <> " - did you mean `this.#{List.first(ref)}`?",
            else: message

        {:error, {loc, message}}
    end
  end

  defp node_to_ast(
         %PgQuery.BoolExpr{boolop: bool_op} = expr,
         %{args: args},
         _,
         %{env: env}
       ) do
    with {:ok, args} <- cast_unknowns(args, List.duplicate(:bool, length(args)), env) do
      case Enum.find(args, &(not Env.implicitly_castable?(env, &1.type, :bool))) do
        nil ->
          {fun, name, strict?} =
            case bool_op do
              # OR can handle nulls sometimes
              # e.g. select null or true => t
              :OR_EXPR -> {&pg_or/2, "or", false}
              :AND_EXPR -> {&pg_and/2, "and", false}
              :NOT_EXPR -> {&Kernel.not/1, "not", true}
            end

          func = %Func{
            implementation: fun,
            name: name,
            type: :bool,
            args: args,
            location: expr.location,
            strict?: strict?
          }

          func =
            case args do
              [_] -> func
              [_ | _] -> to_binary_operators(func)
            end

          {:ok, func}

        %{location: loc} = node ->
          {:error, {loc, "#{internal_node_to_error(node)} is not castable to bool"}}
      end
    end
  end

  # Numeric text includes the scale of the literal, lost when read as a float.
  defp node_to_ast(
         %PgQuery.TypeCast{
           arg: %PgQuery.Node{node: {:a_const, %{val: {:fval, %{fval: literal}}}}}
         },
         %{arg: %Const{type: :numeric} = arg, type_name: :text},
         _,
         _
       ) do
    {:ok, %{arg | type: :text, value: Casting.numeric_literal_text(literal)}}
  rescue
    _ -> {:error, {arg.location, "numeric literal is out of range"}}
  end

  defp node_to_ast(
         %PgQuery.TypeCast{},
         %{arg: arg, type_name: type},
         _,
         %{env: env}
       ) do
    case arg do
      %UnknownConst{} = unknown ->
        explicit_cast_const(infer_unknown(unknown), type, env)

      %{type: ^type} = subtree ->
        {:ok, subtree}

      %Const{} = known ->
        explicit_cast_const(known, type, env)

      %{type: _} = subtree ->
        as_dynamic_cast(subtree, type, env)
    end
  end

  defp node_to_ast(%PgQuery.FuncCall{} = call, _, _, _)
       when call.agg_order != []
       when not is_nil(call.agg_filter)
       when not is_nil(call.over)
       when call.agg_within_group
       when call.agg_star
       when call.agg_distinct,
       do: {:error, {call.location, "aggregation is not supported in this context"}}

  defp node_to_ast(
         %PgQuery.FuncCall{} = call,
         %{args: args},
         _,
         %{env: env}
       ) do
    handle_function_call(
      identifier(call.funcname),
      args,
      call.location,
      env,
      explicit_variadic?: call.func_variadic
    )
  end

  defp node_to_ast(
         %PgQuery.CoalesceExpr{location: location},
         %{args: args},
         _,
         %{env: env}
       ) do
    handle_function_call("coalesce", args, location, env)
  end

  defp node_to_ast(
         %PgQuery.MinMaxExpr{location: location, op: op},
         %{args: args},
         _,
         %{env: env}
       ) do
    func_name =
      case op do
        :IS_GREATEST -> "greatest"
        :IS_LEAST -> "least"
      end

    case handle_function_call(func_name, args, location, env) do
      {:ok, %Func{type: {:array, :json}}} ->
        {:error, {location, "Cannot order values of type json[]"}}

      result ->
        result
    end
  end

  # Next block of overloads matches on `A_Expr`, which is any operator call, as well as special syntax calls (e.g. `BETWEEN` or `ANY`).
  # They all treat lexpr and rexpr differently, so we're just deferring to a concrete function implementation here for clarity.
  defp node_to_ast(
         %PgQuery.A_Expr{kind: kind, location: loc} = expr,
         children,
         _acc,
         %{env: env}
       ) do
    expr = Map.merge(expr, children)

    error_msg =
      "expression #{identifier(expr.name)} of #{inspect(kind)} is not currently supported"

    case {kind, expr.lexpr} do
      {:AEXPR_OP, nil} -> handle_unary_operator(expr, env)
      {:AEXPR_OP, _} -> handle_binary_operator(expr, env)
      # LIKE and ILIKE are expressed plainly as operators by the parser
      {:AEXPR_LIKE, _} -> handle_binary_operator(expr, env)
      {:AEXPR_ILIKE, _} -> handle_binary_operator(expr, env)
      {:AEXPR_DISTINCT, _} -> handle_distinct(expr, env)
      {:AEXPR_NOT_DISTINCT, _} -> handle_distinct(expr, env)
      {:AEXPR_IN, _} -> handle_in(expr, env)
      {:AEXPR_BETWEEN, _} -> handle_between(expr, env)
      {:AEXPR_BETWEEN_SYM, _} -> handle_between(expr, env)
      {:AEXPR_NOT_BETWEEN, _} -> handle_between(expr, env)
      {:AEXPR_NOT_BETWEEN_SYM, _} -> handle_between(expr, env)
      {:AEXPR_OP_ANY, _} -> handle_any_or_all(expr, env)
      {:AEXPR_OP_ALL, _} -> handle_any_or_all(expr, env)
      _ -> {:error, {loc, error_msg}}
    end
  end

  # `ROW(a, b) IS NULL` is true when every field is null, and `ROW(a, b) IS NOT NULL` when none is
  defp node_to_ast(
         %PgQuery.NullTest{} = test,
         %{arg: %RowExpr{elements: elements}},
         acc,
         ctx
       ) do
    with {:ok, tests} <-
           Utils.map_while_ok(elements, &node_to_ast(test, %{arg: &1}, acc, ctx)) do
      build_bool_chain(%{name: "and", impl: &pg_and/2, strict?: false}, tests, test.location)
    end
  end

  defp node_to_ast(
         %PgQuery.NullTest{argisrow: false, location: loc} = test,
         %{arg: arg},
         _,
         _
       ) do
    arg =
      case arg do
        %UnknownConst{} = unknown -> infer_unknown(unknown)
        arg -> arg
      end

    func =
      if test.nulltesttype == :IS_NULL,
        do: &Casting.pg_is_null/1,
        else: &Casting.pg_is_not_null/1

    {:ok,
     %Func{
       strict?: false,
       location: loc,
       args: [arg],
       implementation: func,
       type: :bool,
       name: Atom.to_string(test.nulltesttype)
     }}
  end

  defp node_to_ast(
         %PgQuery.BooleanTest{location: loc} = test,
         %{arg: arg},
         _,
         %{env: env}
       ) do
    with {:ok, [arg]} <- cast_unknowns([arg], [:bool], env) do
      if arg.type == :bool do
        func =
          case test.booltesttype do
            :IS_TRUE -> &Casting.pg_is_true/1
            :IS_NOT_TRUE -> &Casting.pg_is_not_true/1
            :IS_FALSE -> &Casting.pg_is_false/1
            :IS_NOT_FALSE -> &Casting.pg_is_not_false/1
            :IS_UNKNOWN -> &Casting.pg_is_null/1
            :IS_NOT_UNKNOWN -> &Casting.pg_is_not_null/1
          end

        {:ok,
         %Func{
           strict?: false,
           location: loc,
           args: [arg],
           implementation: func,
           type: :bool,
           name: Atom.to_string(test.booltesttype)
         }}
      else
        operator = unsnake(Atom.to_string(test.booltesttype))
        {:error, {loc, "argument of #{operator} must be bool, not #{arg.type}"}}
      end
    end
  end

  # This match only `... IN (SELECT ...)` sublinks
  defp node_to_ast(
         %PgQuery.SubLink{location: location, oper_name: [], sub_link_type: :ANY_SUBLINK},
         %{testexpr: testexpr},
         %{encountered_sublinks: nth_sublink},
         %{refs: refs, env: env}
       ) do
    testexpr_valid? =
      is_struct(testexpr, Ref) or
        (is_struct(testexpr, RowExpr) and Enum.all?(testexpr.elements, &is_struct(&1, Ref)))

    sublink_key = ["$sublink", "#{nth_sublink}"]

    cond do
      not testexpr_valid? ->
        {:error,
         {location,
          "currently, left side of `IN (SELECT ...)` can only be a column reference or a list of column references"}}

      {:array, testexpr.type} != Map.fetch!(refs, sublink_key) ->
        {:error,
         {location,
          "left side of `IN (SELECT ...)` has type #{readable(testexpr.type)} but subquery returns #{readable(Map.fetch!(refs, sublink_key))}"}}

      json_array_key?(testexpr.type) ->
        {:error, {location, "Cannot compare values of type json[]"}}

      nondeterministic_sublink?(testexpr, sublink_key, env) ->
        {:error, {location, nondeterministic_error("`IN (SELECT ...)`")}}

      true ->
        {:ok,
         %Func{
           strict?: false,
           location: location,
           args: [
             testexpr,
             %Ref{
               path: ["$sublink", "#{nth_sublink}"],
               type: Map.fetch!(refs, ["$sublink", "#{nth_sublink}"]),
               location: location
             }
           ],
           type: :bool,
           name: "sublink_membership_check",
           implementation: &PgInterop.Sublink.member?/2
         }}
    end
  end

  defp node_to_ast(%PgQuery.SubLink{location: location}, _, _, _) do
    {:error, {location, "only `value IN (SELECT ...)` sublinks are supported right now"}}
  end

  defp node_to_ast(%PgQuery.ParamRef{} = ref, _, %{resolved_params: resolved}, %{
         params: params
       }) do
    case Map.fetch(resolved, ref.number) do
      {:ok, pre_resolved} ->
        {:ok, pre_resolved}

      :error ->
        case Map.fetch(params, to_string(ref.number)) do
          {:ok, value} ->
            {:ok,
             %UnknownConst{value: value, location: ref.location, meta: %{param_ref: ref.number}}}

          :error ->
            {:error, {ref.location, "parameter $#{ref.number} was not provided"}}
        end
    end
  end

  # A type modifier changes the value a cast returns: `'abc'::varchar(2)` is `ab`,
  # `'03:04:05.6'::time(0)` is `03:04:06`, `interval '1 day 2 hours' day` is `1 day`. The evaluator
  # casts to the bare type, so it would compare the value Postgres rounds or cuts: refuse the
  # modifier instead. A precision of 6 on a time or a timestamp is the one Postgres holds them at,
  # so it changes no value and the cast is the bare type's.
  defp node_to_ast(%PgQuery.TypeName{typmods: [_ | _]} = name, %{names: names} = children, a, b) do
    with {:ok, type} <- get_type_from_pg_name(names, name.location) do
      if type in [:time, :timetz, :timestamp, :timestamptz] and full_precision?(name.typmods),
        do: node_to_ast(%{name | typmods: []}, children, a, b),
        else: {:error, {name.location, "type modifiers are not supported in a cast"}}
    end
  end

  defp node_to_ast(%PgQuery.TypeName{} = name, %{names: names}, _, _) do
    with {:ok, type} <- get_type_from_pg_name(names, name.location) do
      case name.array_bounds do
        [_ | _] -> {:ok, {:array, type}}
        [] -> {:ok, type}
      end
    end
  end

  defp node_to_ast(%PgQuery.String{sval: str}, _, _, _) do
    {:ok, str}
  end

  defp node_to_ast(%PgQuery.List{}, %{items: items}, _, _) do
    {:ok, items}
  end

  defp node_to_ast(%PgQuery.RowExpr{location: location}, %{args: []}, _, _),
    do: {:error, {location, "a row needs at least one entry"}}

  defp node_to_ast(%PgQuery.RowExpr{location: location}, %{args: args}, _, _) do
    # A literal has no type until something it is compared with gives it one
    types =
      Enum.map(args, fn
        %UnknownConst{} -> :unknown
        arg -> arg.type
      end)

    {:ok, %RowExpr{elements: args, type: {:row, types}, location: location}}
  end

  # Postgres orders the snapshot by the database collation; this evaluator filters the live tail
  # byte-wise and cannot honour any other ordering. `C`/`POSIX` IS byte order, so it is the one
  # collation both sides agree on, letting a shape pin ordering explicitly.
  # Refuse the rest rather than byte-compare them anyway, which would silently put snapshot and live
  # tail on different orderings. The whole qualified name is matched: `C` in another schema is a
  # collation someone created, and it orders however it was created to.
  @byte_order_collations [["C"], ["POSIX"], ["pg_catalog", "C"], ["pg_catalog", "POSIX"]]

  defp node_to_ast(%PgQuery.CollateClause{location: loc}, %{arg: arg} = children, _, %{env: env}) do
    case children |> Map.get(:collname, []) |> List.wrap() do
      collation when collation in @byte_order_collations ->
        with {:ok, [arg]} <- cast_unknowns([arg], [:text], env) do
          if collatable_type?(arg.type),
            do: {:ok, collate(arg, List.last(collation), loc)},
            else: {:error, {loc, "collations are not supported by type #{readable(arg.type)}"}}
        end

      other ->
        {:error,
         {loc,
          "COLLATE #{inspect(Enum.join(other, "."))} is not supported: this evaluator compares byte-wise, so only C and POSIX stay consistent with Postgres"}}
    end
  end

  # If nothing matched, fail
  defp node_to_ast(%type_module{} = node, _children, _, _) do
    {:error,
     {Map.get(node, :location, 0),
      "#{type_module |> Module.split() |> List.last()} is not supported in this context"}}
  end

  # Keep column references usable as subquery keys and filter index fields.
  defp collate(%Ref{} = ref, collation, _loc), do: %{ref | collation: collation}

  defp collate(arg, collation, loc) do
    %Func{
      name: "COLLATE " <> collation,
      args: [arg],
      type: arg.type,
      implementation: &Function.identity/1,
      immutable?: false,
      location: loc
    }
  end

  defp full_precision?([%PgQuery.Node{node: {:a_const, %PgQuery.A_Const{val: {:ival, ival}}}}]),
    do: match?(%PgQuery.Integer{ival: 6}, ival)

  defp full_precision?(_typmods), do: false

  defp get_type_from_pg_name(["pg_catalog", type_name], _) when type_name in @valid_types,
    do: {:ok, String.to_existing_atom(type_name)}

  defp get_type_from_pg_name([type_name], _) when type_name in @valid_types,
    do: {:ok, String.to_existing_atom(type_name)}

  defp get_type_from_pg_name(type, loc),
    do: {:error, {loc, "unsupported type #{identifier(type)}"}}

  defp handle_unary_operator(%PgQuery.A_Expr{rexpr: rexpr, name: name} = expr, env) do
    find_operator_func(name, [rexpr], expr.location, env)
  end

  defp handle_binary_operator(%PgQuery.A_Expr{name: name} = expr, env) do
    find_operator_func(name, [expr.lexpr, expr.rexpr], expr.location, env)
  end

  defp handle_distinct(%PgQuery.A_Expr{kind: kind} = expr, env) do
    args = [expr.lexpr, expr.rexpr]

    fun =
      case kind do
        :AEXPR_DISTINCT -> :values_distinct?
        :AEXPR_NOT_DISTINCT -> :values_not_distinct?
      end

    with {:ok, func} <- find_operator_func(["<>"], args, expr.location, env) do
      # This is suboptimal at evaluation time, in that it duplicates same argument sub-expressions
      # to be at this level, as well as at the `=` operator level. I'm not sure how else to model
      # this as functions, without either introducing functions as arguments (to pass in the operator impl),
      # or without special-casing the `distinct` clause.
      {:ok,
       %Func{
         implementation: {Casting, fun},
         name: to_string(fun),
         type: :bool,
         args: func.args ++ [func],
         strict?: false
       }}
    end
  end

  defp handle_in(%PgQuery.A_Expr{name: name} = expr, env) do
    # `name` is "=" if it's `IN`, and "<>" if it's `NOT IN`.

    with {:ok, comparisons} <-
           Utils.map_while_ok(
             expr.rexpr,
             &find_operator_func(["="], [expr.lexpr, &1], expr.location, env)
           ),
         {:ok, reduced} <-
           build_bool_chain(
             %{name: "or", impl: &pg_or/2, strict?: false},
             comparisons,
             expr.location
           ) do
      # x NOT IN y is exactly equivalent to NOT (x IN y)
      case name do
        ["="] -> {:ok, reduced}
        ["<>"] -> negate(reduced)
      end
    end
  end

  defp handle_any_or_all(%PgQuery.A_Expr{lexpr: lexpr, rexpr: rexpr} = expr, env) do
    with {:ok, fake_rexpr} <- get_fake_array_elem(rexpr),
         {:ok, choices} <- find_available_operators(expr.name, 2, expr.location, env),
         # Get a fake element type for the array, if possible, to pick correct operator overload
         {:ok, %{args: [lexpr_type, rexpr_type], returns: :bool} = concrete} <-
           Lookups.pick_concrete_operator_overload(choices, [lexpr, fake_rexpr], env),
         {:ok, args} <- cast_unknowns([lexpr, rexpr], [lexpr_type, {:array, rexpr_type}], env),
         :ok <- validate_text_order(concrete, args, expr.location, env),
         {:ok, [lexpr, rexpr]} <- cast_implicit(args, [lexpr_type, {:array, rexpr_type}], env) do
      bool_array =
        concrete
        |> from_concrete([lexpr, rexpr])
        |> Map.merge(%{map_over_array_in_pos: 1, type: {:array, :bool}})

      {name, impl} =
        case expr.kind do
          :AEXPR_OP_ANY -> {"any", &Casting.pg_any/1}
          :AEXPR_OP_ALL -> {"all", &Casting.pg_all/1}
        end

      {:ok,
       %Func{
         implementation: impl,
         name: name,
         type: :bool,
         args: [bool_array]
       }}
    else
      {:error, {_loc, _msg}} = error -> error
      :error -> {:error, {expr.location, "Could not select an operator overload"}}
      {:ok, _} -> {:error, {expr.location, "ANY/ALL requires operator that returns bool"}}
    end
  end

  defp get_fake_array_elem(%UnknownConst{} = unknown), do: {:ok, unknown}

  defp get_fake_array_elem(%{type: {:array, inner_type}} = expr),
    do: {:ok, %{expr | type: inner_type}}

  defp get_fake_array_elem(other),
    do: {:error, {other.location, "argument of ANY must be an array"}}

  defp handle_between(%PgQuery.A_Expr{rexpr: [left_bound, right_bound]} = expr, env) do
    case expr.kind do
      :AEXPR_BETWEEN ->
        between(expr, left_bound, right_bound, env)

      :AEXPR_NOT_BETWEEN ->
        with {:ok, comparison} <- between(expr, left_bound, right_bound, env) do
          negate(comparison)
        end

      :AEXPR_BETWEEN_SYM ->
        between_sym(expr, left_bound, right_bound, env)

      :AEXPR_NOT_BETWEEN_SYM ->
        with {:ok, comparison} <- between_sym(expr, left_bound, right_bound, env) do
          negate(comparison)
        end
    end
  end

  defp between(expr, left_bound, right_bound, env) do
    with {:ok, left_comparison} <-
           find_operator_func(["<="], [left_bound, expr.lexpr], expr.location, env),
         {:ok, right_comparison} <-
           find_operator_func(["<="], [expr.lexpr, right_bound], expr.location, env),
         comparisons = [left_comparison, right_comparison],
         {:ok, reduced} <-
           build_bool_chain(
             %{name: "and", impl: &pg_and/2, strict?: false},
             comparisons,
             expr.location
           ) do
      {:ok, reduced}
    end
  end

  # This is suboptimal since it has to recalculate the subtree for the two comparisons
  defp between_sym(expr, left_bound, right_bound, env) do
    with {:ok, comparison1} <- between(expr, left_bound, right_bound, env),
         {:ok, comparison2} <- between(expr, right_bound, left_bound, env) do
      build_bool_chain(
        %{name: "or", impl: &pg_or/2, strict?: false},
        [comparison1, comparison2],
        expr.location
      )
    end
  end

  defp build_bool_chain(op, list, location) do
    {:ok,
     Enum.reduce(list, fn comparison, acc ->
       %Func{
         implementation: op.impl,
         name: op.name,
         type: :bool,
         args: [acc, comparison],
         location: location,
         strict?: op.strict?
       }
     end)}
  end

  @row_comparisons ~w(= <> < <= > >=)

  # Returns an unreduced function so that caller has access to args
  @spec find_operator_func([String.t()], [term(), ...], non_neg_integer(), Env.t()) ::
          {:ok, %Func{}} | {:error, {non_neg_integer(), String.t()}}
  defp find_operator_func([name], [%RowExpr{} = left, %RowExpr{} = right], location, env)
       when name in @row_comparisons and length(left.elements) == length(right.elements),
       do: compare_rows(name, Enum.zip(left.elements, right.elements), location, env)

  defp find_operator_func(_name, [left | right], location, _env)
       when is_struct(left, RowExpr) or is_struct(hd(right), RowExpr) do
    {:error,
     {location,
      "a row can only be compared with a row of the same length, using =, <>, <, <=, > or >="}}
  end

  # An untyped literal beside an array is an array too, including NULL.
  # An explicitly typed scalar selects array_append or array_prepend instead.
  defp find_operator_func(
         ["||"] = name,
         [%UnknownConst{}, %{type: {:array, _} = type}] = args,
         location,
         env
       ) do
    with {:ok, typed} <- cast_unknowns(args, [type, type], env),
         do: find_operator_func(name, typed, location, env)
  end

  defp find_operator_func(
         ["||"] = name,
         [%{type: {:array, _} = type}, %UnknownConst{}] = args,
         location,
         env
       ) do
    with {:ok, typed} <- cast_unknowns(args, [type, type], env),
         do: find_operator_func(name, typed, location, env)
  end

  defp find_operator_func(name, args, location, %Env{} = env) do
    # Operators cannot have arity other than 1 or 2
    arity = if(match?([_, _], args), do: 2, else: 1)

    with {:ok, choices} <- find_available_operators(name, arity, location, env),
         {:ok, concrete} <- Lookups.pick_concrete_operator_overload(choices, args, env),
         :ok <- validate_comparable_elements(concrete, location, env),
         {:ok, args} <- cast_unknowns(args, concrete.args, env),
         :ok <- validate_text_order(concrete, args, location, env),
         {:ok, args} <- cast_implicit(args, concrete.args, env) do
      {:ok, from_concrete(concrete, args)}
    else
      {:error, {_loc, _msg}} = error -> error
      :error -> {:error, {location, "Could not select an operator overload"}}
    end
  end

  # Two rows are equal when every pair is, and unequal when one pair is. To order them, Postgres
  # goes from left to right and stops at the first pair that is unequal or null.
  defp compare_rows(name, [{left, right}], location, env),
    do: find_operator_func([name], [left, right], location, env)

  defp compare_rows(name, [{left, right} | rest], location, env) when name in ["=", "<>"] do
    with {:ok, first} <- find_operator_func([name], [left, right], location, env),
         {:ok, rest} <- compare_rows(name, rest, location, env) do
      if name == "=",
        do: build_and(first, rest, location),
        else: build_or(first, rest, location)
    end
  end

  defp compare_rows(name, [{left, right} | rest], location, env) do
    with {:ok, equal} <- find_operator_func(["="], [left, right], location, env),
         {:ok, first} <-
           find_operator_func([String.first(name)], [left, right], location, env),
         {:ok, rest} <- compare_rows(name, rest, location, env) do
      {:ok,
       %Func{
         name: "row_order",
         args: [equal, first, rest],
         type: :bool,
         implementation: &row_order/3,
         strict?: false,
         location: location
       }}
    end
  end

  defp build_and(left, right, location),
    do: build_bool_chain(%{name: "and", impl: &pg_and/2, strict?: false}, [left, right], location)

  defp build_or(left, right, location),
    do: build_bool_chain(%{name: "or", impl: &pg_or/2, strict?: false}, [left, right], location)

  @text_ordering ~w("<" "<=" ">" ">=" greatest least)

  defp validate_text_order(
         %{name: name, args: types},
         args,
         location,
         %{validate_live?: true} = env
       )
       when name in @text_ordering do
    validate_byte_order(types, args, location, env, "text ordering")
  end

  @text_equality ~w("=" "<>" "@>" "<@" "&&" "~~" "!~~")

  defp validate_text_order(
         %{name: name, args: types},
         args,
         location,
         %{validate_live?: true} = env
       )
       when name in @text_equality do
    if Enum.any?(types, &collatable_type?/1) and nondeterministic_collation(args, env) == true,
      do: {:error, {location, nondeterministic_error("text comparison")}},
      else: :ok
  end

  defp validate_text_order(_concrete, _args, _location, _env), do: :ok

  defp nondeterministic_error(operation),
    do:
      ~s|#{operation} needs a deterministic collation because Postgres compares with the column's collation. To compare bytes, add COLLATE "C" to the column|

  # jsonb[] and bytea[] keys arrive in Postgres output format. json[] has no equality.
  defp json_array_key?({:row, types}), do: {:array, :json} in types
  defp json_array_key?(type), do: type == {:array, :json}

  defp nondeterministic_sublink?(_testexpr, _sublink_key, %{validate_live?: false}), do: false

  defp nondeterministic_sublink?(testexpr, sublink_key, env) do
    elements = if is_struct(testexpr, RowExpr), do: testexpr.elements, else: [testexpr]

    collations =
      for element <- elements,
          collatable_type?(element.type),
          do: nondeterministic_collation([element], env)

    true in collations or
      (MapSet.member?(env.nondeterministic_collations, sublink_key) and
         not (collations != [] and Enum.all?(collations, &(&1 == :explicit))))
  end

  # True, false, or :explicit where a byte-order collation is pinned, which wins as in Postgres.
  defp nondeterministic_collation(args, env),
    do: Enum.reduce(args, false, &merge_nondeterministic(arg_collation(&1, env), &2))

  defp merge_nondeterministic(:explicit, _), do: :explicit
  defp merge_nondeterministic(_, :explicit), do: :explicit
  defp merge_nondeterministic(left, right), do: left or right

  defp arg_collation(%Ref{collation: collation}, _) when collation in ["C", "POSIX"],
    do: :explicit

  defp arg_collation(%Func{name: name}, _) when name in ["COLLATE C", "COLLATE POSIX"],
    do: :explicit

  defp arg_collation(%Ref{path: path, type: type}, env),
    do: collatable_type?(type) and MapSet.member?(env.nondeterministic_collations, path)

  defp arg_collation(%{type: type} = node, env) do
    if collatable_type?(type),
      do: nondeterministic_collation(Map.get(node, :args) || Map.get(node, :elements, []), env),
      else: false
  end

  defp arg_collation(_node, _env), do: false

  # A row-dependent COALESCE can pass a nondeterministic collation into a comparison in
  # regenerated subquery SQL. Check it after folding constants, like the DNF planner did.
  defp validate_subquery_coalesce(ast, queries, %{validate_live?: true} = env)
       when map_size(queries) > 0 do
    case Walker.reduce(ast, &validate_coalesce/3, nil, env) do
      {:ok, nil} -> :ok
      {:error, _} = error -> error
    end
  end

  defp validate_subquery_coalesce(_ast, _queries, _env), do: :ok

  defp validate_coalesce(
         %Func{name: "coalesce", type: type, args: [%Array{elements: args, location: location}]},
         nil,
         env
       ) do
    with :ok <- validate_byte_order([type], args, location, env, "COALESCE on text") do
      {:ok, nil}
    end
  end

  defp validate_coalesce(_node, nil, _env), do: {:ok, nil}

  defp validate_byte_order(types, args, location, env, operation) do
    if Enum.any?(types, &collatable_type?/1) and not byte_order?(args, env) do
      {:error,
       {location,
        ~s|#{operation} needs byte order because Postgres uses the column's collation. To use byte order, add COLLATE "C" to the column|}}
    else
      :ok
    end
  end

  defp collatable_type?({:array, type}), do: collatable_type?(type)
  defp collatable_type?(type), do: type in [:text, :varchar, :bpchar, :name]

  # An explicit collation takes precedence over column collations. Nondefault column
  # collations take precedence over the database default.
  defp byte_order?(args, env) do
    case combined_collation(args, env.collations) do
      :default -> env.default_collation_byte_order?
      :explicit -> true
      byte_order? -> byte_order?
    end
  end

  defp combined_collation(args, collations),
    do: Enum.reduce(args, :default, &merge_collations(collation(&1, collations), &2))

  defp collation(%Ref{collation: collation}, _) when collation in ["C", "POSIX"], do: :explicit
  defp collation(%Func{name: name}, _) when name in ["COLLATE C", "COLLATE POSIX"], do: :explicit

  defp collation(%Ref{path: path, type: type}, collations) do
    if collatable_type?(type) do
      case Map.fetch(collations, path) do
        {:ok, nil} -> :default
        {:ok, byte_order?} -> byte_order?
        :error -> false
      end
    else
      :default
    end
  end

  defp collation(%{type: type} = node, collations) do
    if collatable_type?(type) do
      args = Map.get(node, :args) || Map.get(node, :elements, [])
      combined_collation(args, collations)
    else
      :default
    end
  end

  defp collation(_node, _collations), do: :default

  defp merge_collations(:explicit, _), do: :explicit
  defp merge_collations(_, :explicit), do: :explicit
  defp merge_collations(:default, other), do: other
  defp merge_collations(other, :default), do: other
  defp merge_collations(left, right), do: left and right

  # json, jsonb and bytea values are held as the text Postgres sent (their input functions are
  # no-ops), so no operator over them exists. The array operators are generic over the element
  # type and would compare that text: a bytea literal in upper-case hex would differ from the
  # lower-case hex the replication stream carries, and so would a jsonb object written with its
  # keys in another order. Null tests stay available, as for a single value. A clause parsed with
  # `allow_enums`, a subset's, runs only in Postgres, which compares these values itself.
  @raw_text_types [:json, :jsonb, :bytea]

  defp validate_comparable_elements(_concrete, _location, %Env{allow_enums: true}), do: :ok

  defp validate_comparable_elements(%{returns: :bool, args: args}, location, _env) do
    case Enum.find(args, &match?({:array, type} when type in @raw_text_types, &1)) do
      nil -> :ok
      type -> {:error, {location, "Cannot compare values of type #{readable(type)}"}}
    end
  end

  defp validate_comparable_elements(_concrete, _location, _env), do: :ok

  # A shape's query writes an array constant as `ARRAY[...]`, which has no lower bounds, so Postgres
  # would compare another value than the one the where clause names.
  @bounded_constant_error "array constants with lower bounds other than 1 are not supported"

  defp explicit_cast_const(
         %Const{type: type, value: value, location: loc, meta: meta} = const,
         target_type,
         %Env{} = env
       ) do
    with :ok <- validate_cast_precision(value, target_type, loc, env),
         {:ok, %Func{} = func} <- as_dynamic_cast(const, target_type, env) do
      case try_applying(%{func | args: [value]}) do
        {:ok, result_const} ->
          {:ok, %{result_const | meta: meta}}

        {:error, {_location, @bounded_constant_error}} = error ->
          error

        {:error, _} ->
          {:error,
           {const.location,
            "could not cast value #{inspect(value)} from #{readable(type)} to #{readable(target_type)}"}}
      end
    end
  end

  defp handle_function_call(name, args, location, env, opts \\ []) do
    if Keyword.get(opts, :explicit_variadic?, false) do
      {:error, {location, "explicit VARIADIC function calls are not currently supported"}}
    else
      do_handle_function_call(name, args, location, env)
    end
  end

  @spec do_handle_function_call(
          String.t(),
          list(tree_part() | UnknownConst.t()),
          non_neg_integer(),
          Env.t()
        ) ::
          {:ok, tree_part()} | {:error, {non_neg_integer(), String.t()}}
  defp do_handle_function_call(name, args, location, env) do
    with {:ok, choices} <-
           find_available_functions(name, length(args), location, env),
         {:ok, concrete} <- Lookups.pick_concrete_function_overload(choices, args, env),
         {:ok, args} <- cast_unknowns(args, concrete.args, env),
         :ok <- validate_text_order(concrete, args, location, env),
         {:ok, args} <- cast_implicit(args, concrete.args, env) do
      {:ok, from_concrete(concrete, args)}
    else
      {:error, {_loc, _msg}} = error ->
        error

      :error ->
        arg_list =
          Enum.map_join(args, ", ", fn
            %UnknownConst{} -> "unknown"
            %{type: type} -> to_string(type)
          end)

        {:error, {location, "Could not select a function overload for #{name}(#{arg_list})"}}
    end
  end

  @spec find_available_functions(String.t(), non_neg_integer(), non_neg_integer(), Env.t()) ::
          {:ok, list(map())} | {:error, {non_neg_integer(), String.t()}}
  defp find_available_functions(name, arity, location, %{funcs: funcs}) do
    exact_choices = Map.get(funcs, {name, arity}, [])

    variadic_choices =
      funcs
      |> Enum.flat_map(fn
        {{^name, candidate_arity}, overloads} when candidate_arity < arity ->
          overloads
          |> Enum.filter(&(&1[:variadic_arg] == candidate_arity - 1))
          |> Enum.map(&Lookups.expand_variadic_function_overload(&1, arity))

        _ ->
          []
      end)

    choices =
      (exact_choices ++ variadic_choices)
      |> Enum.sort_by(&(not is_nil(&1[:variadic_arg])))

    case choices do
      [] -> {:error, {location, "unknown or unsupported function #{name}/#{arity}"}}
      options -> {:ok, options}
    end
  end

  defp find_available_operators(name, arity, location, %{operators: operators})
       when arity in [1, 2] do
    name = identifier(name)

    case Map.fetch(operators, {name, arity}) do
      {:ok, options} ->
        {:ok, options}

      :error ->
        {:error,
         {location, "unknown #{if arity == 1, do: "unary", else: "binary"} operator #{name}"}}
    end
  end

  @spec as_dynamic_cast(tree_part(), Env.pg_type(), Env.t()) ::
          {:ok, tree_part()} | {:error, {non_neg_integer(), String.t()}}
  defp as_dynamic_cast(%{type: type, location: loc} = arg, target_type, env) do
    case Env.find_cast_function(env, type, target_type) do
      {:ok, :as_is} ->
        {:ok, %{arg | type: target_type}}

      {:ok, :array_cast, impl} ->
        {:ok,
         %Func{
           location: loc,
           type: target_type,
           args: [arg],
           implementation: impl,
           map_over_array_in_pos: 0,
           name: "#{readable(type)}_to_#{readable(target_type)}"
         }}

      {:ok, impl} ->
        {:ok,
         %Func{
           location: loc,
           type: target_type,
           args: [arg],
           implementation: impl,
           name: "#{readable(type)}_to_#{readable(target_type)}"
         }}

      :error ->
        {:error,
         {loc, "unknown cast from type #{readable(type)} to type #{readable(target_type)}"}}
    end
  end

  defp readable(:unknown), do: "unknown"
  defp readable({:array, type}), do: "#{readable(type)}[]"
  defp readable({:enum, type}), do: "enum #{type}"
  defp readable({:internal, type}), do: "internal type #{readable(type)}"
  defp readable({:row, types}), do: "row of (#{Enum.map_join(types, ", ", &readable/1)})"
  defp readable(type), do: to_string(type)

  defp try_cast_implicit(processed_args, arg_list, env) do
    {:ok,
     Enum.zip_with(processed_args, arg_list, fn
       %{type: type} = arg, type ->
         arg

       %{type: {:internal, _}} = arg, _ ->
         arg

       %{type: from_type} = arg, to_type ->
         check_implicit_precision(arg, to_type, env)

         case Map.fetch(env.implicit_casts, {from_type, to_type}) do
           {:ok, :as_is} ->
             exact_integer_cast(arg, from_type, to_type, env)

           {:ok, impl} ->
             %Func{
               location: arg.location,
               type: to_type,
               args: [arg],
               implementation: impl,
               name: "#{from_type}_to_#{to_type}"
             }

           :error ->
             throw(
               {:error,
                {arg.location, "#{readable(from_type)} cannot be matched to #{readable(to_type)}"}}
             )
         end
     end)}
  catch
    {:error, {_loc, _message}} = error -> error
  end

  defp cast_implicit(processed_args, arg_list, env) do
    {:ok,
     Enum.zip_with(processed_args, arg_list, fn
       %{type: type} = arg, type ->
         arg

       %{type: {:array, from_type}} = arg, {:array, to_type} ->
         case Map.fetch!(env.implicit_casts, {from_type, to_type}) do
           :as_is ->
             exact_integer_cast(arg, from_type, to_type, env)

           impl ->
             %Func{
               location: arg.location,
               type: {:array, to_type},
               args: [arg],
               implementation: impl,
               name: "#{from_type}_to_#{to_type}",
               map_over_array_in_pos: 0
             }
         end

       %{type: from_type} = arg, to_type ->
         check_implicit_precision(arg, to_type, env)

         case Map.fetch!(env.implicit_casts, {from_type, to_type}) do
           :as_is ->
             exact_integer_cast(arg, from_type, to_type, env)

           impl ->
             %Func{
               location: arg.location,
               type: to_type,
               args: [arg],
               implementation: impl,
               name: "#{from_type}_to_#{to_type}"
             }
         end
     end)}
  catch
    {:error, {_loc, _message}} = error -> error
  end

  @max_exact_float64_integer 9_007_199_254_740_992

  defp check_implicit_precision(
         %Const{type: :int8, value: value, location: loc},
         target,
         %{validate_live?: true}
       )
       when target in [:numeric, :float4, :float8] and is_integer(value) and
              abs(value) > @max_exact_float64_integer,
       do: throw({:error, {loc, "int8 literal exceeds the exact float64 integer range"}})

  defp check_implicit_precision(_arg, _target, _env), do: :ok

  @float_backed_types [:numeric, :float4, :float8]

  defp exact_integer_cast(%Const{} = arg, from, to, %{validate_live?: true})
       when from in [:int2, :int4, :int8] and to in @float_backed_types do
    case check_exact_integers(arg) do
      :ok -> arg
      error -> throw(error)
    end
  end

  defp exact_integer_cast(%node{} = arg, from, to, %{validate_live?: true})
       when node in [Func, Array] and from in [:int2, :int4, :int8] and
              to in @float_backed_types do
    %Func{
      location: arg.location,
      type: arg.type,
      args: [arg],
      implementation: &Function.identity/1,
      name: @exact_integer_cast
    }
  end

  defp exact_integer_cast(arg, _from, _to, _env), do: arg

  defp validate_exact_integers(%Const{type: type} = const, %{validate_live?: true})
       when type in @float_backed_types or
              (is_tuple(type) and elem(type, 0) == :array and elem(type, 1) in @float_backed_types) do
    with :ok <- check_exact_integers(const), do: {:ok, const}
  end

  defp validate_exact_integers(node, _env), do: {:ok, node}

  defp check_exact_integers(%Const{value: value, location: loc}) do
    if inexact_integer?(value),
      do: {:error, {loc, "integer value exceeds the exact float64 integer range"}},
      else: :ok
  end

  defp check_exact_integers(_node), do: :ok

  defp inexact_integer?(value) when is_integer(value), do: abs(value) > @max_exact_float64_integer
  defp inexact_integer?(values) when is_list(values), do: Enum.any?(values, &inexact_integer?/1)
  defp inexact_integer?(_value), do: false

  defp cast_unknowns(processed_args, arg_list, env) do
    {:ok,
     Enum.zip_with(processed_args, arg_list, fn
       %UnknownConst{value: nil, location: loc, meta: meta}, type ->
         %Const{type: type, value: nil, location: loc, meta: meta}

       %UnknownConst{value: value, location: loc, meta: meta}, type ->
         with :ok <- validate_cast_precision(value, type, loc, env),
              {:ok, value} <- Env.parse_const(env, value, type) do
           if is_struct(value, PgInterop.Array.Bounded),
             do: throw({:error, {loc, @bounded_constant_error}})

           %Const{type: type, location: loc, value: value, meta: meta}
         else
           :error -> throw({:error, {loc, "invalid syntax for type #{readable(type)}: #{value}"}})
           {:error, _} = error -> throw(error)
         end

       arg, _ ->
         arg
     end)}
  catch
    {:error, {_loc, _message}} = error -> error
  end

  defp infer_unknown(%UnknownConst{value: nil, location: loc, meta: meta}),
    do: %Const{type: :unknown, value: nil, location: loc, meta: meta}

  defp infer_unknown(%UnknownConst{value: value, location: loc, meta: meta}),
    do: %Const{type: :text, value: value, location: loc, meta: meta}

  defp make_const(kind, value, loc, env) do
    case {kind, value} do
      {:ival, value} when is_pg_int4(value) ->
        {:ok, %Const{type: :int4, value: value, location: loc}}

      {:ival, value} when is_pg_int8(value) ->
        {:ok, %Const{type: :int8, value: value, location: loc}}

      {:fval, value} ->
        make_numeric_const(value, loc, env)

      {:boolval, value} ->
        {:ok, %Const{type: :bool, value: value, location: loc}}

      {:sval, value} ->
        {:ok, %Const{type: :text, value: value, location: loc}}

      {:bsval, _} ->
        {:error, {loc, "BitString values are not supported"}}
    end
  end

  # pg_query's ival field is a 32-bit int and Postgres renders FCONST verbatim, so everything wider
  # than int4 arrives here as its literal text: bigints, exponents, a bare leading or trailing decimal
  # point, PG16 digit separators and radix prefixes.
  defp make_numeric_const(literal, loc, env) do
    digits = String.replace(literal, "_", "")

    case parse_pg_integer(digits) do
      {:ok, value} when is_pg_int4(value) ->
        {:ok, %Const{type: :int4, value: value, location: loc}}

      {:ok, value} when is_pg_int8(value) ->
        {:ok, %Const{type: :int8, value: value, location: loc}}

      {:ok, value} ->
        with :ok <- validate_numeric_precision(Integer.to_string(value), loc, env) do
          {:ok, %Const{type: :numeric, value: value * 1.0, location: loc}}
        end

      :error ->
        with :ok <- validate_numeric_precision(digits, loc, env) do
          case Float.parse(pad_decimal_point(digits)) do
            {value, ""} ->
              value = unsign_numeric_zero(value, digits)
              {:ok, %Const{type: :numeric, value: value, location: loc}}

            _ ->
              {:error, {loc, "unsupported numeric literal #{literal}"}}
          end
        end
    end
  rescue
    ArithmeticError -> {:error, {loc, "numeric literal #{literal} is out of range"}}
  end

  defp validate_numeric_precision(digits, loc, env) do
    if env.validate_live? and numeric_text_precision_exceeded?(digits) do
      numeric_precision_error(loc)
    else
      :ok
    end
  end

  defp validate_cast_precision(value, type, loc, %{validate_live?: true})
       when type in [:float4, {:array, :float4}],
       do: check_exact_integers(%Const{value: value, location: loc})

  defp validate_cast_precision(value, :numeric, loc, env) when is_binary(value),
    do: validate_numeric_precision(value, loc, env)

  defp validate_cast_precision(
         value,
         {:array, :numeric} = type,
         loc,
         %{validate_live?: true} = env
       )
       when is_binary(value) do
    case Env.parse_const(env, value, {:array, :text}) do
      {:ok, array} -> validate_cast_precision(array, type, loc, env)
      :error -> :ok
    end
  end

  defp validate_cast_precision(array, {:array, :numeric}, loc, %{validate_live?: true})
       when is_list(array) or is_struct(array, PgInterop.Array.Bounded) do
    elements = array |> PgInterop.Array.elements() |> List.flatten()

    if Enum.any?(elements, &numeric_text_precision_exceeded?/1) do
      numeric_precision_error(loc)
    else
      :ok
    end
  end

  defp validate_cast_precision(_value, _type, _loc, _env), do: :ok

  defp validate_folded_cast(%Func{type: type, implementation: impl}, [arg], %{
         validate_live?: true
       })
       when type in [:float4, {:array, :float4}] do
    if impl == (&Casting.narrow_float4/1), do: check_exact_integers(arg), else: :ok
  end

  defp validate_folded_cast(
         %Func{type: :numeric, implementation: impl},
         [%Const{value: value, location: loc}],
         env
       ) do
    if impl == (&Casting.parse_numeric/1),
      do: validate_cast_precision(value, :numeric, loc, env),
      else: :ok
  end

  defp validate_folded_cast(
         %Func{type: {:array, :numeric} = type, name: name},
         [%Const{value: value, location: loc}],
         env
       )
       when name in ["text_to_numeric[]", "text[]_to_numeric[]"],
       do: validate_cast_precision(value, type, loc, env)

  defp validate_folded_cast(_func, _args, _env), do: :ok

  defp numeric_text_precision_exceeded?(value),
    do: is_binary(value) and Casting.numeric_precision_exceeded?(String.trim(value))

  defp numeric_precision_error(loc),
    do:
      {:error,
       {loc, "numeric literal exceeds the 15 significant digits this service evaluates exactly"}}

  defp pad_decimal_point(digits) do
    digits
    |> String.replace(~r/^(-?)\./, "\\g{1}0.")
    |> String.replace(~r/\.(?=[^0-9]|$)/, ".0")
  end

  defp parse_pg_integer("-" <> digits) do
    with {:ok, value} <- parse_pg_integer(digits), do: {:ok, -value}
  end

  defp parse_pg_integer(<<?0, radix, digits::binary>>) when radix in ~c"xXoObB" do
    parse_in_base(digits, base_of(radix))
  end

  defp parse_pg_integer(digits), do: parse_in_base(digits, 10)

  defp parse_in_base("", _base), do: :error

  defp parse_in_base(digits, base) do
    case Integer.parse(digits, base) do
      {value, ""} -> {:ok, value}
      _ -> :error
    end
  end

  defp base_of(radix) when radix in ~c"xX", do: 16
  defp base_of(radix) when radix in ~c"oO", do: 8
  defp base_of(radix) when radix in ~c"bB", do: 2

  defp from_concrete(concrete, args) do
    # Commutative overload is an operator overload that accepts same arguments
    # as normal overload but in reverse order. This only matters/happens when
    # arguments are of different types (e.g. `date + int8`)
    commutative_overload? = Map.get(concrete, :commutative_overload?, false)

    args =
      if commutative_overload? do
        Enum.reverse(args)
      else
        args
      end

    args =
      case Map.get(concrete, :variadic_arg) do
        nil ->
          args

        variadic_arg ->
          {fixed_args, variadic_args} = Enum.split(args, variadic_arg)
          variadic_type = Enum.at(concrete.args, variadic_arg)

          variadic_location =
            case variadic_args do
              [%{location: location} | _] -> location
              [] -> 0
            end

          fixed_args ++
            [
              %Array{
                elements: variadic_args,
                type: {:array, variadic_type},
                location: variadic_location
              }
            ]
      end

    %Func{
      implementation: implementation(concrete),
      name: concrete.name,
      args: args,
      type: concrete.returns,
      variadic_arg: Map.get(concrete, :variadic_arg),
      # These two fields are always set by macro generation, but not always in tests
      strict?: Map.get(concrete, :strict?, true),
      immutable?: Map.get(concrete, :immutable?, true)
    }
  end

  # `=`, `<>`, `@>`, `<@` and `&&` between two arrays compare elements, and their definitions see
  # only Elixir terms, which tell apart values the element type calls equal: `-0.0` and `0.0` in a
  # float array, the integer an explicit `ARRAY[0]::float8[]` keeps, two spellings of one time or
  # interval. Each of them gets the element type its `anyarray` arguments resolved to.
  @element_typed_array_comparisons %{
    ~s|"="| => :array_equal?,
    ~s|"<>"| => :array_not_equal?,
    ~s|"@>"| => :left_array_contains_right?,
    ~s|"<@"| => :right_array_contains_left?,
    ~s|"&&"| => :arrays_overlap?
  }

  defp implementation(%{args: [{:array, type}, {:array, type}], name: name})
       when is_map_key(@element_typed_array_comparisons, name),
       do: {Env.KnownFunctions, Map.fetch!(@element_typed_array_comparisons, name), [type]}

  defp implementation(%{name: name, returns: {:array, :jsonb}})
       when name in ["greatest", "least"],
       do: {Env.KnownFunctions, :jsonb_array_extreme, [name]}

  defp implementation(concrete), do: concrete.implementation

  defp do_maybe_reduce(%Func{} = fun), do: maybe_reduce(fun)
  defp do_maybe_reduce(%Const{} = const), do: {:ok, const}
  defp do_maybe_reduce(%Ref{} = ref), do: {:ok, ref}
  defp do_maybe_reduce(%UnknownConst{} = unknown), do: {:ok, unknown}

  defp do_maybe_reduce(%Array{elements: elements} = array) do
    if Enum.all?(elements, &is_struct(&1, Const)) do
      values = Enum.map(elements, & &1.value)
      # A variadic argument is a list of arrays, not another SQL dimension.
      if not match?({:array, {:array, _}}, array.type) and
           (PgInterop.Array.get_array_dim(values) || 0) > 6 do
        {:error, {array.location, "number of array dimensions exceeds the maximum allowed (6)"}}
      else
        {:ok, %Const{type: array.type, value: values, location: array.location}}
      end
    else
      {:ok, array}
    end
  end

  defp do_maybe_reduce(%RowExpr{elements: elements} = row_expr) do
    if Enum.all?(elements, &is_struct(&1, Const)) do
      {:ok,
       %Const{
         type: row_expr.type,
         value: List.to_tuple(Enum.map(elements, & &1.value)),
         location: row_expr.location
       }}
    else
      {:ok, row_expr}
    end
  end

  defp do_maybe_reduce(list) when is_list(list), do: Utils.map_while_ok(list, &do_maybe_reduce/1)

  # Try reducing the function if all it's arguments are constants
  # but only immutable functions (although currently all functions are immutable)
  @spec maybe_reduce(%Func{}) ::
          {:ok, %Func{} | %Const{}} | {:error, {non_neg_integer(), String.t()}}
  defp maybe_reduce(%Func{immutable?: false} = func), do: {:ok, func}

  defp maybe_reduce(%Func{args: args, variadic_arg: position} = func) do
    {args, {any_nils?, all_const?}} =
      args
      |> Enum.with_index()
      |> Enum.map_reduce({false, true}, fn
        # Variadic argument can either be an array it can't be resolved to a constant, or a constant already
        # We need to check both cases. Variadic remains a bit of a hack, and maybe we should replace it with a function chain.
        {%Const{value: value}, ^position}, {any_nils?, all_const?} when is_list(value) ->
          {value, {any_nils? or Enum.any?(value, &is_nil/1), all_const?}}

        # Seeing an unreduced array guarantees that one of the elements is not a constant
        {%Array{elements: elements}, ^position}, {any_nils?, _all_const?} ->
          {elements, {any_nils? or Enum.any?(elements, &match?(%Const{value: nil}, &1)), false}}

        # Anywhere else it is an `ARRAY[...]` argument, which a NULL element does not make NULL.
        {%Array{}, _}, {any_nils?, _all_const?} ->
          {:not_used, {any_nils?, false}}

        {%Const{value: nil}, _}, {_any_nils?, all_const?} ->
          {nil, {true, all_const?}}

        {%Const{value: value}, _}, {any_nils?, all_const?} ->
          {value, {any_nils?, all_const?}}

        _, {any_nils?, _all_const?} ->
          {:not_used, {any_nils?, false}}
      end)

    cond do
      # Strict functions will always collapse to nil
      func.strict? and any_nils? ->
        {:ok, %Const{type: func.type, location: func.location, value: nil}}

      # Otherwise we don't have enough information to run this at "compile time"
      not all_const? ->
        {:ok, func}

      # But if all are consts and either function is not strict or there are no nils, we can try applying
      true ->
        try_applying(%{func | args: args})
    end
  end

  defp try_applying(%Func{args: args} = func) do
    case Func.apply_to(func, args) do
      %PgInterop.Array.Bounded{} ->
        {:error, {func.location, @bounded_constant_error}}

      value ->
        {:ok,
         %Const{
           value: value,
           type: func.type,
           location: func.location
         }}
    end
  rescue
    e ->
      Logger.warning(Exception.format(:error, e, __STACKTRACE__))
      {:error, {func.location, "Failed to apply function to constant arguments"}}
  end

  defp identifier(ref) do
    case Enum.map(ref, &wrap_identifier/1) do
      ["pg_catalog", func] -> func
      identifier -> Enum.join(identifier, ".")
    end
  end

  defp wrap_identifier(%PgQuery.Node{} = node),
    do: node |> unwrap_node_string() |> wrap_identifier()

  defp wrap_identifier(%PgQuery.String{sval: val}), do: wrap_identifier(val)

  defp wrap_identifier(ref) when is_binary(ref) do
    if String.match?(ref, ~r/^[[:lower:]_][[:lower:][:digit:]_]*$/u) do
      ref
    else
      ~s|"#{String.replace(ref, ~S|"|, ~S|""|)}"|
    end
  end

  defp internal_node_to_error(%Ref{path: path, type: type}),
    do: "reference #{identifier(path)} of type #{type}"

  defp internal_node_to_error(%Func{type: type, name: name}),
    do: "function #{name} returning #{type}"

  def find_refs(tree, acc \\ %{})
  def find_refs(%Const{}, acc), do: acc
  def find_refs(%Ref{path: path, type: type}, acc), do: Map.put_new(acc, path, type)

  def find_refs(%Func{args: args}, acc),
    do: Enum.reduce(args, acc, &find_refs/2)

  def find_refs(%Array{elements: elements}, acc),
    do: Enum.reduce(elements, acc, &find_refs/2)

  def find_refs(%RowExpr{elements: elements}, acc),
    do: Enum.reduce(elements, acc, &find_refs/2)

  defp unsnake(string) when is_binary(string), do: :binary.replace(string, "_", " ", [:global])

  def unwrap_node_string(%PgQuery.Node{node: {:string, %PgQuery.String{sval: sval}}}), do: sval

  def unwrap_node_string(%PgQuery.Node{node: {:a_const, %PgQuery.A_Const{val: {:sval, sval}}}}),
    do: unwrap_node_string(sval)

  defp negate(tree_part) do
    {:ok,
     %Func{
       implementation: &Kernel.not/1,
       name: "not",
       type: :bool,
       args: [tree_part],
       location: tree_part.location
     }}
  end

  defp extract_base_type_name({:array, type}), do: extract_base_type_name(type)
  defp extract_base_type_name({:enum, type}), do: type
  defp extract_base_type_name(type), do: type

  @doc false
  def build_index_structure(index) do
    {:index, index}
  end

  @doc false
  def build_slice_structure(lower_idx, upper_idx) do
    {:slice, lower_idx, upper_idx}
  end

  defp round_numerics(args) do
    Utils.map_while_ok(args, fn
      %{type: x} = arg when x in [:numeric, :float4, :float8] ->
        {:ok,
         %Func{
           location: arg.location,
           type: :int8,
           args: [arg],
           implementation: &Kernel.round/1,
           name: "round"
         }}

      arg ->
        {:ok, arg}
    end)
  end

  # to_binary_operators/1 coverts a function with more than two arguments to a tree of binary operators
  defp to_binary_operators(%Func{args: [_, _]} = func) do
    # The function is already a binary operator (it has two arguments) so just return the function
    func
  end

  defp to_binary_operators(%Func{args: [arg | args]} = func) do
    # The function has more than two arguments, reduce the number of arguments to two: the first argument and a binary operator
    %{func | args: [arg, to_binary_operators(%{func | args: args})]}
  end

  defp rebuild_query_with_substituted_parts(query, ctx) do
    with {:ok, {rebuilt_protobuf, _}} <-
           Walker.accumulating_fold(
             query,
             &replace_query_parts/4,
             fn
               preimage, _, _, acc, _ when is_struct(preimage, PgQuery.SubLink) ->
                 {:ok, %{acc | encountered_sublinks: acc.encountered_sublinks + 1}}

               _, _, _, acc, _ ->
                 {:ok, acc}
             end,
             %{encountered_sublinks: 0},
             ctx
           ) do
      query = deparse_where(rebuilt_protobuf)

      qualified_sql =
        if String.contains?(query, " COLLATE ") do
          qualified = qualify_byte_collations(rebuilt_protobuf)
          if qualified != rebuilt_protobuf, do: deparse_where(qualified)
        end

      {query, qualified_sql}
    end
  end

  defp deparse_where(where_clause) do
    %PgQuery.ParseResult{
      version: 170_007,
      stmts: [
        %PgQuery.RawStmt{
          stmt: %PgQuery.Node{
            node: {:select_stmt, %PgQuery.SelectStmt{where_clause: where_clause}}
          }
        }
      ]
    }
    |> PgQuery.protobuf_to_query!()
    |> String.replace_prefix("SELECT WHERE ", "")
  end

  # Keep the normalized spelling in the shape identity and qualify only the SQL we execute.
  defp qualify_byte_collations(ast) do
    {:ok, qualified} = Walker.fold(ast, &qualify_byte_collation/3)
    qualified
  end

  defp qualify_byte_collation(
         %PgQuery.CollateClause{} = clause,
         %{arg: arg, collname: [%PgQuery.Node{node: {:string, %{sval: name}}} = collation]},
         _
       )
       when name in ["C", "POSIX"] do
    schema = %PgQuery.Node{node: {:string, %PgQuery.String{sval: "pg_catalog"}}}
    {:ok, %{clause | arg: arg, collname: [schema, collation]}}
  end

  defp qualify_byte_collation(
         %PgQuery.SubLink{subselect: %{node: {:select_stmt, stmt}} = subselect} = sublink,
         children,
         _
       ) do
    stmt = %{stmt | where_clause: qualify_byte_collations(stmt.where_clause)}
    {:ok, %{Map.merge(sublink, children) | subselect: %{subselect | node: {:select_stmt, stmt}}}}
  end

  defp qualify_byte_collation(node, children, _) do
    replace_query_parts(node, children, nil, nil)
  end

  defp replace_query_parts(
         %PgQuery.ParamRef{number: number, location: location},
         _,
         _,
         {original_params, resolved_params, _}
       ) do
    %Const{type: type} = Map.fetch!(resolved_params, number)

    {:ok,
     %PgQuery.TypeCast{
       arg: %PgQuery.Node{
         node:
           {:a_const,
            %PgQuery.A_Const{
              val: {:sval, %PgQuery.String{sval: Map.fetch!(original_params, to_string(number))}}
            }}
       },
       type_name: %PgQuery.TypeName{
         names: [
           %PgQuery.Node{
             node: {:string, %PgQuery.String{sval: to_string(extract_base_type_name(type))}}
           }
         ],
         type_oid: 0,
         setof: false,
         pct_type: false,
         typmods: [],
         typemod: -1,
         array_bounds:
           if(match?({:array, _}, type),
             do: [
               %PgQuery.Node{
                 node: {:integer, %PgQuery.Integer{ival: -1}}
               }
             ],
             else: []
           ),
         location: location
       },
       location: location
     }}
  end

  defp replace_query_parts(%PgQuery.Node{node: {:param_ref, _}}, %{node: new_typecast}, _, _) do
    {:ok, %PgQuery.Node{node: {:type_cast, new_typecast}}}
  end

  defp replace_query_parts(%PgQuery.Node{node: {type, _}}, %{node: child}, _, _) do
    {:ok, %PgQuery.Node{node: {type, child}}}
  end

  defp replace_query_parts(
         %PgQuery.SubLink{} = sublink,
         %{testexpr: testexpr},
         %{encountered_sublinks: nth_sublink},
         {_, _, sublink_queries}
       ) do
    %{stmts: [%{stmt: select_node}]} =
      Map.fetch!(sublink_queries, nth_sublink) |> PgQuery.parse!()

    {:ok, %PgQuery.SubLink{sublink | testexpr: testexpr, subselect: select_node}}
  end

  defp replace_query_parts(node, children, _, _) when map_size(children) == 0, do: {:ok, node}

  defp replace_query_parts(anything_with_children, children, _, _) do
    {:ok, Map.merge(anything_with_children, children)}
  end
end
