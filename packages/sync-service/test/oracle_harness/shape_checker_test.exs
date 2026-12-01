defmodule Support.OracleHarness.ShapeCheckerTest do
  use Support.TransactionCase, async: true

  alias Electric.Client.Message.ChangeMessage
  alias Electric.Client.Message.ControlMessage
  alias Electric.Client.ShapeState
  alias Support.OracleHarness.ShapeChecker

  @shape %{
    name: "items_shape",
    table: "checker_items",
    where: nil,
    columns: ["id", "val"],
    pk: ["id"],
    optimized: false
  }

  setup %{db_conn: conn} do
    Postgrex.query!(conn, "CREATE TABLE checker_items (id TEXT PRIMARY KEY, val TEXT)", [])
    Postgrex.query!(conn, "INSERT INTO checker_items VALUES ('1', 'a')", [])
    {:ok, %{conn: conn}}
  end

  defp start_checker(conn, poll_fn, opts) do
    timeout_ms = Keyword.get(opts, :timeout_ms, 80)

    {:ok, pid} =
      ShapeChecker.start_link(
        %{client: nil},
        @shape,
        conn,
        timeout_ms: timeout_ms,
        poll_fn: poll_fn
      )

    pid
  end

  defp expect_flunk(fun) do
    Process.flag(:trap_exit, true)

    try do
      fun.()
      flunk("expected ShapeChecker call to fail, but it returned :ok")
    catch
      :exit, {{%ExUnit.AssertionError{message: message}, _stack}, _call} ->
        message
    end
  end

  defp insert_msg(id, val) do
    %ChangeMessage{
      headers: %{operation: :insert},
      value: %{"id" => id, "val" => val}
    }
  end

  defp up_to_date_msg, do: %ControlMessage{control: :up_to_date}

  # Partial rows match Postgres while the stream never sends up-to-date before the deadline.
  test "fails with not up to date when rows match Postgres but stream never sends up-to-date", %{
    conn: conn
  } do
    calls = :atomics.new(1, [])

    poll_fn = fn _client, _shape_def, poll_state, _opts ->
      case :atomics.add_get(calls, 1, 1) do
        1 ->
          {:ok, [insert_msg("1", "a")], %{poll_state | up_to_date?: false}}

        _ ->
          Process.sleep(15)
          {:ok, [], %{poll_state | up_to_date?: false}}
      end
    end

    pid = start_checker(conn, poll_fn, timeout_ms: 60)

    message = expect_flunk(fn -> ShapeChecker.check_initial_state(pid) end)
    assert message =~ "not up to date within 60ms"
  end

  # A poll started just before timeout_ms that returns up-to-date and matching rows
  # after the deadline must fail, and a hanging poll must be bounded by the remaining budget.
  test "fails when a poll started before the deadline finishes after it with up-to-date and matching rows",
       %{conn: conn} do
    poll_fn = fn _client, _shape_def, poll_state, _opts ->
      Process.sleep(120)
      {:ok, [insert_msg("1", "a"), up_to_date_msg()], %{poll_state | up_to_date?: true}}
    end

    pid = start_checker(conn, poll_fn, timeout_ms: 50)
    started = System.monotonic_time(:millisecond)

    message = expect_flunk(fn -> ShapeChecker.check_initial_state(pid) end)
    elapsed = System.monotonic_time(:millisecond) - started

    assert message =~ "not up to date within 50ms" or message =~ "after 50ms deadline"
    assert elapsed < 110
  end

  # poll_state.up_to_date? stays true from an earlier batch; a later check that only
  # receives a chunk boundary with no new up-to-date marker must not pass even if rows match.
  test "does not reuse up_to_date? from an earlier check when a later poll lacks a fresh marker",
       %{conn: conn} do
    calls = :atomics.new(1, [])

    poll_fn = fn _client, _shape_def, poll_state, _opts ->
      case :atomics.add_get(calls, 1, 1) do
        1 ->
          {:ok, [insert_msg("1", "a"), up_to_date_msg()], %{poll_state | up_to_date?: true}}

        _ ->
          # Client keeps up_to_date?: true from check 1, but this batch carries no new marker.
          Process.sleep(15)
          {:ok, [], %{poll_state | up_to_date?: true}}
      end
    end

    pid = start_checker(conn, poll_fn, timeout_ms: 60)
    assert :ok = ShapeChecker.check_initial_state(pid)

    message = expect_flunk(fn -> ShapeChecker.check_transaction(pid, "txn_no_marker") end)
    assert message =~ "not up to date within 60ms"
  end

  # After an allowed must-refetch late in a check clears rows and the flag, the timeout
  # failure keeps the not-up-to-date reason and includes the row diff against Postgres.
  test "includes row diff on timeout after a late must-refetch clears rows", %{conn: conn} do
    calls = :atomics.new(1, [])

    poll_fn = fn _client, _shape_def, poll_state, _opts ->
      case :atomics.add_get(calls, 1, 1) do
        1 ->
          {:ok, [insert_msg("1", "a"), up_to_date_msg()], %{poll_state | up_to_date?: true}}

        2 ->
          {:must_refetch, [%ControlMessage{control: :must_refetch}], ShapeState.new()}

        _ ->
          Process.sleep(15)
          {:ok, [], %{poll_state | up_to_date?: false}}
      end
    end

    pid = start_checker(conn, poll_fn, timeout_ms: 60)
    assert :ok = ShapeChecker.check_initial_state(pid)

    message = expect_flunk(fn -> ShapeChecker.check_transaction(pid, "txn_refetch") end)
    assert message =~ "not up to date within 60ms"
    assert message =~ "row diff:"
    assert message =~ ~s|"id" => "1"|
  end
end
