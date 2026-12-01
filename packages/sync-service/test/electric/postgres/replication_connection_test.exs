# Tests adapted from Postgrex.ReplicationConnection test suite.
# https://github.com/elixir-ecto/postgrex/blob/master/test/replication_connection_test.exs
#
# These validate that the vendored encode_lsn/decode_lsn functions
# remain correct after vendoring.

defmodule Electric.Postgres.ReplicationConnectionTest do
  use ExUnit.Case, async: true

  alias Electric.Postgres.ReplicationConnection

  describe "encode_lsn/1" do
    test "encodes 0" do
      assert ReplicationConnection.encode_lsn(0) == {:ok, "0/0"}
    end

    test "encodes max uint64" do
      max = Bitwise.bsl(1, 64) - 1
      assert ReplicationConnection.encode_lsn(max) == {:ok, "FFFFFFFF/FFFFFFFF"}
    end

    test "encodes a typical LSN" do
      assert ReplicationConnection.encode_lsn(0x16B3738) == {:ok, "0/16B3738"}
    end

    test "returns error for negative values" do
      assert ReplicationConnection.encode_lsn(-1) == :error
    end

    test "returns error for values exceeding max uint64" do
      assert ReplicationConnection.encode_lsn(Bitwise.bsl(1, 64)) == :error
    end
  end

  describe "decode_lsn/1" do
    test "decodes 0/0" do
      assert ReplicationConnection.decode_lsn("0/0") == {:ok, 0}
    end

    test "decodes max LSN" do
      max = Bitwise.bsl(1, 64) - 1
      assert ReplicationConnection.decode_lsn("FFFFFFFF/FFFFFFFF") == {:ok, max}
    end

    test "round-trips a typical LSN" do
      {:ok, encoded} = ReplicationConnection.encode_lsn(0x16B3738)
      assert ReplicationConnection.decode_lsn(encoded) == {:ok, 0x16B3738}
    end

    test "returns error for missing slash" do
      assert ReplicationConnection.decode_lsn("0") == :error
    end

    test "returns error for invalid hex" do
      assert ReplicationConnection.decode_lsn("G/0") == :error
    end

    test "returns error for components exceeding 8 hex digits" do
      assert ReplicationConnection.decode_lsn("100000000/0") == :error
    end

    test "returns error for negative components" do
      assert ReplicationConnection.decode_lsn("-1/0") == :error
    end
  end

  describe "data batch callbacks" do
    defmodule BatchRecordingCallback do
      use ReplicationConnection

      @impl true
      def init(test_pid), do: {:ok, %{test_pid: test_pid, batch: []}}

      @impl true
      def handle_data_batch_start(state) do
        send(state.test_pid, :batch_start)
        %{state | batch: []}
      end

      @impl true
      def handle_data(<<"pause">>, state) do
        send(state.test_pid, {:data, "pause"})
        {:noreply_and_pause, [], %{state | batch: ["pause" | state.batch]}}
      end

      def handle_data(data, state) do
        send(state.test_pid, {:data, data})
        {:noreply, %{state | batch: [data | state.batch]}}
      end

      @impl true
      def handle_data_batch_end(state) do
        send(state.test_pid, {:batch_end, Enum.reverse(state.batch)})
        {:noreply, %{state | batch: []}}
      end
    end

    test "calls handle_data_batch_start and handle_data_batch_end around a copy batch" do
      state = %ReplicationConnection{
        state: {BatchRecordingCallback, %{test_pid: self(), batch: []}},
        streaming: 500
      }

      assert {:keep_state, _state} =
               ReplicationConnection.dispatch_copy_batch(["a", "b", "c"], state)

      assert_received :batch_start
      assert_received {:data, "a"}
      assert_received {:data, "b"}
      assert_received {:data, "c"}
      assert_received {:batch_end, ["a", "b", "c"]}
    end

    test "calls handle_data_batch_end before pausing mid-batch and buffers remaining copies" do
      state = %ReplicationConnection{
        state: {BatchRecordingCallback, %{test_pid: self(), batch: []}},
        streaming: 500
      }

      assert {:keep_state, %{paused: true, buffered_copies: ["c"]}} =
               ReplicationConnection.dispatch_copy_batch(["a", "pause", "c"], state)

      assert_received :batch_start
      assert_received {:data, "a"}
      assert_received {:data, "pause"}
      assert_received {:batch_end, ["a", "pause"]}
      refute_received {:data, "c"}
    end
  end
end
