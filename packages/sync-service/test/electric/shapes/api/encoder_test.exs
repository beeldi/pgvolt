defmodule Electric.Shapes.Api.EncoderTest do
  use ExUnit.Case, async: true

  alias Electric.Shapes.Api.Encoder.SSE

  describe "Encoder.SSE.log/1" do
    test "batches multiple SSE messages while preserving identical wire bytes" do
      items =
        for i <- 1..250 do
          Jason.encode!(%{key: "row-#{i}", value: %{"id" => "#{i}"}})
        end

      chunks = items |> SSE.log() |> Enum.to_list()

      # 250 small events should be grouped into at most 3 batches (100 events per batch),
      # rather than emitted as 3 separate fragments per event (750 elements).
      assert length(chunks) == 3

      expected_wire = Enum.map_join(items, fn json -> "data: #{json}\n\n" end)
      assert IO.iodata_to_binary(chunks) == expected_wire
    end

    test "flushes SSE batches when the byte threshold is reached" do
      payload = String.duplicate("a", 20 * 1024)

      items =
        for i <- 1..10 do
          Jason.encode!(%{key: "row-#{i}", value: %{"data" => payload}})
        end

      chunks = items |> SSE.log() |> Enum.to_list()

      # Each event is ~20 KiB, so a 64 KiB cap splits 10 events into multiple chunks
      # instead of buffering all 10 into a single ~200 KiB batch.
      assert length(chunks) > 1
      assert length(chunks) < 10

      expected_wire = Enum.map_join(items, fn json -> "data: #{json}\n\n" end)
      assert IO.iodata_to_binary(chunks) == expected_wire
    end
  end
end
