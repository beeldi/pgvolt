defmodule Electric.Shapes.Api.EncoderTest do
  use ExUnit.Case, async: true

  alias Electric.Shapes.Api.Encoder.JSON
  alias Electric.Shapes.Api.Encoder.SSE

  describe "Encoder.JSON.log/1" do
    @control %{headers: %{control: "up-to-date"}}

    test "writes one JSON array, whether its rows come one by one or joined" do
      rows = for i <- 1..1_000, do: Jason.encode!(%{key: "row-#{i}", value: %{"id" => "#{i}"}})
      expected = "[" <> Enum.join(rows ++ [Jason.encode!(@control)], ",") <> "]"

      {single, joined} = Enum.split(rows, 300)

      runs =
        for run <- Enum.chunk_every(joined, 90),
            do: {:joined_rows, Enum.intersperse(run, ","), length(run)}

      for items <- [rows, single ++ runs, runs_only(rows)] do
        assert (items ++ [@control]) |> JSON.log() |> Enum.to_list() |> IO.iodata_to_binary() ==
                 expected
      end
    end

    test "writes an empty array when there is nothing to send" do
      assert [] |> JSON.log() |> Enum.to_list() |> IO.iodata_to_binary() == "[]"
    end

    test "keeps every element within the byte bound, but for an item over it by itself" do
      block = String.duplicate("1", 64 * 1024)
      large = String.duplicate("2", JSON.max_batch_bytes() + 1)
      items = List.duplicate({:joined_rows, [block], 1}, 9) ++ [large, "3"]

      elements = items |> JSON.log() |> Enum.map(&IO.iodata_to_binary/1)

      assert [_] = Enum.filter(elements, &(byte_size(&1) > JSON.max_batch_bytes()))
      # Four blocks and their separators are over the bound, so an element holds three.
      assert length(elements) == 5

      assert Enum.join(elements) ==
               "[" <> Enum.join(List.duplicate(block, 9) ++ [large, "3"], ",") <> "]"
    end

    test "holds a last element to the byte bound with the end of the list in it" do
      # With its opening bracket the only item leaves no room for the closing one.
      for spare <- 0..3 do
        item = String.duplicate("1", JSON.max_batch_bytes() - spare)
        elements = [item] |> JSON.log() |> Enum.map(&IO.iodata_to_binary/1)

        assert Enum.join(elements) == "[" <> item <> "]"

        assert spare == 0 or
                 elements |> Enum.map(&byte_size/1) |> Enum.max() <= JSON.max_batch_bytes()
      end
    end

    test "sends an item over the byte bound without waiting for the next one" do
      large = String.duplicate("1", JSON.max_batch_bytes() + 1)
      test_pid = self()

      items =
        Stream.map([large, "2"], fn item -> tap(item, &send(test_pid, {:read, byte_size(&1)})) end)

      assert [_] = items |> JSON.log() |> Enum.take(1)
      refute_received {:read, 1}
    end

    defp runs_only(rows), do: [{:joined_rows, Enum.intersperse(rows, ","), length(rows)}]
  end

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
