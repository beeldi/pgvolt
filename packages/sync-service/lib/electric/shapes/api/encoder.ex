defmodule Electric.Shapes.Api.Encoder do
  @callback message(term()) :: Enum.t()
  @callback log(term()) :: Enum.t()
  @callback subset(term()) :: Enum.t()

  def validate!(impl) do
    case impl do
      module when is_atom(module) ->
        # just assume that the module implements the behaviour
        module

      invalid ->
        raise ArgumentError,
          message:
            "Expected a module that implements the #{inspect(__MODULE__)} protocol. Got #{inspect(invalid)}"
    end
  end

  @doc false
  def chunk_by_count_and_bytes(stream, max_items, max_bytes) do
    Stream.transform(
      stream,
      fn -> {[], 0, 0} end,
      fn item, {acc, count, bytes} ->
        acc = [item | acc]
        count = count + 1
        bytes = bytes + IO.iodata_length(item)

        if count >= max_items or bytes >= max_bytes do
          {[Enum.reverse(acc)], {[], 0, 0}}
        else
          {[], {acc, count, bytes}}
        end
      end,
      fn
        {[], _count, _bytes} -> {[], nil}
        {acc, _count, _bytes} -> {[Enum.reverse(acc)], nil}
      end,
      fn _acc -> :ok end
    )
  end
end

defmodule Electric.Shapes.Api.Encoder.JSON do
  @behaviour Electric.Shapes.Api.Encoder

  @impl Electric.Shapes.Api.Encoder
  def message(message) when is_binary(message) do
    [message]
  end

  def message(term) do
    Stream.map([term], &Jason.encode_to_iodata!/1)
  end

  @impl Electric.Shapes.Api.Encoder
  # the log is streamed from storage as a stream of json-encoded messages, or of runs of them
  # (`t:Electric.ShapeCache.Storage.joined_rows/0`)
  def log(item_stream) do
    to_json_stream(item_stream, &ensure_json/1)
  end

  @impl Electric.Shapes.Api.Encoder
  def subset({metadata, item_stream}) do
    metadata =
      metadata
      |> Map.update!(:xmin, &to_string/1)
      |> Map.update!(:xmax, &to_string/1)
      |> Map.update!(:xip_list, &Enum.map(&1, fn xid -> to_string(xid) end))

    Stream.concat([
      [
        ~s|{"metadata":|,
        Jason.encode_to_iodata!(metadata),
        ~s|, "data": |
      ],
      to_json_stream(item_stream, & &1),
      [~s|}|]
    ])
  end

  defp ensure_json(json) when is_binary(json) do
    json
  end

  defp ensure_json({:joined_rows, rows, _count}), do: rows

  defp ensure_json(term) do
    Jason.encode_to_iodata!(term)
  end

  @json_list_start "["
  @json_list_end "]"
  @json_item_separator ","

  # Batch stream items into iodata units bounded by BOTH item count and byte
  # size. Each response body element is held in full by the request process
  # and by the socket's driver queue while it is being written, so a serve to
  # a slow or stalled client pins the whole unit for as long as the serve
  # lives. Bounding the unit size bounds the memory pinned per connection.
  @max_batch_items 500
  @max_batch_bytes 256 * 1024

  @doc """
  Upper bound in bytes for a single encoded response body element (a batch of
  log items). Consumers of encoded streams may size their write units to this:
  elements at or under it can be written as-is.
  """
  def max_batch_bytes, do: @max_batch_bytes

  # One pass over the items rather than a stream per step, as every step costs once per row. A row
  # is counted with the separator before it. A batch is closed before the item that would take it to
  # the byte bound, so that only an item that large by itself is written in pieces. It is closed as
  # soon as its rows reach the count, whether they came joined or not: a reader that follows a
  # snapshot being written may wait long for the next ones.
  defp to_json_stream(items, to_json) do
    Stream.transform(
      items,
      fn -> {[], 0, 0, @json_list_start} end,
      fn item, {batch, count, bytes, separator} ->
        json = to_json.(item)
        size = IO.iodata_length(json) + 1

        {closed, batch, count, bytes} =
          if batch != [] and bytes + size >= @max_batch_bytes,
            do: {[Enum.reverse(batch)], [], 0, 0},
            else: {[], batch, count, bytes}

        batch = [[separator | json] | batch]
        count = count + 2 * row_count(item)
        bytes = bytes + size

        if count >= @max_batch_items or bytes >= @max_batch_bytes,
          do: {closed ++ [Enum.reverse(batch)], {[], 0, 0, @json_item_separator}},
          else: {closed, {batch, count, bytes, @json_item_separator}}
      end,
      fn
        {[], _, _, @json_list_start} -> {[[@json_list_start, @json_list_end]], nil}
        {batch, _, _, _separator} -> {[Enum.reverse(batch, [@json_list_end])], nil}
      end,
      fn _acc -> :ok end
    )
  end

  defp row_count({:joined_rows, _rows, count}), do: count
  defp row_count(_row), do: 1
end

defmodule Electric.Shapes.Api.Encoder.SSE do
  @behaviour Electric.Shapes.Api.Encoder

  @max_batch_items 100
  @max_batch_bytes 64 * 1024

  @impl Electric.Shapes.Api.Encoder
  def log(item_stream) do
    item_stream
    |> Stream.map(&message/1)
    |> Electric.Shapes.Api.Encoder.chunk_by_count_and_bytes(@max_batch_items, @max_batch_bytes)
  end

  @impl Electric.Shapes.Api.Encoder
  def message(message) do
    ["data: ", ensure_json(message), "\n\n"]
  end

  @impl Electric.Shapes.Api.Encoder
  def subset(_), do: raise("Subset encoding not supported for SSE")

  defp ensure_json(json) when is_binary(json) do
    json
  end

  defp ensure_json(term) do
    Jason.encode_to_iodata!(term)
  end
end

defmodule Electric.Shapes.Api.Encoder.Term do
  @behaviour Electric.Shapes.Api.Encoder

  @impl Electric.Shapes.Api.Encoder
  def message(message) when is_binary(message) do
    [Jason.decode!(message)]
  end

  def message(term) do
    [term]
  end

  @impl Electric.Shapes.Api.Encoder
  # the log is streamed from storage as a stream of json-encoded messages
  def log(item_stream) do
    Stream.map(item_stream, &maybe_decode_json!/1)
  end

  @impl Electric.Shapes.Api.Encoder
  def subset({metadata, item_stream}) do
    {metadata, Stream.map(item_stream, &maybe_decode_json!/1)}
  end

  defp maybe_decode_json!(json) when is_binary(json) do
    Jason.decode!(json)
  end

  defp maybe_decode_json!(term) do
    term
  end
end
