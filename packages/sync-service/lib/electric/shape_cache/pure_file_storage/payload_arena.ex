defmodule Electric.ShapeCache.PureFileStorage.PayloadArena do
  @moduledoc false
  # Shared payload store for fan-out-class log items.
  #
  # When a change reaches N shapes of the same fan-out class, the router encodes the log-item
  # JSON once — but each of the N consumers still wrote its own copy of those bytes into its
  # own log file. The arena stores `key <> json` exactly once, appended by the routing process
  # at prepare time, and the per-shape logs store a fixed-size ref instead
  # (see `Electric.ShapeCache.PureFileStorage.LogFile` for the on-disk framing).
  #
  # Durability contract: the arena is datasynced at every commit fragment BEFORE the routing
  # decisions are handed to consumers, so any ref a consumer can ever flush is already backed
  # by durable arena bytes. Mid-transaction refs may outlive the arena tail on crash, but
  # recovery trims every shape log to its last committed transaction boundary and the
  # replication slot was never acked past it, so Postgres resends those transactions and the
  # payloads are re-appended. A dangling ref is therefore an invariant violation, and the
  # reader reports one as data loss.
  #
  # The arena is shared, so a flipped byte in it is not one shape's problem: every shape in the
  # fan-out class reads the same payload. Each ref therefore carries a CRC32 of the payload and
  # one of the key compaction merges on, checked on every read, so corruption surfaces as a
  # classified failure that discards the shape rather than as a wrong row served to a client.
  #
  # Each writer boot opens a fresh generation file and never appends to an old one, so a
  # crash-garbage tail in a previous generation is dead bytes, never a hazard.
  #
  # A generation is reclaimed once no surviving shape log resolves a ref into it -- compaction
  # inlines refs and shape deletion drops them, so churn eventually empties a generation of
  # references. `reclaim_generations!/2` deletes those, keeping only the generations a caller-
  # supplied scan of every surviving log found reachable; without it, generations that had held a
  # payload accumulated like the pre-arena per-shape copies did, bounded by nothing but the volume.

  alias Electric.ShapeCache.Storage
  alias Electric.Utils

  @arena_dir "payload-arena"
  @referenced_record "referenced.etf"
  @buffer_bytes 512 * 1024
  @default_roll_bytes 64 * 1024 * 1024
  @pread_batch_max_refs 64
  @pread_batch_max_bytes 256 * 1024

  @doc """
  The name of the arena's directory in the store's base path.
  """
  @spec dir_name() :: String.t()
  def dir_name, do: @arena_dir

  defmodule Writer do
    @moduledoc false
    defstruct [
      :dir,
      :file,
      :gen,
      discriminator: 0,
      roll_bytes: 64 * 1024 * 1024,
      position: 0,
      buffer: [],
      buffer_size: 0,
      dirty?: false,
      closed_gens: []
    ]
  end

  @doc """
  Open a fresh generation for appending. `discriminator` keeps concurrently-opened writers
  (one per shard worker) from racing for the same generation id: the low byte of the id is
  the discriminator, the rest is a timestamp.
  """
  @spec open_writer!(String.t(), non_neg_integer(), keyword()) :: %Writer{}
  def open_writer!(base_path, discriminator \\ 0, opts \\ []) when discriminator in 0..255 do
    dir = Path.join(base_path, @arena_dir)
    File.mkdir_p!(dir)
    Utils.sync_dir!(base_path)

    gen = fresh_gen(dir, System.system_time(:millisecond) * 256 + discriminator)
    file = File.open!(gen_path(dir, gen), [:write, :raw, :binary])
    roll_bytes = Keyword.get(opts, :roll_bytes, @default_roll_bytes)

    # `sync!/1` datasyncs a generation's bytes but never the entries naming it, and a reader
    # reaches a generation only by name, so a lost entry turns refs already published as durable
    # into dangling ones -- read as data loss on a shape whose payload bytes never left the disk.
    Utils.sync_dir!(dir)

    %Writer{
      dir: dir,
      file: file,
      gen: gen,
      discriminator: discriminator,
      roll_bytes: roll_bytes
    }
  end

  @spec close_writer!(%Writer{}) :: :ok
  def close_writer!(%Writer{file: file}) do
    :ok = File.close(file)
  end

  @doc false
  @spec pop_closed_gens(%Writer{}) :: {[non_neg_integer()], %Writer{}}
  def pop_closed_gens(%Writer{closed_gens: []} = writer), do: {[], writer}

  def pop_closed_gens(%Writer{closed_gens: closed} = writer),
    do: {Enum.reverse(closed), %{writer | closed_gens: []}}

  # A generation id names the file every ref pointing into it resolves through, and the wall
  # clock it is stamped from steps backwards on an NTP correction or a VM migration. A backwards
  # step could otherwise hand a new writer the id of a still-referenced generation, and surviving
  # refs would resolve to whatever the new file holds at that offset. Starting past the highest id
  # already on disk keeps the sequence increasing whatever the clock does, in whole steps of 256 so
  # the discriminator survives. `reclaim_generations!/2` only ever removes generations no ref
  # reaches, so an id it frees has no surviving ref to collide with even if the clock lands on it.
  defp fresh_gen(dir, candidate) do
    case highest_gen(dir) do
      highest when is_integer(highest) and highest >= candidate ->
        candidate + 256 * div(highest - candidate + 256, 256)

      _ ->
        candidate
    end
  end

  defp highest_gen(dir) do
    case File.ls(dir) do
      {:ok, entries} ->
        entries
        |> Enum.flat_map(fn entry ->
          case Integer.parse(entry) do
            {gen, ".bin"} -> [gen]
            _ -> []
          end
        end)
        |> case do
          [] -> nil
          gens -> Enum.max(gens)
        end

      {:error, _} ->
        nil
    end
  end

  defp gen_path(dir, gen), do: Path.join(dir, "#{gen}.bin")

  @doc """
  Append one payload, returning the ref binary that the per-shape log entries store.
  """
  @spec append!(%Writer{}, key :: binary(), json :: binary()) :: {%Writer{}, ref :: binary()}
  def append!(%Writer{} = writer, key, json) when is_binary(key) and is_binary(json) do
    key_size = byte_size(key)
    json_size = byte_size(json)

    ref =
      <<json_size::64, key_size::32, writer.gen::64, writer.position::64, :erlang.crc32(json)::32,
        :erlang.crc32(key)::32>>

    writer = %{
      writer
      | buffer: [writer.buffer, key, json],
        buffer_size: writer.buffer_size + key_size + json_size,
        position: writer.position + key_size + json_size,
        dirty?: true
    }

    {maybe_flush(writer), ref}
  end

  defp maybe_flush(%Writer{buffer_size: size} = writer) when size >= @buffer_bytes,
    do: flush(writer)

  defp maybe_flush(writer), do: writer

  defp flush(%Writer{buffer_size: 0} = writer), do: writer

  # Positioned write, never sequential: the router discards a partially-appended writer when
  # a class preparation fails mid-change, rolling `position` back. Any bytes such a discarded
  # suffix already flushed are then simply overwritten by the next flush at the same
  # position, instead of desyncing the file from the tracked position.
  defp flush(%Writer{} = writer) do
    :ok = :file.pwrite(writer.file, writer.position - writer.buffer_size, writer.buffer)
    %{writer | buffer: [], buffer_size: 0}
  end

  @doc """
  Make everything appended so far durable, and roll to a fresh generation once the current
  file reaches `roll_bytes` so dead closed generations can be reclaimed online.
  Called at commit boundaries before the routing decisions leave the routing process.
  """
  @spec sync!(%Writer{}) :: %Writer{}
  def sync!(%Writer{dirty?: false} = writer), do: writer

  def sync!(%Writer{} = writer) do
    writer = flush(writer)
    :ok = :file.datasync(writer.file)
    maybe_roll(%{writer | dirty?: false})
  end

  defp maybe_roll(%Writer{position: position, roll_bytes: roll_bytes} = writer)
       when position < roll_bytes,
       do: writer

  defp maybe_roll(%Writer{} = writer) do
    File.close(writer.file)

    gen = fresh_gen(writer.dir, System.system_time(:millisecond) * 256 + writer.discriminator)
    file = File.open!(gen_path(writer.dir, gen), [:write, :raw, :binary])
    Utils.sync_dir!(writer.dir)

    %{
      writer
      | file: file,
        gen: gen,
        position: 0,
        dirty?: false,
        closed_gens: [writer.gen | writer.closed_gens]
    }
  end

  defguardp is_payload(item) when is_binary(item) or elem(item, 0) == :joined_rows

  @doc """
  Resolve ref elements of a log stream into their payload JSONs, passing inline JSONs through.

  Consumes elements shaped `json :: binary()`, `{:ref, ref :: binary()}` or
  `t:Electric.ShapeCache.Storage.joined_rows/0` (as emitted by `LogFile` extraction) and emits
  JSON binaries, and the joined rows as they are, in order. Consecutive refs pointing into the
  same generation are batched into a single vectored `:file.pread/2` call (up to
  `@pread_batch_max_refs` refs or `@pread_batch_max_bytes` bytes). Generation file handles
  are opened lazily per stream and closed when the stream halts.
  """
  @spec resolve_refs(Enumerable.t(), String.t(), (String.t() -> no_return())) ::
          Enumerable.t(binary())
  def resolve_refs(stream, base_path, report_data_loss \\ &raise_data_loss!/1) do
    dir = Path.join(base_path, @arena_dir)

    Stream.transform(
      stream,
      fn -> {%{}, nil, [], 0, 0} end,
      fn
        json, {files, nil, [], 0, 0} when is_payload(json) ->
          {[json], {files, nil, [], 0, 0}}

        json, acc when is_payload(json) ->
          {resolved, {files, nil, [], 0, 0}} = flush_pread_batch(acc, dir, report_data_loss)
          {resolved ++ [json], {files, nil, [], 0, 0}}

        {:ref, ref}, {files, batch_gen, batch_rev, batch_count, batch_bytes} = acc ->
          {json_size, key_size, gen, pos, checksum, _key_checksum} = parse_ref(ref)
          item = {pos + key_size, json_size, pos, checksum}

          cond do
            batch_gen == nil ->
              {[], {files, gen, [item], 1, json_size}}

            batch_gen == gen and batch_count < @pread_batch_max_refs and
                batch_bytes + json_size <= @pread_batch_max_bytes ->
              {[], {files, gen, [item | batch_rev], batch_count + 1, batch_bytes + json_size}}

            true ->
              {resolved, {files, nil, [], 0, 0}} = flush_pread_batch(acc, dir, report_data_loss)
              {resolved, {files, gen, [item], 1, json_size}}
          end
      end,
      fn acc -> flush_pread_batch(acc, dir, report_data_loss) end,
      fn {files, _gen, _batch, _count, _bytes} ->
        Enum.each(files, fn {_gen, file} -> File.close(file) end)
      end
    )
  end

  defp flush_pread_batch({files, nil, [], 0, 0}, _dir, _report_data_loss),
    do: {[], {files, nil, [], 0, 0}}

  defp flush_pread_batch({files, gen, batch_rev, _count, _bytes}, dir, report_data_loss) do
    {file, files} = gen_file(files, dir, gen, report_data_loss)
    items = Enum.reverse(batch_rev)
    locs = Enum.map(items, fn {offset, json_size, _pos, _checksum} -> {offset, json_size} end)

    case :file.pread(file, locs) do
      {:ok, results} ->
        resolved = verify_pread_results(results, items, gen, report_data_loss, [])
        {resolved, {files, nil, [], 0, 0}}

      other ->
        [{_offset, json_size, pos, _checksum} | _] = items

        report_data_loss.(
          "dangling payload-arena ref: gen=#{gen} pos=#{pos} size=#{json_size} -> #{inspect(other)}"
        )
    end
  end

  defp verify_pread_results([], [], _gen, _report_data_loss, acc), do: Enum.reverse(acc)

  defp verify_pread_results(
         [json | rest_results],
         [{_offset, json_size, pos, checksum} | rest_items],
         gen,
         report_data_loss,
         acc
       )
       when is_binary(json) and byte_size(json) == json_size do
    verify!("payload", json, checksum, gen, pos, report_data_loss)
    verify_pread_results(rest_results, rest_items, gen, report_data_loss, [json | acc])
  end

  defp verify_pread_results(
         [other | _],
         [{_offset, json_size, pos, _checksum} | _],
         gen,
         report_data_loss,
         _acc
       ) do
    report_data_loss.(
      "dangling payload-arena ref: gen=#{gen} pos=#{pos} size=#{json_size} -> #{inspect(other)}"
    )
  end

  defp parse_ref(
         <<json_size::64, key_size::32, gen::64, pos::64, checksum::32, key_checksum::32>>
       ),
       do: {json_size, key_size, gen, pos, checksum, key_checksum}

  # Backwards compatibility: refs written before the key checksum existed carry only the payload
  # checksum, and refs written before either carry neither. Both are read with the coverage they
  # have until no pre-checksum shape logs remain on disk.
  defp parse_ref(<<json_size::64, key_size::32, gen::64, pos::64, checksum::32>>),
    do: {json_size, key_size, gen, pos, checksum, nil}

  defp parse_ref(<<json_size::64, key_size::32, gen::64, pos::64>>),
    do: {json_size, key_size, gen, pos, nil, nil}

  @doc """
  The generation a ref resolves through. Sits at a fixed offset the checksum variants share, so
  the reclaimer reads it without caring which one the log wrote.
  """
  @spec ref_generation(binary()) :: non_neg_integer()
  def ref_generation(<<_json_size::64, _key_size::32, gen::64, _rest::binary>>), do: gen

  defp verify!(_part, _bytes, nil, _gen, _pos, _report_data_loss), do: :ok

  defp verify!(part, bytes, checksum, gen, pos, report_data_loss) do
    case :erlang.crc32(bytes) do
      ^checksum ->
        :ok

      actual ->
        report_data_loss.(
          "corrupted payload-arena #{part}: gen=#{gen} pos=#{pos} size=#{byte_size(bytes)} " <>
            "checksum=#{checksum} actual=#{actual}"
        )
    end
  end

  defp raise_data_loss!(message), do: raise(Storage.Error, kind: :data_loss, message: message)

  @doc """
  Delete generations that were opened but never appended to.

  A writer creates its generation file eagerly, so every boot leaves one empty file per
  writer behind and nothing reclaims it. An empty generation holds no payload, so no ref
  anywhere can resolve through it and dropping it is always safe -- but only while no writer
  is live, or the unlink would strand a writer that already holds the file open and every ref
  it goes on to hand out would dangle. The routing process links every writer it opens, so
  its own init is the one moment where that is guaranteed, and it is where this is called.
  """
  @spec prune_empty_generations!(String.t()) :: :ok
  def prune_empty_generations!(base_path) do
    dir = Path.join(base_path, @arena_dir)

    with {:ok, entries} <- File.ls(dir) do
      Enum.each(entries, fn entry ->
        path = Path.join(dir, entry)

        case {Integer.parse(entry), File.stat(path)} do
          {{_gen, ".bin"}, {:ok, %File.Stat{size: 0}}} -> File.rm(path)
          _ -> :ok
        end
      end)
    end

    :ok
  end

  @doc """
  Bytes held by the generations on disk.

  Read before this boot's writers open, it is the most `reclaim_generations!/2` could give back:
  every generation on disk was then left by an earlier boot.
  """
  @spec stored_bytes(String.t()) :: non_neg_integer()
  def stored_bytes(base_path) do
    dir = Path.join(base_path, @arena_dir)

    case File.ls(dir) do
      {:ok, entries} ->
        Enum.reduce(entries, 0, fn entry, bytes ->
          case {Integer.parse(entry), File.stat(Path.join(dir, entry))} do
            {{_gen, ".bin"}, {:ok, %File.Stat{size: size}}} -> bytes + size
            _ -> bytes
          end
        end)

      {:error, _} ->
        0
    end
  end

  @doc false
  @spec stored_bytes(String.t(), Enumerable.t(non_neg_integer())) :: non_neg_integer()
  def stored_bytes(base_path, gens) do
    dir = Path.join(base_path, @arena_dir)

    Enum.reduce(gens, 0, fn gen, bytes ->
      case File.stat(gen_path(dir, gen)) do
        {:ok, %File.Stat{size: size}} -> bytes + size
        _ -> bytes
      end
    end)
  end

  @doc """
  Record the generations a scan of every shape log found referenced, with their sizes.

  The record only decides whether a boot scans: what a reclaim deletes always comes from a scan of
  its own. A record that cannot be written is removed, so the next boot counts every generation.
  """
  @spec record_referenced(String.t(), MapSet.t(non_neg_integer())) :: :ok | {:error, term()}
  def record_referenced(base_path, gens) do
    dir = Path.join(base_path, @arena_dir)
    path = Path.join(dir, @referenced_record)

    sizes =
      for gen <- gens,
          {:ok, %File.Stat{size: size}} <- [File.stat(gen_path(dir, gen))],
          do: {gen, size}

    with :ok <- File.write(path <> ".tmp", :erlang.term_to_binary(sizes)),
         :ok <- File.rename(path <> ".tmp", path) do
      :ok
    else
      error ->
        File.rm(path)
        error
    end
  end

  @doc """
  Bytes held by the generations on disk that the last recorded scan did not find referenced at
  their present size: what a scan could give back, or has yet to look at.
  """
  @spec unexamined_bytes(String.t()) :: non_neg_integer()
  def unexamined_bytes(base_path) do
    dir = Path.join(base_path, @arena_dir)
    referenced = read_referenced(dir)

    case File.ls(dir) do
      {:ok, entries} ->
        Enum.reduce(entries, 0, fn entry, bytes ->
          case {Integer.parse(entry), File.stat(Path.join(dir, entry))} do
            {{gen, ".bin"}, {:ok, %File.Stat{size: size}}} ->
              if Map.get(referenced, gen) == size, do: bytes, else: bytes + size

            _ ->
              bytes
          end
        end)

      {:error, _} ->
        0
    end
  end

  defp read_referenced(dir) do
    with {:ok, bytes} <- File.read(Path.join(dir, @referenced_record)),
         sizes when is_list(sizes) <- :erlang.binary_to_term(bytes, [:safe]) do
      for {gen, size} when is_integer(gen) and is_integer(size) <- sizes,
          into: %{},
          do: {gen, size}
    else
      _ -> %{}
    end
  rescue
    ArgumentError -> %{}
  end

  @doc """
  Delete every generation not named in `keep_gens` (or protected via `active_gens`).

  `keep_gens` is the set of generations a surviving shape log still resolves a ref into, which the
  caller computes by scanning those logs. A generation absent from it holds only payloads no ref
  reaches -- compaction inlined them, or the shapes that held them were deleted -- so its bytes are
  dead and reclaiming them is what bounds arena disk under sustained churn; without this only empty
  generations were ever pruned and every generation that had held a payload accumulated forever.

  Subsumes `prune_empty_generations!/1`: an empty generation is reachable from no ref, so it is
  never in `keep_gens`. Pass `active_gens: MapSet.t()` when reclaiming online so currently-open
  writer generations are never deleted, and optionally `only: MapSet.t()` to restrict deletion to
  a pre-verified set of closed, consumer-durable generations.
  """
  @spec reclaim_generations!(String.t(), MapSet.t(non_neg_integer()), keyword()) :: :ok
  def reclaim_generations!(base_path, keep_gens, opts \\ []) do
    dir = Path.join(base_path, @arena_dir)
    active_gens = Keyword.get(opts, :active_gens, MapSet.new())
    only = Keyword.get(opts, :only)
    protected = MapSet.union(keep_gens, active_gens)

    with {:ok, entries} <- File.ls(dir) do
      Enum.each(entries, fn entry ->
        case Integer.parse(entry) do
          {gen, ".bin"} ->
            eligible? = is_nil(only) or MapSet.member?(only, gen)

            if eligible? and not MapSet.member?(protected, gen) do
              File.rm(Path.join(dir, entry))
            end

          _ ->
            :ok
        end
      end)
    end

    :ok
  end

  @doc """
  Whether this stack has ever written arena generations. When it hasn't, no log anywhere in
  the stack can contain ref entries, so ref-aware pre-passes (compaction inlining) can be
  skipped entirely.
  """
  @spec any_generations?(String.t()) :: boolean()
  def any_generations?(base_path) do
    match?({:ok, [_ | _]}, File.ls(Path.join(base_path, @arena_dir)))
  end

  defmodule Reader do
    @moduledoc false
    defstruct [:dir, files: %{}]
  end

  @doc """
  Handle-caching reader for bulk ref materialization (compaction inlining). Read back the
  full `{key, json}` payload of one ref.
  """
  @spec open_reader(String.t()) :: %Reader{}
  def open_reader(base_path), do: %Reader{dir: Path.join(base_path, @arena_dir)}

  @spec read_payload!(%Reader{}, ref :: binary()) ::
          {%Reader{}, {key :: binary(), json :: binary()}}
  def read_payload!(%Reader{} = reader, ref) do
    {json_size, key_size, gen, pos, checksum, key_checksum} = parse_ref(ref)
    {file, files} = gen_file(reader.files, reader.dir, gen, &raise_data_loss!/1)

    case :file.pread(file, pos, key_size + json_size) do
      {:ok, <<key::binary-size(^key_size), json::binary-size(^json_size)>>} ->
        verify!("payload", json, checksum, gen, pos, &raise_data_loss!/1)
        verify!("key", key, key_checksum, gen, pos, &raise_data_loss!/1)
        {%{reader | files: files}, {key, json}}

      other ->
        raise_data_loss!("dangling payload-arena ref: gen=#{gen} pos=#{pos} -> #{inspect(other)}")
    end
  end

  def close_reader!(%Reader{files: files}) do
    Enum.each(files, fn {_gen, file} -> File.close(file) end)
    :ok
  end

  defp gen_file(files, dir, gen, report_data_loss) do
    case files do
      %{^gen => file} -> {file, files}
      _ -> open_gen(files, dir, gen, report_data_loss)
    end
  end

  # A generation that is not on disk is the same loss as a ref pointing past the end of one, and
  # only the classified form reaches the shape's discard-and-refetch path. Every other open
  # failure is the machine rather than the bytes, and a rebuild costs more of whatever ran out.
  defp open_gen(files, dir, gen, report_data_loss) do
    path = gen_path(dir, gen)

    case File.open(path, [:read, :raw, :binary]) do
      {:ok, file} ->
        {file, Map.put(files, gen, file)}

      {:error, :enoent} ->
        report_data_loss.("missing payload-arena generation: gen=#{gen} path=#{path}")

      {:error, reason} ->
        raise Storage.Error,
          kind: :transient,
          message: "could not open payload-arena generation #{gen}: #{inspect(reason)}"
    end
  end
end
