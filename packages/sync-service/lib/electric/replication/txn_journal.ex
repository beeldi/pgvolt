defmodule Electric.Replication.TxnJournal do
  @moduledoc false
  # Durable ingest journal for ack-after-journal mode (ELECTRIC_ACK_AFTER_JOURNAL).
  #
  # The replication client owns the writer: it appends every replication event (transaction
  # fragments and relation messages) here exactly as dispatched — before routing or any
  # consumer write — datasyncs at commit fragments, and only then acks the slot, without
  # waiting for the per-shape fan-out. It also runs the GC, driven by the consumer-durable
  # boundary the collector's FlushTracker notifies it of.
  #
  # The collector only reads: at boot it replays the generations left behind through the
  # normal routing path (per-shape storage skips what it already holds), so Postgres never
  # resends an acked transaction. The slot is never acked past a sync, which makes a journal
  # entry that cannot be read back at boot an invariant violation.
  #
  # Frame: <<byte_size(bin)::32, :erlang.crc32(bin)::32, bin::binary>> with bin the
  # term_to_binary of the event. Each writer boot opens a fresh generation file and rolls
  # it at @roll_bytes; a closed generation is deleted once the consumer-durable flush
  # boundary passes its last commit, so steady-state disk usage is bounded by consumer lag.

  alias Electric.Replication.Changes.TransactionFragment
  alias Electric.Replication.LogOffset
  alias Electric.Utils

  @journal_dir "txn-journal"
  @buffer_bytes 512 * 1024
  @roll_bytes 64 * 1024 * 1024
  @meta_version 1

  defmodule Writer do
    @moduledoc false
    defstruct [
      :dir,
      :file,
      :gen,
      roll_bytes: 64 * 1024 * 1024,
      position: 0,
      buffer: [],
      buffer_size: 0,
      dirty?: false,
      last_synced_tx_offset: nil,
      closed_gens: [],
      committed_recorded?: false,
      gen_coverage: nil,
      gen_last_commit: nil,
      ends_at_boundary?: false,
      gen_last_commit_log_offset: nil,
      gen_high_water: nil,
      gen_lacks_full_xid?: false
    ]
  end

  @doc """
  Whether journal mode has ever written a generation under this base path.

  Kept OUTSIDE the journal directory on purpose: its whole job is to be readable when that
  directory is not. Losing the storage tree wholesale — the operator's own reset — takes the
  marker with it, so a genuine reset still reads as first boot.
  """
  @spec used?(String.t()) :: boolean()
  def used?(base_path), do: File.exists?(used_marker_path(base_path))

  defp used_marker_path(base_path), do: Path.join(base_path, "#{@journal_dir}.used")

  @doc """
  The names the journal keeps in its base path: its directory, its used marker and its coverage
  record. A base path whose journal shows a high water names one of them.
  """
  @spec base_path_names() :: [String.t()]
  def base_path_names, do: [@journal_dir, "#{@journal_dir}.used", "#{@journal_dir}.coverage"]

  defp used!(base_path) do
    path = used_marker_path(base_path)

    case File.stat(path) do
      {:ok, _stat} -> true
      {:error, :enoent} -> marker_entry?(path)
      {:error, reason} -> raise File.Error, reason: reason, action: "read file stats", path: path
    end
  end

  # The marker says what it says by being there, so one that is a symlink whose target is gone,
  # which a stat reads as absent, still says the journal wrote a generation. So does one the looks
  # miss in a base path whose target is away for them, if its listing finds the marker. A base path
  # gone for the looks and its listing is `:absent`.
  defp marker_entry?(path) do
    case File.lstat(path) do
      {:ok, _stat} ->
        true

      {:error, :enoent} ->
        case base_entries!(Path.dirname(path)) do
          :absent -> :absent
          names -> Path.basename(path) in names
        end

      {:error, reason} ->
        raise File.Error, reason: reason, action: "read file stats", path: path
    end
  end

  # The names in the journal's base path, which lists an entry a look does not find there: one
  # that does not resolve, or one in a base path that is a symlink whose target was away for the
  # look. A base path that does not list is `:absent` only if a look after the listing does not
  # find it either. One there by then fails the scan: a symlink whose target is back, or a
  # directory a remount brought back, holds the journal again.
  defp base_entries!(base_path) do
    case File.ls(base_path) do
      {:ok, names} ->
        names

      {:error, reason} when reason in [:enoent, :enotdir] ->
        case File.lstat(base_path) do
          {:error, absent} when absent in [:enoent, :enotdir] -> :absent
          _ -> raise File.Error, reason: reason, action: "list directory", path: base_path
        end

      {:error, reason} ->
        raise File.Error, reason: reason, action: "list directory", path: base_path
    end
  end

  defp coverage_marker_path(base_path), do: Path.join(base_path, "#{@journal_dir}.coverage")

  @doc """
  What the generations on disk no longer have to prove.

  `committed?` turns true the first time a boundary is synced into this journal and never goes
  back: a journal that never held one cannot have lost one, and that is what separates a stack
  which has not acked anything yet from one whose acknowledged history is gone. `reclaimed` is
  the highest boundary whose generation was deleted because the consumers were durable past it --
  data the journal is entitled not to hold any more, and which the readable generations must
  therefore not be asked to account for.

  Kept OUTSIDE the journal directory for the same reason as the used-marker: its whole job is to
  be readable when that directory is not.
  """
  @spec coverage_record(String.t()) :: %{
          committed?: boolean(),
          reclaimed: non_neg_integer() | nil
        }
  def coverage_record(base_path) do
    path = coverage_marker_path(base_path)

    case File.read(path) do
      {:ok, bin} ->
        case safe_decode(bin) do
          %{committed?: committed?, reclaimed: reclaimed} = record
          when is_boolean(committed?) and (is_nil(reclaimed) or is_integer(reclaimed)) ->
            record

          _ ->
            raise "Transaction journal coverage record at #{path} is corrupt"
        end

      {:error, :enoent} ->
        %{committed?: false, reclaimed: nil}

      {:error, reason} ->
        raise File.Error, reason: reason, action: "read file", path: path
    end
  end

  defp safe_decode(bin) do
    :erlang.binary_to_term(bin, [:safe])
  rescue
    ArgumentError -> nil
  end

  @doc """
  Record that a boundary was synced into the journal, or that generations covering one were
  reclaimed. Both facts only ever move forward, and both are written durably: a claim less
  durable than the generations it accounts for would be lost by exactly the crash it exists to
  classify.
  """
  @spec record_coverage!(String.t(), keyword()) :: :ok
  def record_coverage!(base_path, updates) do
    current = coverage_record(base_path)

    reclaimed =
      case {current.reclaimed, Keyword.get(updates, :reclaimed)} do
        {nil, new} -> new
        {old, nil} -> old
        {old, new} -> max(old, new)
      end

    record = %{
      committed?: current.committed? or Keyword.get(updates, :committed?, false),
      reclaimed: reclaimed
    }

    if record != current do
      path = coverage_marker_path(base_path)
      tmp = path <> ".tmp"
      write_file_sync!(tmp, :erlang.term_to_binary(record))
      File.rename!(tmp, path)
      Utils.sync_dir!(base_path)
    end

    :ok
  end

  defp mark_used!(base_path) do
    path = used_marker_path(base_path)

    unless File.exists?(path) do
      tmp = path <> ".tmp"
      write_file_sync!(tmp, "1")
      File.rename!(tmp, path)
      Utils.sync_dir!(base_path)
    end
  end

  defp write_file_sync!(path, data) do
    File.open!(path, [:write, :raw, :sync], fn file ->
      case :file.write(file, data) do
        :ok -> :ok
        {:error, reason} -> raise File.Error, reason: reason, action: "write to file", path: path
      end
    end)
  rescue
    error ->
      File.rm(path)
      reraise error, __STACKTRACE__
  end

  @spec open_writer!(String.t(), keyword()) :: %Writer{}
  def open_writer!(base_path, opts \\ []) do
    dir = Path.join(base_path, @journal_dir)
    File.mkdir_p!(dir)
    seal_tail!(dir)

    gen = fresh_gen(dir, System.system_time(:millisecond) * 256)
    file = File.open!(gen_path(dir, gen), [:write, :raw, :binary])
    roll_bytes = Keyword.get(opts, :roll_bytes, @roll_bytes)

    # `do_sync/2` datasyncs a generation's bytes but never the entry naming it. Every reader reaches
    # a generation by name, so a lost entry is indistinguishable from a journal that never existed --
    # and the boot guard reads that as "nothing to replay" instead of the invariant violation it is,
    # turning acked-but-unreplayed transactions into silent loss.
    Utils.sync_dir!(dir)

    # The marker is a claim that acknowledged transactions have a journal behind them, so it comes
    # only once a generation can be found by name. Made first, a crash or failure before the entry
    # was durable left a marker beside an empty journal directory, which every later boot reads as
    # an acknowledged journal that was lost.
    mark_used!(base_path)

    %Writer{dir: dir, file: file, gen: gen, roll_bytes: roll_bytes}
  end

  # A crash mid-write can leave the newest generation ending in a partial frame, and every read
  # accepts that tail only while the generation stays the newest. The fresh generation opened next
  # takes that place, so the tail is cut back to the last whole frame first, durably: left in place
  # it reads as corruption from then on, at every boot. Those bytes were never datasynced, so the
  # slot was never acked past them and Postgres resends them.
  defp seal_tail!(dir) do
    with gen when is_integer(gen) <- highest_gen(dir),
         path = gen_path(dir, gen),
         {:ok, %File.Stat{size: size}} <- File.stat(path),
         whole when whole < size <- whole_frames_bytes(path) do
      File.open!(path, [:read, :write, :raw, :binary], fn file ->
        {:ok, ^whole} = :file.position(file, whole)
        :ok = :file.truncate(file)
        :ok = :file.datasync(file)
      end)
    end

    :ok
  end

  defp whole_frames_bytes(path) do
    File.open!(path, [:read, :raw, :binary, {:read_ahead, @buffer_bytes}], fn file ->
      Stream.repeatedly(fn -> read_frame(file) end)
      |> Enum.reduce_while(0, fn
        {:ok, bin}, bytes -> {:cont, bytes + byte_size(bin) + 8}
        _end_or_torn, bytes -> {:halt, bytes}
      end)
    end)
  end

  @doc """
  Take ownership of generations left by previous boots so the regular consumer-boundary GC
  reclaims them. A generation holding no commit was never acked into — Postgres re-streams
  its content — so it is marked reclaimable at the first boundary that arrives.
  """
  @spec adopt_generations!(%Writer{}, String.t()) :: %Writer{}
  def adopt_generations!(%Writer{} = writer, base_path) do
    dir = Path.join(base_path, @journal_dir)
    gens = list_generations(base_path)
    newest = List.last(gens)

    adopted =
      gens
      |> Enum.reject(&(&1 == writer.gen))
      |> Enum.map(fn gen ->
        summary = summarize_gen_in_dir(dir, gen, gen == newest)
        {gen, summary.coverage || -1}
      end)

    %{writer | closed_gens: adopted ++ writer.closed_gens}
  end

  # Generation ids order replay: `list_generations/1` sorts them, and `stream_events!/2`
  # tolerates a torn tail only in the last one. They are stamped from the wall clock, which
  # steps backwards on an NTP correction or a VM migration — a generation opened after such
  # a step would sort ahead of the ones it follows, replaying out of order and reading the
  # live, half-written file strictly. Starting past the highest id already on disk keeps the
  # sequence increasing whatever the clock does, in whole steps of 256 so the low byte the
  # caller may use as a discriminator survives.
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
        case Enum.flat_map(entries, &parse_gen/1) do
          [] -> nil
          gens -> Enum.max(gens)
        end

      {:error, _} ->
        nil
    end
  end

  defp parse_gen(entry) do
    case Integer.parse(entry) do
      {gen, ".bin"} -> [gen]
      _ -> []
    end
  end

  defp gen_path(dir, gen), do: Path.join(dir, "#{gen}.bin")
  defp meta_path(dir, gen), do: Path.join(dir, "#{gen}.meta")

  @doc false
  @spec needs_roll?(%Writer{}) :: boolean()
  def needs_roll?(%Writer{position: position, roll_bytes: roll_bytes}), do: position >= roll_bytes

  @spec append_event!(%Writer{}, term()) :: %Writer{}
  def append_event!(%Writer{} = writer, event) do
    bin = :erlang.term_to_binary(event)
    frame = [<<byte_size(bin)::32, :erlang.crc32(bin)::32>>, bin]
    frame_size = byte_size(bin) + 8

    writer =
      %{
        writer
        | buffer: [writer.buffer, frame],
          ends_at_boundary?:
            match?({:idle_slot_boundary, _}, event) or
              match?(%TransactionFragment{commit: commit} when not is_nil(commit), event),
          buffer_size: writer.buffer_size + frame_size,
          position: writer.position + frame_size,
          dirty?: true
      }
      |> update_gen_stats(event)

    maybe_flush(writer)
  end

  defp update_gen_stats(%Writer{} = writer, %TransactionFragment{} = fragment) do
    lacks_full_xid? = writer.gen_lacks_full_xid? or not is_integer(Map.get(fragment, :full_xid))

    case fragment do
      %{commit: commit, last_log_offset: %LogOffset{tx_offset: tx_offset} = offset}
      when not is_nil(commit) ->
        %{
          writer
          | gen_coverage: max_nil(writer.gen_coverage, tx_offset),
            gen_last_commit: max_nil(writer.gen_last_commit, tx_offset),
            gen_last_commit_log_offset: max_log_offset(writer.gen_last_commit_log_offset, offset),
            gen_high_water: max_nil(writer.gen_high_water, tx_offset),
            gen_lacks_full_xid?: lacks_full_xid?
        }

      %{last_log_offset: %LogOffset{tx_offset: tx_offset}} ->
        %{
          writer
          | gen_high_water: max_nil(writer.gen_high_water, tx_offset),
            gen_lacks_full_xid?: lacks_full_xid?
        }

      _ ->
        %{writer | gen_lacks_full_xid?: lacks_full_xid?}
    end
  end

  defp update_gen_stats(%Writer{} = writer, {:idle_slot_boundary, tx_offset}) do
    %{
      writer
      | gen_coverage: max_nil(writer.gen_coverage, tx_offset),
        gen_high_water: max_nil(writer.gen_high_water, tx_offset)
    }
  end

  defp update_gen_stats(
         %Writer{} = writer,
         %{commit: commit, last_log_offset: %LogOffset{tx_offset: tx_offset} = offset}
       )
       when not is_nil(commit) do
    %{
      writer
      | gen_coverage: max_nil(writer.gen_coverage, tx_offset),
        gen_last_commit: max_nil(writer.gen_last_commit, tx_offset),
        gen_last_commit_log_offset: max_log_offset(writer.gen_last_commit_log_offset, offset),
        gen_high_water: max_nil(writer.gen_high_water, tx_offset)
    }
  end

  defp update_gen_stats(%Writer{} = writer, %{last_log_offset: %LogOffset{tx_offset: tx_offset}}) do
    %{writer | gen_high_water: max_nil(writer.gen_high_water, tx_offset)}
  end

  defp update_gen_stats(%Writer{} = writer, _event), do: writer

  defp max_nil(nil, value), do: value
  defp max_nil(acc, nil), do: acc
  defp max_nil(acc, value), do: max(acc, value)

  defp max_log_offset(nil, offset), do: offset
  defp max_log_offset(acc, nil), do: acc
  defp max_log_offset(acc, offset), do: LogOffset.max(acc, offset)

  defp maybe_flush(%Writer{buffer_size: size} = writer) when size >= @buffer_bytes,
    do: flush(writer)

  defp maybe_flush(writer), do: writer

  defp flush(%Writer{buffer_size: 0} = writer), do: writer

  defp flush(%Writer{} = writer) do
    :ok = :file.pwrite(writer.file, writer.position - writer.buffer_size, writer.buffer)
    %{writer | buffer: [], buffer_size: 0}
  end

  @doc """
  Make everything appended so far durable and record the commit boundary it covers.
  Called at commit fragments before the slot boundary is advanced past them. The 1-arity
  form (relation messages) syncs without moving the recorded boundary.
  """
  @spec sync!(%Writer{}) :: %Writer{}
  def sync!(%Writer{} = writer), do: do_sync(writer, writer.last_synced_tx_offset)

  @spec sync!(%Writer{}, non_neg_integer() | nil, keyword()) :: %Writer{}
  def sync!(%Writer{} = writer, commit_tx_offset, opts \\ []) do
    writer =
      writer
      |> do_sync(commit_tx_offset)
      |> mark_committed(commit_tx_offset)

    if Keyword.get(opts, :allow_roll?, true) do
      maybe_roll(writer)
    else
      writer
    end
  end

  # One durable write in the life of a volume, guarded by an in-memory flag: everything after the
  # first synced boundary is already covered by the same claim.
  defp mark_committed(%Writer{committed_recorded?: true} = writer, _commit_tx_offset), do: writer
  defp mark_committed(%Writer{} = writer, nil), do: writer

  defp mark_committed(%Writer{} = writer, _commit_tx_offset) do
    record_coverage!(Path.dirname(writer.dir), committed?: true)
    %{writer | committed_recorded?: true}
  end

  defp do_sync(%Writer{} = writer, commit_tx_offset) do
    writer =
      if writer.dirty? do
        writer = flush(writer)
        :ok = :file.datasync(writer.file)
        %{writer | dirty?: false}
      else
        writer
      end

    %{writer | last_synced_tx_offset: commit_tx_offset}
  end

  # Rolling only at a COMMIT sync keeps closed generations torn-tail free and correctly
  # labelled: their last frame is always covered by a datasync and is always the commit
  # they are labelled with. Rolling at a relation sync, which happens mid transaction,
  # would label the closed generation with the PREVIOUS commit — and GC would then delete
  # it, taking the open transaction's leading fragments with it, as soon as that previous
  # commit became consumer-durable.
  defp maybe_roll(%Writer{position: position, roll_bytes: roll_bytes} = writer)
       when position < roll_bytes,
       do: writer

  defp maybe_roll(%Writer{} = writer), do: roll(writer)

  defp roll(writer) do
    File.close(writer.file)

    write_generation_meta!(writer)

    gen = fresh_gen(writer.dir, System.system_time(:millisecond) * 256)
    file = File.open!(gen_path(writer.dir, gen), [:write, :raw, :binary])
    Utils.sync_dir!(writer.dir)

    %{
      writer
      | file: file,
        gen: gen,
        position: 0,
        ends_at_boundary?: false,
        closed_gens: [{writer.gen, writer.last_synced_tx_offset} | writer.closed_gens],
        gen_coverage: nil,
        gen_last_commit: nil,
        gen_last_commit_log_offset: nil,
        gen_high_water: nil,
        gen_lacks_full_xid?: false
    }
  end

  @doc """
  Close a drained writer at shutdown. Sync its replacement before ordinary GC can
  remove the last transaction. A stop at any intermediate step leaves replay intact.
  """
  def checkpoint!(
        %Writer{
          closed_gens: [],
          dirty?: false,
          ends_at_boundary?: true,
          gen_last_commit: last,
          last_synced_tx_offset: wal,
          gen_high_water: wal
        } = writer,
        durable
      )
      when is_integer(last) and is_integer(durable) and last <= durable and wal >= last do
    # Any advance beyond the consumer watermark is idle WAL in this generation.
    # No other generation may be collected against that higher watermark.
    writer =
      writer
      |> roll()
      |> append_event!({:idle_slot_boundary, wal})
      |> sync!(wal, allow_roll?: false)
      |> gc!(wal)

    :ok = File.close(writer.file)
    true
  end

  def checkpoint!(%Writer{}, _durable), do: false

  @doc """
  Recognize only the exact, single-frame replacement written by checkpoint!/2.
  The ordinary replay reader tolerates a torn tail and cannot prove this.
  """
  def checkpoint?(base_path, [gen], expected) do
    with %{committed?: true, reclaimed: wal} when is_integer(wal) <- coverage_record(base_path),
         true <- expected == :reclaimed or expected == wal,
         bin = :erlang.term_to_binary({:idle_slot_boundary, wal}),
         path = gen_path(Path.join(base_path, @journal_dir), gen),
         {:ok, %{size: size}} when size == byte_size(bin) + 8 <- File.stat(path),
         {:ok, frame} <- File.read(path) do
      frame == <<byte_size(bin)::32, :erlang.crc32(bin)::32, bin::binary>>
    else
      _ -> false
    end
  end

  def checkpoint?(_base_path, _generations, _expected), do: false

  defp write_generation_meta!(%Writer{} = writer) do
    bin_size = File.stat!(gen_path(writer.dir, writer.gen)).size

    meta = %{
      version: @meta_version,
      bin_size: bin_size,
      coverage: writer.gen_coverage,
      last_commit: writer.gen_last_commit,
      last_commit_log_offset: writer.gen_last_commit_log_offset,
      high_water: writer.gen_high_water,
      lacks_full_xid?: writer.gen_lacks_full_xid?
    }

    bin = :erlang.term_to_binary(meta)
    frame = [<<byte_size(bin)::32, :erlang.crc32(bin)::32>>, bin]
    path = meta_path(writer.dir, writer.gen)
    tmp = path <> ".tmp"
    write_file_sync!(tmp, frame)
    File.rename!(tmp, path)
    :ok
  end

  defp read_generation_meta(dir, gen) do
    with {:ok, <<size::32, crc::32, bin::binary-size(size)>>} <-
           :file.read_file(meta_path(dir, gen)),
         true <- :erlang.crc32(bin) == crc,
         {:ok, {:file_info, actual_size, _, _, _, _, _, _, _, _, _, _, _, _}} <-
           :file.read_file_info(gen_path(dir, gen)),
         %{
           version: @meta_version,
           bin_size: ^actual_size,
           coverage: coverage,
           last_commit: last_commit,
           last_commit_log_offset: last_commit_log_offset,
           high_water: high_water,
           lacks_full_xid?: lacks_full_xid?
         } <- safe_decode(bin) do
      {:ok,
       %{
         coverage: coverage,
         last_commit: last_commit,
         last_commit_log_offset: last_commit_log_offset,
         high_water: high_water,
         lacks_full_xid?: lacks_full_xid?
       }}
    else
      _ -> :miss
    end
  end

  @doc """
  Drop closed generations whose last commit the consumer-durable boundary has passed.
  The live generation is never deleted.
  """
  @spec gc!(%Writer{}, non_neg_integer()) :: %Writer{}
  def gc!(%Writer{} = writer, consumer_boundary_tx_offset) do
    {dead, kept} =
      Enum.split_with(writer.closed_gens, fn {_gen, last_tx_offset} ->
        is_integer(last_tx_offset) and last_tx_offset <= consumer_boundary_tx_offset
      end)

    # Persist reclaimed coverage before the delete: a crash in between drops these generations'
    # boundary from the next boot's journal coverage and fails the restart check.
    case Enum.filter(dead, fn {_gen, last} -> is_integer(last) and last >= 0 end) do
      [] ->
        :ok

      reclaimed ->
        record_coverage!(
          Path.dirname(writer.dir),
          reclaimed: reclaimed |> Enum.map(fn {_gen, last} -> last end) |> Enum.max()
        )
    end

    Enum.each(dead, fn {gen, _} ->
      File.rm(gen_path(writer.dir, gen))
      File.rm(meta_path(writer.dir, gen))
    end)

    %{writer | closed_gens: kept}
  end

  @doc """
  Delete the given generations outright. Used by the boot replay when no journal
  writer will run this boot (mode off): nothing else reclaims them, and a fully
  replayed journal left on disk trips the replay coverage check on the next boot
  once the slot advances past its last commit.
  """
  @spec delete_generations!(String.t(), [non_neg_integer()]) :: :ok
  def delete_generations!(base_path, gens) do
    dir = Path.join(base_path, @journal_dir)

    Enum.each(gens, fn gen ->
      File.rm(gen_path(dir, gen))
      File.rm(meta_path(dir, gen))
    end)

    :ok
  end

  @spec list_generations(String.t()) :: [non_neg_integer()]
  def list_generations(base_path) do
    case File.ls(Path.join(base_path, @journal_dir)) do
      {:ok, entries} -> entries |> Enum.flat_map(&parse_gen/1) |> Enum.sort()
      {:error, _} -> []
    end
  end

  # A journal that cannot be listed reads as empty to `list_generations/1`, and its high water
  # would fall back to the reclaimed coverage, behind the transactions its generations hold: a
  # promotion check that took it would keep shapes the old primary streamed past the switch point.
  # A journal that lost every generation, its directory with them, reads the same: in journal mode
  # one that wrote a generation always keeps one (the collector's boot guard). A run with the mode
  # off deletes the last once the consumers are durable past it, and may go on taking transactions
  # with no journal: the coverage it leaves cannot tell whether it did, and like a journal that
  # holds nothing yet, it cannot bound what the run took. The marker is read before the listing,
  # as that guard reads it: a writer opening between the two names its generation first. A marker
  # that cannot be read fails the scan, where `used?/1` reads it as absent. A directory the listing
  # does not find is not there only if the base path's listing does not name it either: a base path
  # that is a symlink whose target is away, or one a remount takes away, would read to both as a
  # journal that never wrote, and one back before the coverage is read would give that coverage as
  # the high water. A base path the scan finds gone, at the marker's looks or at the listing, is
  # `:absent` whatever a read after finds there. One the base path names is listed again, and fails
  # the scan if it still cannot be.
  defp list_generations!(base_path) do
    dir = Path.join(base_path, @journal_dir)
    used? = used!(base_path)

    gens =
      case File.ls(dir) do
        {:error, :enoent} ->
          case base_entries!(base_path) do
            :absent -> :absent
            names -> if @journal_dir in names, do: generations!(dir, File.ls(dir)), else: []
          end

        listing ->
          generations!(dir, listing)
      end

    cond do
      :absent in [used?, gens] ->
        :absent

      gens == [] and used? ->
        raise "the transaction journal at #{dir} holds no generation, though it has written one"

      true ->
        gens
    end
  end

  defp generations!(_dir, {:ok, entries}),
    do: entries |> Enum.flat_map(&parse_gen/1) |> Enum.sort()

  defp generations!(dir, {:error, reason}),
    do: raise(File.Error, reason: reason, action: "list directory", path: dir)

  @doc """
  Stream the journaled events of the given generations in append order.

  An unreadable frame in the newest generation ends the stream: generations roll only at
  datasync boundaries, so a torn frame there is the crash tail and everything the slot was
  acked past lies before it. The same frame in an older generation is not a tail — media
  corruption, a truncated file, a partially restored volume — and skipping it leaves a
  silent gap in the middle of the replay, so it raises. The caller's coverage check cannot
  catch that on its own: it reads through this stream and would see the surviving suffix.

  Which generation is the crash tail is a fact about the journal, not about `gens`: it is the
  newest one on disk. Deriving it from the argument instead would hand tail tolerance to the
  last element of whatever list arrives, so a single-generation read — the shape every
  per-generation caller uses — would silently accept corruption anywhere in any generation.

  A generation gone by the time the stream reaches it streams nothing only when `coverages`, its
  commit coverage as summarized before the stream started, shows the writer's `gc!/2` was
  entitled to delete it: it held no commit, or the reclaimed coverage recorded before any delete
  reaches its coverage, so every consumer holds its commits durably. Any other missing generation
  raises, as storage that lost a generation the replay still owes.
  """
  @spec stream_events!(String.t(), [non_neg_integer()], %{
          non_neg_integer() => non_neg_integer() | nil
        }) :: Enumerable.t()
  def stream_events!(base_path, gens, coverages \\ %{}) do
    dir = Path.join(base_path, @journal_dir)
    newest = base_path |> list_generations() |> List.last()

    Stream.flat_map(gens, fn gen ->
      reclaimed? = fn -> reclaimed?(base_path, coverages, gen) end
      stream_generation(dir, gen, gen == newest, reclaimed?)
    end)
  end

  defp reclaimed?(base_path, coverages, gen) do
    case Map.fetch(coverages, gen) do
      {:ok, nil} ->
        true

      {:ok, coverage} ->
        case coverage_record(base_path) do
          %{reclaimed: reclaimed} when is_integer(reclaimed) -> coverage <= reclaimed
          _ -> false
        end

      :error ->
        false
    end
  end

  defp stream_generation(dir, gen, tail?, reclaimed?) do
    gen_path(dir, gen)
    |> frames(tail?, reclaimed?)
    |> Stream.map(&:erlang.binary_to_term/1)
  end

  defp frames(path, tail?, reclaimed?) do
    Stream.resource(
      fn ->
        try do
          File.open!(path, [:read, :raw, :binary, {:read_ahead, @buffer_bytes}])
        rescue
          error in File.Error ->
            if error.reason == :enoent and reclaimed?.(),
              do: :reclaimed,
              else: reraise(error, __STACKTRACE__)
        end
      end,
      fn
        :reclaimed ->
          {:halt, :reclaimed}

        file ->
          case read_frame(file) do
            {:ok, bin} ->
              {[bin], file}

            :eof ->
              {:halt, file}

            :unreadable when tail? ->
              {:halt, file}

            :unreadable ->
              raise "Transaction journal generation #{path} is unreadable before its end. " <>
                      "Transactions the replication slot was already acked past are missing " <>
                      "from it, so the shapes have to be resynced from Postgres."
          end
      end,
      fn
        :reclaimed -> :ok
        file -> File.close(file)
      end
    )
  end

  defp read_frame(file) do
    case :file.read(file, 8) do
      :eof ->
        :eof

      {:ok, <<size::32, crc::32>>} ->
        case :file.read(file, size) do
          {:ok, bin} when byte_size(bin) == size ->
            if :erlang.crc32(bin) == crc, do: {:ok, bin}, else: :unreadable

          _ ->
            :unreadable
        end

      _ ->
        :unreadable
    end
  end

  @type full_summary :: %{
          coverage: non_neg_integer() | nil,
          last_commit: non_neg_integer() | nil,
          last_commit_log_offset: LogOffset.t() | nil,
          high_water: non_neg_integer() | nil,
          lacks_full_xid?: boolean()
        }

  @doc """
  Single-pass per-generation summary for every generation in `gens`.

  Sealed generations with a valid `<gen>.meta` sidecar matching the `.bin` size are answered
  directly without scanning `<gen>.bin`; all other generations are scanned once.
  """
  @spec summarize_generations(String.t(), [non_neg_integer()]) ::
          [{non_neg_integer(), full_summary()}]
  def summarize_generations(_base_path, []), do: []

  def summarize_generations(base_path, gens) do
    dir = Path.join(base_path, @journal_dir)
    newest = base_path |> list_generations() |> List.last()
    do_summarize_generations(dir, gens, newest)
  end

  defp do_summarize_generations(dir, gens, newest) do
    Enum.map(gens, fn gen -> {gen, summarize_gen_in_dir(dir, gen, gen == newest)} end)
  end

  defp summarize_gen_in_dir(dir, gen, false = _tail?) do
    case read_generation_meta(dir, gen) do
      {:ok, summary} -> summary
      :miss -> scan_generation_summary(dir, gen, false)
    end
  end

  defp summarize_gen_in_dir(dir, gen, true = _tail?) do
    scan_generation_summary(dir, gen, true)
  end

  defp scan_generation_summary(dir, gen, tail?) do
    init = %{
      coverage: nil,
      last_commit: nil,
      last_commit_log_offset: nil,
      high_water: nil,
      lacks_full_xid?: false
    }

    stream_generation(dir, gen, tail?, fn -> false end)
    |> Enum.reduce(init, fn
      %TransactionFragment{} = fragment, acc ->
        lacks_full_xid? = acc.lacks_full_xid? or not is_integer(Map.get(fragment, :full_xid))

        case fragment do
          %{commit: commit, last_log_offset: %LogOffset{tx_offset: tx_offset} = offset}
          when not is_nil(commit) ->
            %{
              acc
              | coverage: max_nil(acc.coverage, tx_offset),
                last_commit: max_nil(acc.last_commit, tx_offset),
                last_commit_log_offset: max_log_offset(acc.last_commit_log_offset, offset),
                high_water: max_nil(acc.high_water, tx_offset),
                lacks_full_xid?: lacks_full_xid?
            }

          %{last_log_offset: %LogOffset{tx_offset: tx_offset}} ->
            %{
              acc
              | high_water: max_nil(acc.high_water, tx_offset),
                lacks_full_xid?: lacks_full_xid?
            }

          _ ->
            %{acc | lacks_full_xid?: lacks_full_xid?}
        end

      {:idle_slot_boundary, tx_offset}, acc ->
        %{
          acc
          | coverage: max_nil(acc.coverage, tx_offset),
            high_water: max_nil(acc.high_water, tx_offset)
        }

      %{commit: commit, last_log_offset: %LogOffset{tx_offset: tx_offset} = offset}, acc
      when not is_nil(commit) ->
        %{
          acc
          | coverage: max_nil(acc.coverage, tx_offset),
            last_commit: max_nil(acc.last_commit, tx_offset),
            last_commit_log_offset: max_log_offset(acc.last_commit_log_offset, offset),
            high_water: max_nil(acc.high_water, tx_offset)
        }

      %{last_log_offset: %LogOffset{tx_offset: tx_offset}}, acc ->
        %{acc | high_water: max_nil(acc.high_water, tx_offset)}

      _event, acc ->
        acc
    end)
  end

  @doc """
  One-pass per-generation accounting: `coverage` is the boundary the generation
  contributes to the boot check (commits and idle markers alike), `last_commit` the
  newest real transaction commit it holds, nil when it holds none. A generation with
  a nil `last_commit` fans out nothing on replay.
  """
  @spec generation_summary(String.t(), non_neg_integer()) :: %{
          coverage: non_neg_integer() | nil,
          last_commit: non_neg_integer() | nil
        }
  def generation_summary(base_path, gen) do
    [{^gen, summary}] = summarize_generations(base_path, [gen])
    Map.take(summary, [:coverage, :last_commit])
  end

  @doc """
  The log offset the last journaled transaction ends at, or nil when the given generations hold
  no transaction commit. Unlike `last_commit_tx_offset/2` it ignores idle-slot boundaries, which
  carry no transaction, and keeps the position inside the transaction, so it can be compared
  with what a collector processed of a transaction delivered in fragments.
  """
  @spec last_commit_log_offset(String.t(), [non_neg_integer()]) :: LogOffset.t() | nil
  def last_commit_log_offset(base_path, gens) do
    summarize_generations(base_path, gens)
    |> Enum.reduce(nil, fn {_gen, %{last_commit_log_offset: offset}}, acc ->
      max_log_offset(acc, offset)
    end)
  end

  @doc """
  The last journal-durable commit boundary across the given generations, or nil when the
  journal holds no commit. Used by boot to check the journal covers the acked slot position.
  """
  @spec last_commit_tx_offset(String.t(), [non_neg_integer()]) :: non_neg_integer() | nil
  def last_commit_tx_offset(base_path, gens) do
    summarize_generations(base_path, gens)
    |> Enum.reduce(nil, fn {_gen, %{coverage: coverage}}, acc -> max_nil(acc, coverage) end)
  end

  @doc """
  The highest position the journal shows Electric took from the replication stream: a journaled
  fragment, committed or not, an idle boundary, or a boundary whose generation was reclaimed.
  Nil when it shows none, and when the scan finds the base path gone: one a remount brings back
  before the coverage is read would show that coverage alone, behind the transactions the
  generations hold. Raises when the journal's directory or its used marker cannot be read,
  when it holds no generation though the journal has written one, or when a coverage shown alone
  was read from a base path whose generations or used marker appear after their listing.
  """
  @spec high_water(String.t()) :: non_neg_integer() | nil
  def high_water(base_path) do
    case list_generations!(base_path) do
      :absent ->
        nil

      # A remount can leave the directory under its mount point in place of the base path, empty
      # say, so the listings find neither the used marker nor a generation, and bring the base path
      # back before its coverage is read. The listings run again after that read, and a coverage
      # they no longer find alone fails the scan.
      [] ->
        case coverage_record(base_path).reclaimed do
          nil ->
            nil

          reclaimed ->
            if list_generations!(base_path) == [],
              do: reclaimed,
              else:
                raise(
                  "the transaction journal at #{base_path} showed a generation or its used marker once its coverage was read"
                )
        end

      gens ->
        dir = Path.join(base_path, @journal_dir)
        newest = List.last(gens)

        do_summarize_generations(dir, gens, newest)
        |> Enum.reduce(coverage_record(base_path).reclaimed, fn {_gen, %{high_water: hw}}, acc ->
          max_nil(acc, hw)
        end)
    end
  end
end
