defmodule Electric.Shapes.Api.Multiplex.WebSocketTest do
  use ExUnit.Case, async: false

  import Plug.Conn
  import Plug.Test

  alias Electric.Plug.Router
  alias Electric.Plug.ShapeMultiplexPlug
  alias Electric.Replication.LogOffset
  alias Electric.Shapes.Api
  alias Electric.Shapes.Api.Multiplex
  alias Electric.Shapes.Api.Multiplex.WebSocket
  alias Electric.Shapes.ConsumerRegistry
  alias Electric.Shapes.Shape

  @items_shape %{"table" => "items", "where" => "value = 'a'"}

  defmodule Source do
    @behaviour Electric.Shapes.Api.Multiplex.Source

    @impl true
    def active?(_api, agent), do: Agent.get(agent, & &1.active?)

    @impl true
    def validate_shape(_api, handle, _offset, shape, agent) do
      {validation, definition} =
        Agent.get(agent, &{&1.validation, Map.get(&1.definitions, handle)})

      cond do
        validation == :raise -> raise "shape check failed"
        validation != :ok -> validation
        definition == shape -> :ok
        true -> :mismatch
      end
    end

    @impl true
    def lookup(_api, handle, agent) do
      Agent.get_and_update(agent, fn state ->
        result =
          case Map.fetch(state.heads, handle) do
            {:ok, offset} -> {:ok, offset}
            :error -> :not_found
          end

        {result, %{state | lookups: [handle | state.lookups]}}
      end)
    end

    @impl true
    def fetch_shape(_api, handle, agent) do
      case Agent.get(agent, &Map.fetch(&1.shapes, handle)) do
        {:ok, shape} -> {:ok, shape}
        :error -> :not_found
      end
    end

    @impl true
    def subscribe(_api, handle, ref, agent) do
      Agent.update(agent, fn state ->
        {new_head, advances} = Map.pop(state.advance_on_subscribe, handle)
        heads = if new_head, do: Map.put(state.heads, handle, new_head), else: state.heads

        %{
          state
          | advance_on_subscribe: advances,
            heads: heads,
            subscriptions: [{handle, ref} | state.subscriptions]
        }
      end)

      :ok
    end

    @impl true
    def unsubscribe(_api, handle, agent) do
      Agent.update(agent, fn state ->
        %{state | unsubscriptions: [handle | state.unsubscriptions]}
      end)

      :ok
    end
  end

  setup do
    stack_id = "multiplex-websocket-test"
    :ok = Electric.LsnTracker.initialize(stack_id)
    :ok = Electric.LsnTracker.set_last_processed_lsn(stack_id, 123)

    api = %Api{
      configured: true,
      stack_id: stack_id,
      long_poll_timeout: 20_000,
      send_cache_headers?: true
    }

    {:ok, source} =
      start_supervised(
        {Agent,
         fn ->
           %{
             active?: true,
             advance_on_subscribe: %{},
             definitions: %{"shape-1" => @items_shape},
             heads: %{"shape-1" => LogOffset.new(10, 0)},
             lookups: [],
             shapes: %{},
             subscriptions: [],
             unsubscriptions: [],
             validation: :ok
           }
         end}
      )

    %{api: api, source: source}
  end

  test "vouches for a shape whose consumer is dead only up to the end of its log", ctx do
    ConsumerRegistry.registry_table(ctx.api.stack_id)

    last_seen_lsn = fn ->
      %{"response" => %{"body" => [%{"headers" => headers}]}} =
        "request-1"
        |> Multiplex.no_change_frame(ctx.api, "shape-1", LogOffset.new(10, 0), nil, nil)
        |> Jason.encode!()
        |> Jason.decode!()

      headers["global_last_seen_lsn"]
    end

    assert last_seen_lsn.() == "123"

    {consumer, monitor} = spawn_monitor(fn -> :ok end)
    ConsumerRegistry.register_consumer(consumer, "shape-1", ctx.api.stack_id)
    assert_receive {:DOWN, ^monitor, :process, ^consumer, _reason}

    assert last_seen_lsn.() == "10"
  end

  test "refuses a watch beyond the connection's limit with a retryable error", ctx do
    state = init_socket(ctx, %{multiplex_max_watches: 1})

    assert {:push, {:text, ready}, state} =
             WebSocket.handle_in(watch_frame("request-1", "10_0", "40"), state)

    assert %{"type" => "ready", "id" => "request-1"} = Jason.decode!(ready)

    assert {:push, {:text, refused}, state} =
             WebSocket.handle_in(watch_frame("request-2", "10_0", "40"), state)

    assert %{
             "type" => "error",
             "id" => "request-2",
             "code" => "too_many_watches",
             "retryable" => true
           } = Jason.decode!(refused)

    assert ["request-1"] == Map.keys(state.watches)
  end

  test "subscribe-then-head recheck wakes a watch that raced with registration", ctx do
    Agent.update(ctx.source, fn state ->
      %{state | advance_on_subscribe: %{"shape-1" => LogOffset.new(11, 0)}}
    end)

    state = init_socket(ctx)

    assert {:push, {:text, payload}, state} =
             WebSocket.handle_in(watch_frame("request-1", "10_0", "40"), state)

    assert %{"type" => "wake", "id" => "request-1", "reason" => "changes"} =
             Jason.decode!(payload)

    assert state.watches == %{}
    assert state.handles == %{}

    source_state = Agent.get(ctx.source, & &1)
    assert length(source_state.subscriptions) == 1
    assert length(source_state.lookups) == 2
    assert source_state.unsubscriptions == ["shape-1"]
  end

  test "coalesces shape subscriptions and wakes every changed watch once", ctx do
    state = init_socket(ctx)

    assert {:push, {:text, ready_1}, state} =
             WebSocket.handle_in(watch_frame("request-1", "10_0", nil), state)

    assert %{"type" => "ready", "id" => "request-1"} = Jason.decode!(ready_1)

    assert {:push, {:text, ready_2}, state} =
             WebSocket.handle_in(watch_frame("request-2", "10_0", "20"), state)

    assert %{"type" => "ready", "id" => "request-2"} = Jason.decode!(ready_2)

    source_state = Agent.get(ctx.source, & &1)
    assert length(source_state.subscriptions) == 1
    assert length(source_state.lookups) == 3

    [subscription] = Map.values(state.handles)

    assert {:push, messages, state} =
             WebSocket.handle_info(
               {subscription.ref, :new_changes, LogOffset.new(11, 0)},
               state
             )

    frames = decode_messages(messages)

    assert MapSet.new(frames) ==
             MapSet.new([
               %{"type" => "wake", "id" => "request-1", "reason" => "changes"},
               %{"type" => "wake", "id" => "request-2", "reason" => "changes"}
             ])

    assert state.watches == %{}
    assert state.handles == %{}
    assert Agent.get(ctx.source, & &1.unsubscriptions) == ["shape-1"]
  end

  test "deadline returns a normal no-change HTTP envelope and advances the cursor", ctx do
    state = init_socket(ctx)

    assert {:push, {:text, _ready}, state} =
             WebSocket.handle_in(watch_frame("request-1", "10_0", "999999999999"), state)

    cancel_timer(state.deadline_timer_ref)
    expired_at = System.monotonic_time(:millisecond) - 1
    watch = %{Map.fetch!(state.watches, "request-1") | deadline: expired_at}
    token = make_ref()

    state = %{
      state
      | watches: %{"request-1" => watch},
        deadlines: :gb_trees.insert({expired_at, "request-1"}, true, :gb_trees.empty()),
        deadline_timer_at: expired_at,
        deadline_timer_ref: nil,
        deadline_timer_token: token
    }

    assert {:push, messages, state} =
             WebSocket.handle_info({:multiplex_deadline, token}, state)

    assert [%{"type" => "no_change"} = frame] = decode_messages(messages)

    assert %{
             "type" => "no_change",
             "id" => "request-1",
             "response" => %{
               "status" => 200,
               "headers" => headers,
               "body" => [
                 %{
                   "headers" => %{
                     "control" => "up-to-date",
                     "global_last_seen_lsn" => "123"
                   }
                 }
               ]
             }
           } = frame

    assert headers["electric-handle"] == "shape-1"
    assert headers["electric-offset"] == "10_0"
    assert headers["electric-has-data"] == "false"
    assert headers["electric-up-to-date"] == ""
    assert headers["cache-control"] == "public, max-age=5, stale-while-revalidate=5"
    assert headers["content-type"] == "application/json; charset=utf-8"
    assert is_binary(headers["etag"])
    assert String.to_integer(headers["electric-cursor"]) > 999_999_999_999
    assert state.watches == %{}
    assert state.handles == %{}
    assert length(Agent.get(ctx.source, & &1.lookups)) == 2
  end

  test "deadline no-change carries the full-xid source headers of the watched shape", ctx do
    Agent.update(ctx.source, fn state ->
      shape = %Shape{
        root_table: {"public", "items"},
        root_table_id: 1,
        source_positions: :full_xid,
        source_generation: "generation-a"
      }

      %{state | shapes: %{"shape-1" => shape}}
    end)

    {state, token} = armed_socket_past_deadline(ctx)

    assert {:push, messages, _state} = WebSocket.handle_info({:multiplex_deadline, token}, state)

    assert [%{"type" => "no_change", "response" => %{"headers" => headers}}] =
             decode_messages(messages)

    assert headers["electric-source-positions"] == "mvcc-full-xid-v1"
    assert headers["electric-source-generation"] == "generation-a"
  end

  test "deadline no-change for a legacy or vanished shape carries no source headers", ctx do
    {state, token} = armed_socket_past_deadline(ctx)

    assert {:push, messages, _state} = WebSocket.handle_info({:multiplex_deadline, token}, state)

    assert [%{"type" => "no_change", "response" => %{"headers" => headers}}] =
             decode_messages(messages)

    refute Map.has_key?(headers, "electric-source-positions")
    refute Map.has_key?(headers, "electric-source-generation")
  end

  test "timeout_ms shortens the wait but never extends it past the long-poll timeout", ctx do
    state = init_socket(ctx)
    before_ms = System.monotonic_time(:millisecond)

    assert {:push, {:text, _ready}, state} =
             WebSocket.handle_in(timed_watch_frame("request-1", 5_000), state)

    assert {:push, {:text, _ready}, state} =
             WebSocket.handle_in(timed_watch_frame("request-2", 60_000), state)

    after_ms = System.monotonic_time(:millisecond)
    short = Map.fetch!(state.watches, "request-1")
    capped = Map.fetch!(state.watches, "request-2")

    assert short.deadline in (before_ms + 5_000)..(after_ms + 5_000)

    assert capped.deadline in (before_ms + ctx.api.long_poll_timeout)..(after_ms +
                                                                          ctx.api.long_poll_timeout)

    assert state.deadline_timer_at == short.deadline
  end

  test "rejects a timeout_ms that is not a non-negative integer", ctx do
    state = init_socket(ctx)

    for timeout <- [-1, 1.5, "5000"] do
      assert {:push, {:text, payload}, _state} =
               WebSocket.handle_in(timed_watch_frame("request-1", timeout), state)

      assert %{"type" => "error", "id" => "request-1", "code" => "invalid_frame"} =
               Jason.decode!(payload)
    end
  end

  test "shape rotation wakes all watches without returning data", ctx do
    state = init_socket(ctx)

    assert {:push, {:text, _ready}, state} =
             WebSocket.handle_in(watch_frame("request-1", "10_0", nil), state)

    [subscription] = Map.values(state.handles)

    assert {:push, messages, state} =
             WebSocket.handle_info({subscription.ref, :shape_rotation}, state)

    assert [%{"type" => "wake", "id" => "request-1", "reason" => "rotation"}] =
             decode_messages(messages)

    assert state.watches == %{}
    assert state.handles == %{}
  end

  test "a regressed head during registration wakes as a rotation", ctx do
    Agent.update(ctx.source, fn state ->
      %{state | advance_on_subscribe: %{"shape-1" => LogOffset.new(9, 0)}}
    end)

    state = init_socket(ctx)

    assert {:push, {:text, payload}, state} =
             WebSocket.handle_in(watch_frame("request-1", "10_0", nil), state)

    assert %{"type" => "wake", "id" => "request-1", "reason" => "rotation"} =
             Jason.decode!(payload)

    assert state.watches == %{}
    assert state.handles == %{}
  end

  test "a requested offset ahead of the observed head wakes as a rotation", ctx do
    state = init_socket(ctx)

    assert {:push, {:text, payload}, state} =
             WebSocket.handle_in(watch_frame("request-1", "11_0", nil), state)

    assert %{"type" => "wake", "id" => "request-1", "reason" => "rotation"} =
             Jason.decode!(payload)

    assert state.watches == %{}
    assert state.handles == %{}
    assert Agent.get(ctx.source, & &1.subscriptions) == []
  end

  test "unwatch is idempotent and removes the underlying subscription", ctx do
    state = init_socket(ctx)

    assert {:push, {:text, _ready}, state} =
             WebSocket.handle_in(watch_frame("request-1", "10_0", nil), state)

    assert {:ok, state} =
             WebSocket.handle_in(
               {Jason.encode!(%{type: "unwatch", id: "request-1"}), opcode: :text},
               state
             )

    assert {:ok, state} =
             WebSocket.handle_in(
               {Jason.encode!(%{type: "unwatch", id: "request-1"}), opcode: :text},
               state
             )

    assert state.watches == %{}
    assert Agent.get(ctx.source, & &1.unsubscriptions) == ["shape-1"]
  end

  test "arms the canonical 0_inf quiet-shape offset", ctx do
    Agent.update(ctx.source, fn state ->
      %{state | heads: %{"shape-1" => LogOffset.last_before_real_offsets()}}
    end)

    state = init_socket(ctx)

    assert {:push, {:text, payload}, state} =
             WebSocket.handle_in(watch_frame("request-1", "0_inf", nil), state)

    assert %{"type" => "ready", "id" => "request-1"} = Jason.decode!(payload)
    assert Map.has_key?(state.watches, "request-1")
  end

  test "rejects other special and missing cursor watch values", ctx do
    state = init_socket(ctx)

    assert {:push, {:text, payload}, state} =
             WebSocket.handle_in(watch_frame("request-1", "1_inf", nil), state)

    assert %{"type" => "error", "code" => "invalid_offset", "retryable" => false} =
             Jason.decode!(payload)

    frame = %{
      type: "watch",
      id: "request-2",
      handle: "shape-1",
      offset: "10_0",
      shape: @items_shape
    }

    assert {:push, {:text, payload}, _state} =
             WebSocket.handle_in({Jason.encode!(frame), opcode: :text}, state)

    assert %{"type" => "error", "code" => "invalid_frame", "retryable" => false} =
             Jason.decode!(payload)
  end

  test "refuses a watch whose handle is not the shape of its definition before reading its head",
       ctx do
    state = init_socket(ctx)
    other_shape = %{"table" => "items", "where" => "value = 'b'"}

    for {id, offset} <- [{"behind", "9_0"}, {"at-head", "10_0"}, {"ahead", "11_0"}] do
      frame = %{
        type: "watch",
        id: id,
        handle: "shape-1",
        offset: offset,
        cursor: nil,
        shape: other_shape
      }

      assert {:push, {:text, payload}, state} =
               WebSocket.handle_in({Jason.encode!(frame), opcode: :text}, state)

      assert %{"type" => "error", "id" => ^id, "code" => "shape_mismatch", "retryable" => false} =
               Jason.decode!(payload)

      assert state.watches == %{}
    end

    source_state = Agent.get(ctx.source, & &1)
    assert source_state.lookups == []
    assert source_state.subscriptions == []
  end

  test "refuses a watch that carries no shape definition", ctx do
    state = init_socket(ctx)

    for shape <- [nil, "items"] do
      frame = %{type: "watch", id: "request-1", handle: "shape-1", offset: "9_0", cursor: nil}
      frame = if shape, do: Map.put(frame, :shape, shape), else: frame

      assert {:push, {:text, payload}, _state} =
               WebSocket.handle_in({Jason.encode!(frame), opcode: :text}, state)

      assert %{
               "type" => "error",
               "id" => "request-1",
               "code" => "invalid_frame",
               "retryable" => false
             } = Jason.decode!(payload)
    end

    assert Agent.get(ctx.source, & &1.lookups) == []
  end

  test "refuses a definition it cannot check, and asks for a retry only when the check failed",
       ctx do
    state = init_socket(ctx)

    for {validation, code, retryable} <- [
          {:invalid, "invalid_shape", false},
          {:unavailable, "shape_unavailable", true},
          {:raise, "shape_unavailable", true}
        ] do
      Agent.update(ctx.source, &%{&1 | validation: validation})

      assert {:push, {:text, payload}, state} =
               WebSocket.handle_in(watch_frame("request-1", "9_0", nil), state)

      assert %{"type" => "error", "id" => "request-1", "code" => ^code, "retryable" => ^retryable} =
               Jason.decode!(payload)

      assert state.watches == %{}
    end

    assert Agent.get(ctx.source, & &1.lookups) == []
  end

  test "closes an established socket when active ownership is lost", ctx do
    state = init_socket(ctx)
    Agent.update(ctx.source, &%{&1 | active?: false})

    assert {:stop, {:shutdown, :restart}, {1012, _reason}, [{:text, payload}], _state} =
             WebSocket.handle_info(:multiplex_check_availability, state)

    assert %{"type" => "error", "code" => "inactive_instance", "retryable" => true} =
             Jason.decode!(payload)
  end

  describe "ShapeMultiplexPlug" do
    test "upgrades with the selected subprotocol", ctx do
      conn = websocket_conn() |> ShapeMultiplexPlug.call(plug_opts(ctx))

      assert conn.state == :upgraded
      assert get_resp_header(conn, "sec-websocket-protocol") == [Multiplex.protocol()]
    end

    test "checks the embedding availability guard before upgrade", ctx do
      opts = Keyword.put(plug_opts(ctx), :availability_guard, fn -> {:error, :not_owner} end)
      conn = websocket_conn() |> ShapeMultiplexPlug.call(opts)

      assert conn.status == 503

      assert %{"code" => "inactive_instance", "retryable" => true} =
               Jason.decode!(conn.resp_body)
    end

    test "requires the versioned subprotocol", ctx do
      conn =
        conn(:get, "/v1/shape/multiplex")
        |> with_host_header()
        |> put_req_header("connection", "upgrade")
        |> put_req_header("upgrade", "websocket")
        |> put_req_header("sec-websocket-key", Base.encode64(:crypto.strong_rand_bytes(16)))
        |> put_req_header("sec-websocket-version", "13")
        |> ShapeMultiplexPlug.call(plug_opts(ctx))

      assert conn.status == 400
      assert %{"code" => "unsupported_subprotocol"} = Jason.decode!(conn.resp_body)
    end
  end

  test "standalone router authenticates the multiplex endpoint" do
    opts = Router.init(secret: "source-secret", stack_id: "router-auth-test")

    conn =
      conn(:get, "/v1/shape/multiplex")
      |> Router.call(opts)

    assert conn.status == 401
  end

  describe "bounded deadline expiry" do
    test "drains all simultaneous expirations in one callback when batch size is unset", ctx do
      state = init_socket(ctx)
      assert state.deadline_batch_size == 0

      ids = Enum.map(1..5, &"request-#{&1}")
      state = arm_watches(state, Enum.map(ids, &{&1, "shape-1"}))
      {state, token} = expire_watches(state, ids)

      assert {:push, messages, state} = WebSocket.handle_info({:multiplex_deadline, token}, state)

      assert Enum.map(decode_messages(messages), &{&1["type"], &1["id"]}) ==
               Enum.map(ids, &{"no_change", &1})

      assert state.watches == %{}
      assert state.handles == %{}
      assert state.deadline_timer_at == nil
      assert state.deadline_timer_token == nil
      refute_received {:multiplex_deadline, _}
    end

    test "drains simultaneous expirations in bounded chunks and ignores stale tokens", ctx do
      add_shape(ctx.source, "shape-2")
      state = init_socket(ctx, %{multiplex_deadline_batch_size: 2})

      watches = [
        {"request-1", "shape-1"},
        {"request-2", "shape-1"},
        {"request-3", "shape-2"},
        {"request-4", "shape-2"},
        {"request-5", "shape-2"}
      ]

      state = arm_watches(state, watches)
      expired_at = System.monotonic_time(:millisecond) - 1
      {state, token_1} = expire_watches(state, Enum.map(watches, &elem(&1, 0)), expired_at)

      assert {:push, messages_1, state} =
               WebSocket.handle_info({:multiplex_deadline, token_1}, state)

      assert Enum.map(decode_messages(messages_1), &{&1["type"], &1["id"]}) == [
               {"no_change", "request-1"},
               {"no_change", "request-2"}
             ]

      assert Map.keys(state.handles) == ["shape-2"]
      assert Agent.get(ctx.source, & &1.unsubscriptions) == ["shape-1"]
      assert state.deadline_timer_at == expired_at
      assert state.deadline_timer_ref == nil
      token_2 = state.deadline_timer_token
      assert is_reference(token_2) and token_2 != token_1
      assert_received {:multiplex_deadline, ^token_2}

      assert {:ok, ^state} = WebSocket.handle_info({:multiplex_deadline, token_1}, state)

      assert {:push, messages_2, state} =
               WebSocket.handle_info({:multiplex_deadline, token_2}, state)

      assert Enum.map(decode_messages(messages_2), &{&1["type"], &1["id"]}) == [
               {"no_change", "request-3"},
               {"no_change", "request-4"}
             ]

      assert Map.keys(state.handles) == ["shape-2"]
      token_3 = state.deadline_timer_token
      assert is_reference(token_3) and token_3 != token_2
      assert_received {:multiplex_deadline, ^token_3}

      assert {:push, messages_3, state} =
               WebSocket.handle_info({:multiplex_deadline, token_3}, state)

      assert Enum.map(decode_messages(messages_3), &{&1["type"], &1["id"]}) == [
               {"no_change", "request-5"}
             ]

      assert state.watches == %{}
      assert state.handles == %{}
      assert state.deadline_timer_at == nil
      assert state.deadline_timer_ref == nil
      assert state.deadline_timer_token == nil
      assert Agent.get(ctx.source, & &1.unsubscriptions) == ["shape-2", "shape-1"]
      refute_received {:multiplex_deadline, _}
    end

    test "delivers interleaved change wakes between deadline chunks without duplicate no_change",
         ctx do
      add_shape(ctx.source, "shape-2")
      state = init_socket(ctx, %{multiplex_deadline_batch_size: 2})

      watches = [
        {"request-1", "shape-1"},
        {"request-2", "shape-2"},
        {"request-3", "shape-1"},
        {"request-4", "shape-2"}
      ]

      state = arm_watches(state, watches)
      {state, token_1} = expire_watches(state, Enum.map(watches, &elem(&1, 0)))

      assert {:push, messages_1, state} =
               WebSocket.handle_info({:multiplex_deadline, token_1}, state)

      assert Enum.map(decode_messages(messages_1), &{&1["type"], &1["id"]}) == [
               {"no_change", "request-1"},
               {"no_change", "request-2"}
             ]

      token_2 = state.deadline_timer_token
      assert_received {:multiplex_deadline, ^token_2}

      shape_1_ref = state.handles["shape-1"].ref

      assert {:push, wake_messages, state} =
               WebSocket.handle_info({shape_1_ref, :new_changes, LogOffset.new(11, 0)}, state)

      assert [%{"type" => "wake", "id" => "request-3", "reason" => "changes"}] =
               decode_messages(wake_messages)

      assert state.deadline_timer_token == token_2
      assert Agent.get(ctx.source, & &1.unsubscriptions) == ["shape-1"]

      assert {:push, messages_2, state} =
               WebSocket.handle_info({:multiplex_deadline, token_2}, state)

      assert [%{"type" => "no_change", "id" => "request-4"}] = decode_messages(messages_2)
      assert state.watches == %{}
      assert state.handles == %{}
      assert Agent.get(ctx.source, & &1.unsubscriptions) == ["shape-2", "shape-1"]
      refute_received {:multiplex_deadline, _}
    end

    test "delivers interleaved shape rotations between chunks and ignores stale continuation",
         ctx do
      state = init_socket(ctx, %{multiplex_deadline_batch_size: 1})
      ids = ["request-1", "request-2", "request-3"]
      state = arm_watches(state, Enum.map(ids, &{&1, "shape-1"}))
      {state, token_1} = expire_watches(state, ids)

      assert {:push, messages_1, state} =
               WebSocket.handle_info({:multiplex_deadline, token_1}, state)

      assert [%{"type" => "no_change", "id" => "request-1"}] = decode_messages(messages_1)
      token_2 = state.deadline_timer_token
      assert_received {:multiplex_deadline, ^token_2}

      shape_1_ref = state.handles["shape-1"].ref

      assert {:push, rotation_messages, state} =
               WebSocket.handle_info({shape_1_ref, :shape_rotation}, state)

      assert MapSet.new(decode_messages(rotation_messages)) ==
               MapSet.new([
                 %{"type" => "wake", "id" => "request-2", "reason" => "rotation"},
                 %{"type" => "wake", "id" => "request-3", "reason" => "rotation"}
               ])

      assert state.watches == %{}
      assert state.handles == %{}
      assert state.deadline_timer_token == nil

      assert {:ok, ^state} = WebSocket.handle_info({:multiplex_deadline, token_2}, state)
      assert Agent.get(ctx.source, & &1.unsubscriptions) == ["shape-1"]
    end

    test "respects interleaved unwatch between chunks and ignores stale continuation", ctx do
      state = init_socket(ctx, %{multiplex_deadline_batch_size: 1})
      ids = ["request-1", "request-2", "request-3"]
      state = arm_watches(state, Enum.map(ids, &{&1, "shape-1"}))
      {state, token_1} = expire_watches(state, ids)

      assert {:push, messages_1, state} =
               WebSocket.handle_info({:multiplex_deadline, token_1}, state)

      assert [%{"type" => "no_change", "id" => "request-1"}] = decode_messages(messages_1)
      token_2 = state.deadline_timer_token
      assert_received {:multiplex_deadline, ^token_2}

      assert {:ok, state} =
               WebSocket.handle_in(
                 {Jason.encode!(%{type: "unwatch", id: "request-2"}), opcode: :text},
                 state
               )

      assert {:push, messages_2, state} =
               WebSocket.handle_info({:multiplex_deadline, token_2}, state)

      assert [%{"type" => "no_change", "id" => "request-3"}] = decode_messages(messages_2)
      assert state.watches == %{}
      assert state.handles == %{}
      refute_received {:multiplex_deadline, _}

      # Unwatching all remaining watches cancels the continuation via token invalidation
      state = arm_watches(state, [{"request-4", "shape-1"}, {"request-5", "shape-1"}])
      {state, token_3} = expire_watches(state, ["request-4", "request-5"])

      assert {:push, messages_3, state} =
               WebSocket.handle_info({:multiplex_deadline, token_3}, state)

      assert [%{"type" => "no_change", "id" => "request-4"}] = decode_messages(messages_3)
      token_4 = state.deadline_timer_token
      assert_received {:multiplex_deadline, ^token_4}

      assert {:ok, state} =
               WebSocket.handle_in(
                 {Jason.encode!(%{type: "unwatch", id: "request-5"}), opcode: :text},
                 state
               )

      assert state.watches == %{}
      assert state.deadline_timer_token == nil
      assert {:ok, ^state} = WebSocket.handle_info({:multiplex_deadline, token_4}, state)
    end

    test "rotates continuation token when unwatch shifts to a later already-due deadline", ctx do
      state = init_socket(ctx, %{multiplex_deadline_batch_size: 1})

      state =
        arm_watches(state, [
          {"request-1", "shape-1"},
          {"request-2", "shape-1"},
          {"request-3", "shape-1"}
        ])

      now = System.monotonic_time(:millisecond)
      earlier = now - 20
      later_due = now - 10

      {state, token_1} =
        expire_watches_at(state, %{
          "request-1" => earlier,
          "request-2" => earlier,
          "request-3" => later_due
        })

      assert {:push, messages_1, state} =
               WebSocket.handle_info({:multiplex_deadline, token_1}, state)

      assert [%{"type" => "no_change", "id" => "request-1"}] = decode_messages(messages_1)
      token_2 = state.deadline_timer_token
      assert state.deadline_timer_at == earlier
      assert_received {:multiplex_deadline, ^token_2}

      # Unwatching the last watch at `earlier` shifts `next_deadline` to `later_due`
      assert {:ok, state} =
               WebSocket.handle_in(
                 {Jason.encode!(%{type: "unwatch", id: "request-2"}), opcode: :text},
                 state
               )

      token_3 = state.deadline_timer_token
      assert token_3 != token_2
      assert state.deadline_timer_at == later_due
      assert state.deadline_timer_ref == nil
      assert_received {:multiplex_deadline, ^token_3}

      # Old continuation token is ignored; new token drains the remaining due watch
      assert {:ok, ^state} = WebSocket.handle_info({:multiplex_deadline, token_2}, state)

      assert {:push, messages_2, state} =
               WebSocket.handle_info({:multiplex_deadline, token_3}, state)

      assert [%{"type" => "no_change", "id" => "request-3"}] = decode_messages(messages_2)
      assert state.watches == %{}
      assert state.handles == %{}
      refute_received {:multiplex_deadline, _}
    end

    test "schedules a future timer after finishing an expired burst", ctx do
      state = init_socket(ctx, %{multiplex_deadline_batch_size: 2})

      state =
        arm_watches(state, [
          {"request-1", "shape-1"},
          {"request-2", "shape-1"},
          {"request-3", "shape-1"},
          {"request-4", "shape-1"}
        ])

      future_deadline = Map.fetch!(state.watches, "request-4").deadline
      {state, token_1} = expire_watches(state, ["request-1", "request-2", "request-3"])

      assert {:push, messages_1, state} =
               WebSocket.handle_info({:multiplex_deadline, token_1}, state)

      assert Enum.map(decode_messages(messages_1), & &1["id"]) == ["request-1", "request-2"]
      token_2 = state.deadline_timer_token
      assert state.deadline_timer_ref == nil
      assert_received {:multiplex_deadline, ^token_2}

      assert {:push, messages_2, state} =
               WebSocket.handle_info({:multiplex_deadline, token_2}, state)

      assert Enum.map(decode_messages(messages_2), & &1["id"]) == ["request-3"]
      assert Map.keys(state.watches) == ["request-4"]
      assert state.deadline_timer_at == future_deadline
      assert is_reference(state.deadline_timer_ref)
      assert is_reference(state.deadline_timer_token)
      refute_received {:multiplex_deadline, _}

      cancel_timer(state.deadline_timer_ref)
    end

    test "stops mid-burst when active ownership is lost between chunks", ctx do
      state = init_socket(ctx, %{multiplex_deadline_batch_size: 1})
      state = arm_watches(state, [{"request-1", "shape-1"}, {"request-2", "shape-1"}])
      {state, token_1} = expire_watches(state, ["request-1", "request-2"])

      assert {:push, messages_1, state} =
               WebSocket.handle_info({:multiplex_deadline, token_1}, state)

      assert [%{"type" => "no_change", "id" => "request-1"}] = decode_messages(messages_1)
      token_2 = state.deadline_timer_token
      assert_received {:multiplex_deadline, ^token_2}

      Agent.update(ctx.source, &%{&1 | active?: false})

      assert {:stop, {:shutdown, :restart}, {1012, _reason}, [{:text, payload}], _state} =
               WebSocket.handle_info({:multiplex_deadline, token_2}, state)

      assert %{"type" => "error", "code" => "inactive_instance", "retryable" => true} =
               Jason.decode!(payload)
    end

    test "reads multiplex_deadline_batch_size from StackConfig and lets opts override it", ctx do
      stack_id = "multiplex-deadline-batch-config-#{System.unique_integer([:positive])}"
      start_supervised!({Electric.ProcessRegistry, stack_id: stack_id})

      start_supervised!(
        {Electric.StackConfig,
         stack_id: stack_id, seed_config: [multiplex_deadline_batch_size: 2]}
      )

      :ok = Electric.LsnTracker.initialize(stack_id)
      :ok = Electric.LsnTracker.set_last_processed_lsn(stack_id, 123)

      ctx = %{ctx | api: %{ctx.api | stack_id: stack_id}}

      state = init_socket(ctx)
      assert state.deadline_batch_size == 2

      ids = ["request-1", "request-2", "request-3"]
      state = arm_watches(state, Enum.map(ids, &{&1, "shape-1"}))
      {state, token_1} = expire_watches(state, ids)

      assert {:push, messages_1, state} =
               WebSocket.handle_info({:multiplex_deadline, token_1}, state)

      assert Enum.map(decode_messages(messages_1), & &1["id"]) == ["request-1", "request-2"]
      token_2 = state.deadline_timer_token
      assert_received {:multiplex_deadline, ^token_2}

      assert {:push, messages_2, state} =
               WebSocket.handle_info({:multiplex_deadline, token_2}, state)

      assert Enum.map(decode_messages(messages_2), & &1["id"]) == ["request-3"]
      assert state.watches == %{}
      refute_received {:multiplex_deadline, _}

      # Explicit opts override StackConfig (including 0 to disable batching)
      unbounded_state = init_socket(ctx, %{multiplex_deadline_batch_size: 0})
      assert unbounded_state.deadline_batch_size == 0

      unbounded_state = arm_watches(unbounded_state, Enum.map(ids, &{&1, "shape-1"}))
      {unbounded_state, token_all} = expire_watches(unbounded_state, ids)

      assert {:push, all_messages, unbounded_state} =
               WebSocket.handle_info({:multiplex_deadline, token_all}, unbounded_state)

      assert Enum.map(decode_messages(all_messages), & &1["id"]) == ids
      assert unbounded_state.watches == %{}
      refute_received {:multiplex_deadline, _}

      override_state = init_socket(ctx, %{multiplex_deadline_batch_size: 1})
      assert override_state.deadline_batch_size == 1
    end
  end

  defp init_socket(ctx, opts \\ %{}) do
    assert {:ok, state} =
             WebSocket.init(
               Map.merge(
                 %{
                   api: ctx.api,
                   multiplex_source: Source,
                   multiplex_source_opts: ctx.source,
                   multiplex_status_check_interval: 60_000
                 },
                 opts
               )
             )

    state
  end

  defp armed_socket_past_deadline(ctx) do
    state = init_socket(ctx)

    assert {:push, {:text, _ready}, state} =
             WebSocket.handle_in(watch_frame("request-1", "10_0", "40"), state)

    cancel_timer(state.deadline_timer_ref)
    expired_at = System.monotonic_time(:millisecond) - 1
    watch = %{Map.fetch!(state.watches, "request-1") | deadline: expired_at}
    token = make_ref()

    state = %{
      state
      | watches: %{"request-1" => watch},
        deadlines: :gb_trees.insert({expired_at, "request-1"}, true, :gb_trees.empty()),
        deadline_timer_at: expired_at,
        deadline_timer_ref: nil,
        deadline_timer_token: token
    }

    {state, token}
  end

  defp timed_watch_frame(id, timeout_ms) do
    {Jason.encode!(%{
       type: "watch",
       id: id,
       handle: "shape-1",
       offset: "10_0",
       cursor: nil,
       shape: @items_shape,
       timeout_ms: timeout_ms
     }), opcode: :text}
  end

  defp watch_frame(id, offset, cursor, handle \\ "shape-1") do
    {Jason.encode!(%{
       type: "watch",
       id: id,
       handle: handle,
       offset: offset,
       cursor: cursor,
       shape: @items_shape
     }), opcode: :text}
  end

  defp add_shape(source, handle) do
    Agent.update(source, fn state ->
      %{
        state
        | definitions: Map.put(state.definitions, handle, @items_shape),
          heads: Map.put(state.heads, handle, LogOffset.new(10, 0))
      }
    end)
  end

  defp arm_watches(state, watches) do
    Enum.reduce(watches, state, fn {id, handle}, state ->
      assert {:push, {:text, ready}, state} =
               WebSocket.handle_in(watch_frame(id, "10_0", "40", handle), state)

      assert %{"type" => "ready", "id" => ^id} = Jason.decode!(ready)
      state
    end)
  end

  defp expire_watches(state, ids, expired_at \\ System.monotonic_time(:millisecond) - 1) do
    expire_watches_at(state, Map.new(ids, &{&1, expired_at}))
  end

  defp expire_watches_at(state, deadlines_by_id) do
    cancel_timer(state.deadline_timer_ref)

    watches =
      Map.new(state.watches, fn {id, watch} ->
        case Map.fetch(deadlines_by_id, id) do
          {:ok, deadline} -> {id, %{watch | deadline: deadline}}
          :error -> {id, watch}
        end
      end)

    deadlines =
      Enum.reduce(watches, :gb_trees.empty(), fn {id, watch}, tree ->
        :gb_trees.insert({watch.deadline, id}, true, tree)
      end)

    {{earliest_deadline, _id}, _value} = :gb_trees.smallest(deadlines)
    token = make_ref()

    state = %{
      state
      | watches: watches,
        deadlines: deadlines,
        deadline_timer_at: earliest_deadline,
        deadline_timer_ref: nil,
        deadline_timer_token: token
    }

    {state, token}
  end

  defp websocket_conn do
    conn(:get, "/v1/shape/multiplex")
    |> with_host_header()
    |> put_req_header("connection", "upgrade")
    |> put_req_header("upgrade", "websocket")
    |> put_req_header("sec-websocket-key", Base.encode64(:crypto.strong_rand_bytes(16)))
    |> put_req_header("sec-websocket-version", "13")
    |> put_req_header("sec-websocket-protocol", Multiplex.protocol())
  end

  defp plug_opts(ctx) do
    [
      api: ctx.api,
      availability_guard: fn -> :ok end,
      multiplex_source: Source,
      multiplex_source_opts: ctx.source,
      subprotocol: Multiplex.protocol()
    ]
  end

  defp decode_messages({:text, payload}), do: [Jason.decode!(payload)]

  defp decode_messages(messages),
    do: Enum.map(messages, fn {:text, payload} -> Jason.decode!(payload) end)

  defp cancel_timer(nil), do: :ok
  defp cancel_timer(ref), do: Process.cancel_timer(ref)

  defp with_host_header(conn) do
    %{conn | host: "example.test", req_headers: [{"host", "example.test"} | conn.req_headers]}
  end
end
