defmodule Electric.Telemetry.OpenTelemetryTest do
  alias Electric.Telemetry.OpenTelemetry
  alias Electric.Telemetry.Sampler

  use ExUnit.Case, async: true
  use Repatch.ExUnit

  @stack_id "the_stack_id"

  defp report_span_creation do
    test_pid = self()

    Repatch.patch(:otel_tracer, :with_span, fn tracer, name, opts, fun ->
      send(test_pid, :span_created)
      Repatch.real(:otel_tracer, :with_span, [tracer, name, opts, fun])
    end)
  end

  test "baggage is propagated to new processes when the context is carried over" do
    OpenTelemetry.with_span("test", %{}, @stack_id, fn ->
      OpenTelemetry.set_in_baggage("some_key", "some_value")

      context = OpenTelemetry.get_current_context()

      Task.async(fn ->
        OpenTelemetry.set_current_context(context)

        assert OpenTelemetry.get_from_baggage("some_key") == "some_value"
      end)
      |> Task.await()
    end)
  end

  describe "with_span/4" do
    test "creates a OTEL span" do
      report_span_creation()

      OpenTelemetry.with_span("test_span", %{}, @stack_id, fn ->
        :some_code
      end)

      assert_received :span_created
    end

    test "does not create an OTEL span if the samler does not include it" do
      report_span_creation()
      Repatch.patch(Sampler, :include_span?, fn _ -> false end)

      OpenTelemetry.with_span("test_span", %{}, @stack_id, fn ->
        :some_code
      end)

      refute_received :span_created
    end

    test "calls :telemetry.span/3 even if the samler does not include it" do
      pid = self()

      :telemetry.attach(
        pid,
        [:electric, :test_span, :start],
        fn _, _, _, _ -> send(pid, :span_started) end,
        nil
      )

      Repatch.patch(Sampler, :include_span?, fn _ -> false end)

      OpenTelemetry.with_span("test_span", %{}, @stack_id, fn ->
        :some_code
      end)

      assert_receive :span_started
    end
  end

  describe "with_child_span/4" do
    test "creates a span if there is a parent span" do
      OpenTelemetry.with_span("parent_span", %{}, @stack_id, fn ->
        report_span_creation()

        OpenTelemetry.with_child_span("child_span", %{}, @stack_id, fn ->
          :some_code
        end)

        assert_received :span_created
      end)
    end

    test "does not create a span if there is not a parent span" do
      report_span_creation()

      OpenTelemetry.with_child_span("child_span", %{}, @stack_id, fn ->
        :some_code
      end)

      refute_received :span_created
    end

    test "calls :telemetry.span/3 even if there is not a parent span" do
      pid = self()

      :telemetry.attach(
        pid,
        [:electric, :child_span, :start],
        fn _, _, _, _ -> send(pid, :span_started) end,
        nil
      )

      OpenTelemetry.with_child_span("child_span", %{}, @stack_id, fn ->
        :some_code
      end)

      assert_receive :span_started
    end

    test "does not create a span if the sampler does not include the child span" do
      OpenTelemetry.with_span("parent_span", %{}, @stack_id, fn ->
        report_span_creation()

        Repatch.patch(Sampler, :include_span?, fn _ -> false end)

        OpenTelemetry.with_child_span("child_span", %{}, @stack_id, fn ->
          :some_code
        end)

        refute_received :span_created
      end)
    end
  end

  describe "with_flattened_span/2" do
    test "records duration and prefixed memory attributes on the current span" do
      test_pid = self()

      Repatch.patch(:otel_span, :set_attributes, fn ctx, attrs ->
        send(test_pid, {:set_attributes, attrs})
        Repatch.real(:otel_span, :set_attributes, [ctx, attrs])
      end)

      {result, memory_calls} =
        count_process_memory_calls(fn ->
          OpenTelemetry.with_span("test_span", %{}, @stack_id, fn ->
            OpenTelemetry.with_flattened_span("inner_op", fn -> :some_result end)
          end)
        end)

      assert result == :some_result
      assert memory_calls == 2

      assert_received {:set_attributes,
                       %{
                         "inner_op.duration_ms" => duration_ms,
                         "inner_op.memory.start.process_bytes" => start_process_bytes,
                         "inner_op.memory.start.binary_bytes" => _,
                         "inner_op.memory.end.process_bytes" => _,
                         "inner_op.memory.end.binary_bytes" => _
                       }}

      assert is_float(duration_ms) and duration_ms >= 0
      assert is_integer(start_process_bytes) and start_process_bytes > 0
    end

    test "still records attributes when the function raises" do
      test_pid = self()

      Repatch.patch(:otel_span, :set_attributes, fn ctx, attrs ->
        send(test_pid, {:set_attributes, attrs})
        Repatch.real(:otel_span, :set_attributes, [ctx, attrs])
      end)

      assert_raise RuntimeError, "boom", fn ->
        OpenTelemetry.with_span("test_span", %{}, @stack_id, fn ->
          OpenTelemetry.with_flattened_span("inner_op", fn -> raise "boom" end)
        end)
      end

      assert_received {:set_attributes, %{"inner_op.duration_ms" => _}}
    end

    test "only calls the function when outside any span context" do
      test_pid = self()

      Repatch.patch(:otel_span, :set_attributes, fn ctx, attrs ->
        send(test_pid, {:set_attributes, attrs})
        Repatch.real(:otel_span, :set_attributes, [ctx, attrs])
      end)

      assert OpenTelemetry.with_flattened_span("inner_op", fn -> :some_result end) ==
               :some_result

      refute_received {:set_attributes, _}
    end

    test "only calls the function under a span that is not recording" do
      test_pid = self()

      Repatch.patch(:otel_span, :set_attributes, fn ctx, attrs ->
        send(test_pid, {:set_attributes, attrs})
        Repatch.real(:otel_span, :set_attributes, [ctx, attrs])
      end)

      # What a sampler that drops the trace leaves current: a span context that records nothing.
      :otel_tracer.set_current_span(:otel_tracer.from_remote_span(1, 1, 0))

      {result, memory_calls} =
        count_process_memory_calls(fn ->
          OpenTelemetry.with_flattened_span("inner_op", fn -> :some_result end)
        end)

      assert result == :some_result
      assert memory_calls == 0
      refute_received {:set_attributes, _}
    end
  end

  describe "process_memory_attributes/1" do
    test "returns process and binary memory for :start phase" do
      attrs = OpenTelemetry.process_memory_attributes(:start)

      assert %{
               "memory.start.process_bytes" => process_bytes,
               "memory.start.binary_bytes" => binary_bytes
             } = attrs

      assert is_integer(process_bytes) and process_bytes > 0
      assert is_integer(binary_bytes) and binary_bytes >= 0
    end

    test "returns process and binary memory for :end phase" do
      attrs = OpenTelemetry.process_memory_attributes(:end)

      assert %{
               "memory.end.process_bytes" => process_bytes,
               "memory.end.binary_bytes" => binary_bytes
             } = attrs

      assert is_integer(process_bytes) and process_bytes > 0
      assert is_integer(binary_bytes) and binary_bytes >= 0
    end

    test "rejects phase values other than :start or :end" do
      # apply/3 hides the intentionally invalid arguments from the type checker.
      assert_raise FunctionClauseError, fn ->
        apply(OpenTelemetry, :process_memory_attributes, [nil])
      end

      assert_raise FunctionClauseError, fn ->
        apply(OpenTelemetry, :process_memory_attributes, ["start"])
      end
    end
  end

  describe "add_process_memory_attributes/1" do
    test "forwards memory attributes through set_attributes on the current span" do
      test_pid = self()

      Repatch.patch(:otel_span, :set_attributes, fn ctx, attrs ->
        send(test_pid, {:set_attributes, attrs})
        Repatch.real(:otel_span, :set_attributes, [ctx, attrs])
      end)

      OpenTelemetry.with_span("test_span", %{}, @stack_id, fn ->
        OpenTelemetry.add_process_memory_attributes(:start)
      end)

      assert_received {:set_attributes,
                       %{
                         "memory.start.process_bytes" => process_bytes,
                         "memory.start.binary_bytes" => binary_bytes
                       }}

      assert is_integer(process_bytes) and process_bytes > 0
      assert is_integer(binary_bytes) and binary_bytes >= 0
    end

    test "is a no-op outside any span context" do
      # No surrounding with_span — should short-circuit and skip Process.info
      assert OpenTelemetry.add_process_memory_attributes(:start) == false
    end

    test "is a no-op under a span that is not recording" do
      test_pid = self()

      Repatch.patch(:otel_span, :set_attributes, fn ctx, attrs ->
        send(test_pid, {:set_attributes, attrs})
        Repatch.real(:otel_span, :set_attributes, [ctx, attrs])
      end)

      # What a sampler that drops the trace leaves current: a span context that records nothing.
      :otel_tracer.set_current_span(:otel_tracer.from_remote_span(1, 1, 0))

      {result, memory_calls} =
        count_process_memory_calls(fn ->
          OpenTelemetry.add_process_memory_attributes(:start)
        end)

      assert result == false
      assert memory_calls == 0
      refute_received {:set_attributes, _}
    end
  end

  describe "stop_and_save_intervals/1" do
    setup do
      test_pid = self()

      Repatch.patch(:otel_span, :set_attributes, fn ctx, attrs ->
        send(test_pid, {:set_attributes, Map.new(attrs)})
        Repatch.real(:otel_span, :set_attributes, [ctx, attrs])
      end)

      :ok
    end

    test "records the intervals and their total on the current span" do
      OpenTelemetry.with_span("intervals_test", %{}, @stack_id, fn ->
        OpenTelemetry.start_interval(:first)
        OpenTelemetry.start_interval(:second)
        OpenTelemetry.stop_and_save_intervals(total_attribute: :total)
      end)

      assert_received {:set_attributes, %{first: _, second: _, total: _}}
    end

    test "only wipes the timer under a span that is not recording" do
      :otel_tracer.set_current_span(:otel_tracer.from_remote_span(1, 1, 0))
      OpenTelemetry.start_interval(:first)
      timer = Process.get(:electric_otel_interval_timer)
      assert OpenTelemetry.stop_and_save_intervals(total_attribute: :total) == false

      refute_received {:set_attributes, _}
      assert timer
      refute Process.get(:electric_otel_interval_timer)
    end
  end

  describe "recording_span?/0 and unobserved span fast path" do
    test "recording_span?/0 reflects active recording span state" do
      refute OpenTelemetry.recording_span?()

      OpenTelemetry.with_span("recording_test", %{}, @stack_id, fn ->
        assert OpenTelemetry.recording_span?()
      end)

      :otel_tracer.set_current_span(:otel_tracer.from_remote_span(1, 1, 0))
      refute OpenTelemetry.recording_span?()

      OpenTelemetry.with_span("non_recording_child", %{}, @stack_id, fn ->
        refute OpenTelemetry.recording_span?()
      end)
    end

    test "skips telemetry span setup when OTel span is excluded and no handlers are attached" do
      test_pid = self()
      Repatch.patch(Sampler, :include_span?, fn _ -> false end)

      Repatch.patch(OpenTelemetry, :get_stack_span_attrs, fn stack_id ->
        send(test_pid, {:fetched_stack_attrs, stack_id})
        %{}
      end)

      assert :fast_result =
               OpenTelemetry.with_span("unobserved_fast_span", [k: "v"], @stack_id, fn ->
                 :fast_result
               end)

      refute_received {:fetched_stack_attrs, _}
    end

    test "still runs :telemetry.span when a handler is attached to :stop" do
      pid = self()
      handler_id = {:stop_handler, make_ref()}

      :telemetry.attach(
        handler_id,
        [:electric, :observed_stop_span, :stop],
        fn _, _, _, _ -> send(pid, :span_stopped) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      Repatch.patch(Sampler, :include_span?, fn _ -> false end)

      assert :ok =
               OpenTelemetry.with_span("observed_stop_span", %{}, @stack_id, fn ->
                 :ok
               end)

      assert_receive :span_stopped
    end

    test "still runs :telemetry.span when a handler is attached to :exception" do
      pid = self()
      handler_id = {:exception_handler, make_ref()}

      :telemetry.attach(
        handler_id,
        [:electric, :filter, :filter_using_indexes, :exception],
        fn _, _, _, _ -> send(pid, :span_exception) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      Repatch.patch(Sampler, :include_span?, fn _ -> false end)

      assert_raise RuntimeError, "boom", fn ->
        OpenTelemetry.with_span("filter.filter_using_indexes", %{}, @stack_id, fn ->
          raise "boom"
        end)
      end

      assert_receive :span_exception
    end
  end

  defp count_process_memory_calls(fun) do
    Code.ensure_loaded!(OpenTelemetry)
    target = self()

    tracer =
      spawn_link(fn ->
        trace_collector(target, 0)
      end)

    :erlang.trace(target, true, [:call, {:tracer, tracer}])

    assert :erlang.trace_pattern({OpenTelemetry, :process_memory_attributes, 1}, true, [:local]) ==
             1

    try do
      result = fun.()
      send(tracer, {:stop, self()})

      receive do
        {:trace_count, ^tracer, count} -> {result, count}
      end
    after
      :erlang.trace_pattern({OpenTelemetry, :process_memory_attributes, 1}, false, [:local])
      :erlang.trace(target, false, [:call])
    end
  end

  defp trace_collector(target, count) do
    receive do
      {:trace, ^target, :call, {OpenTelemetry, :process_memory_attributes, _}} ->
        trace_collector(target, count + 1)

      {:stop, caller} ->
        ref = :erlang.trace_delivered(target)
        drain_until_delivered(target, caller, ref, count)
    end
  end

  defp drain_until_delivered(target, caller, ref, count) do
    receive do
      {:trace, ^target, :call, {OpenTelemetry, :process_memory_attributes, _}} ->
        drain_until_delivered(target, caller, ref, count + 1)

      {:trace_delivered, ^target, ^ref} ->
        send(caller, {:trace_count, self(), count})
    end
  end
end
