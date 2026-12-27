defmodule Electric.Connection.ChannelBindingTest do
  # Follows `channel_binding` from the database URL to the login of each kind of connection, which
  # a change of Postgrex's option could break without a trace: Postgrex ignores an unknown one.
  use ExUnit.Case, async: true

  alias Electric.Connection.Manager.ConnectionResolver
  alias Electric.Connection.Manager.Pool
  alias Electric.Postgres.ReplicationClient

  import Support.ComponentSetup, only: [with_stack_id_from_test: 1]

  @moduletag :capture_log

  setup :with_stack_id_from_test

  # Dials as the resolver does, then reports success, so that the resolver returns the options the
  # pools and the replication connection get.
  defmodule Probe do
    def start_link(handler, args, conn_opts) do
      {:error, _} = Postgrex.SimpleConnection.start_link(handler, args, conn_opts)
      {:ok, spawn(fn -> Process.sleep(:infinity) end)}
    end
  end

  test "every connection binds its login to the certificate by default", ctx do
    assert login_mechanisms(ctx, "") == List.duplicate("SCRAM-SHA-256-PLUS", 3)
  end

  test "no connection binds its login with channel_binding=disable", ctx do
    assert login_mechanisms(ctx, "&channel_binding=disable") ==
             List.duplicate("SCRAM-SHA-256", 3)
  end

  defp login_mechanisms(%{stack_id: stack_id}, query) do
    Process.flag(:trap_exit, true)
    port = start_tls_postgres!()

    {:ok, conn_opts} =
      Electric.Config.parse_postgresql_uri(
        "postgresql://user:password@127.0.0.1:#{port}/db?sslmode=require#{query}"
      )

    start_supervised!(
      {ConnectionResolver, stack_id: stack_id, connection_mod: {Probe, :start_link, []}}
    )

    {:ok, conn_opts} = ConnectionResolver.validate(stack_id, conn_opts)
    probe = receive_mechanism()

    {:ok, _pid} =
      Pool.start_link(
        stack_id: stack_id,
        role: :snapshot,
        connection_manager: self(),
        pool_opts: [pool_size: 1],
        conn_opts: conn_opts
      )

    pool = receive_mechanism()

    {:ok, _pid} =
      ReplicationClient.start_link(
        stack_id: stack_id,
        replication_opts: [
          stack_id: stack_id,
          connection_opts: conn_opts,
          connection_manager: self(),
          handle_event: nil,
          publication_name: "publication",
          try_creating_publication?: false,
          slot_name: "slot"
        ]
      )

    [probe, pool, receive_mechanism()]
  end

  defp receive_mechanism do
    assert_receive {:mechanism, mechanism}
    mechanism
  end

  # Offers both SCRAM mechanisms over TLS, as Postgres does, reports the one the client picks and
  # hangs up.
  defp start_tls_postgres! do
    test_pid = self()
    chain = %{root: cert_opts(), intermediates: [], peer: cert_opts()}

    %{server_config: tls_opts} =
      :public_key.pkix_test_data(%{server_chain: chain, client_chain: chain})

    {:ok, listener} =
      :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false, reuseaddr: true])

    start_supervised!({Task, fn -> serve(listener, tls_opts, test_pid) end})
    {:ok, port} = :inet.port(listener)
    port
  end

  defp cert_opts, do: [key: {:namedCurve, :secp256r1}, digest: :sha256]

  defp serve(listener, tls_opts, test_pid) do
    {:ok, socket} = :gen_tcp.accept(listener)
    {:ok, <<8::32, 80_877_103::32>>} = :gen_tcp.recv(socket, 8)
    :ok = :gen_tcp.send(socket, "S")
    {:ok, socket} = :ssl.handshake(socket, tls_opts)

    {:ok, <<size::32>>} = :ssl.recv(socket, 4)
    {:ok, _startup} = :ssl.recv(socket, size - 4)

    mechanisms = "SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0"
    :ok = :ssl.send(socket, [<<?R, byte_size(mechanisms) + 8::32, 10::32>>, mechanisms])

    {:ok, <<?p, size::32>>} = :ssl.recv(socket, 5)
    {:ok, response} = :ssl.recv(socket, size - 4)
    [mechanism, _] = :binary.split(response, "\0")
    send(test_pid, {:mechanism, mechanism})

    :ssl.close(socket)
    serve(listener, tls_opts, test_pid)
  end
end
