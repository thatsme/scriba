defmodule Scriba.Test.Relay do
  @moduledoc """
  A TCP relay between a repo and Postgres that can lose the reply to a commit.

  Once armed with `lose_next_commit_reply/1`, it forwards the next `COMMIT`,
  waits for Postgres to answer it, and then closes the connection instead of
  passing the answer on. Postgres has committed; the client sees a dropped
  connection and cannot tell. The process that armed the relay receives
  `{:commit_reply_lost, relay}`.
  """

  use GenServer

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  @doc "The local port clients connect to."
  @spec port(GenServer.server()) :: :inet.port_number()
  def port(relay), do: GenServer.call(relay, :port)

  @spec lose_next_commit_reply(GenServer.server()) :: :ok
  def lose_next_commit_reply(relay), do: GenServer.call(relay, :arm)

  @impl GenServer
  def init(opts) do
    upstream = {String.to_charlist(Keyword.fetch!(opts, :hostname)), Keyword.fetch!(opts, :port)}

    {:ok, listener} =
      :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true, ip: {127, 0, 0, 1}])

    {:ok, port} = :inet.port(listener)
    relay = self()
    spawn_link(fn -> accept(listener, upstream, relay) end)

    {:ok, %{listener: listener, port: port, armed_by: nil}}
  end

  @impl GenServer
  def handle_call(:port, _from, state), do: {:reply, state.port, state}

  def handle_call(:arm, {caller, _tag}, state), do: {:reply, :ok, %{state | armed_by: caller}}

  # The first commit after arming takes the arming with it.
  def handle_call(:take_armed, _from, state),
    do: {:reply, state.armed_by, %{state | armed_by: nil}}

  defp accept(listener, upstream, relay) do
    {:ok, client} = :gen_tcp.accept(listener)

    connection =
      spawn_link(fn ->
        receive do
          :ready -> connect(client, upstream, relay)
        end
      end)

    :ok = :gen_tcp.controlling_process(client, connection)
    send(connection, :ready)
    accept(listener, upstream, relay)
  end

  defp connect(client, {host, port}, relay) do
    {:ok, server} = :gen_tcp.connect(host, port, [:binary, active: true])
    :ok = :inet.setopts(client, active: true)
    forward(client, server, relay, nil)
  end

  # `lost_for` is the process waiting to hear that a reply was lost, or nil
  # while the connection is an ordinary one.
  defp forward(client, server, relay, lost_for) do
    receive do
      {:tcp, ^client, data} ->
        lost_for =
          lost_for || if(data =~ ~r/commit/i, do: GenServer.call(relay, :take_armed), else: nil)

        :gen_tcp.send(server, data)
        forward(client, server, relay, lost_for)

      {:tcp, ^server, _reply} when lost_for != nil ->
        :gen_tcp.close(client)
        :gen_tcp.close(server)
        send(lost_for, {:commit_reply_lost, relay})

      {:tcp, ^server, data} ->
        :gen_tcp.send(client, data)
        forward(client, server, relay, lost_for)

      {:tcp_closed, _socket} ->
        :gen_tcp.close(client)
        :gen_tcp.close(server)

      {:tcp_error, _socket, _reason} ->
        :gen_tcp.close(client)
        :gen_tcp.close(server)
    end
  end
end
