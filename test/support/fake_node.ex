defmodule SecantClient.FakeNode do
  @moduledoc """
  A SEC node on a local socket. It sends every request except pings to the
  test as `{:request, connection, line, time}`, with the number of the
  connection it came on, and answers with what `answer/3` sets.
  """
  use GenServer

  @idn "ISSE,SECoP,,v1.0"

  def start_link({owner, description}), do: GenServer.start_link(__MODULE__, {owner, description})

  def node_id(node), do: {~c"localhost", GenServer.call(node, :port)}

  # `reply` is the line to send, nil for no answer, :close to hang up
  def answer(node, request, reply), do: GenServer.call(node, {:answer, request, reply})

  def describe(node, json), do: answer(node, "describe", "describing . " <> json)

  # Sends a line without a request.
  def say(node, line), do: GenServer.call(node, {:say, line})

  def close_connection(node), do: GenServer.call(node, :close_connection)
  def switch_off(node), do: GenServer.call(node, :off)
  def switch_on(node), do: GenServer.call(node, :on)

  @impl true
  def init({owner, description}) do
    {listen, port} = listen_anywhere()

    answers = %{
      "*IDN?" => @idn,
      "describe" => "describing . " <> description,
      "activate" => "active"
    }

    state = %{
      owner: owner,
      port: port,
      listen: listen,
      socket: nil,
      connection: 0,
      answers: answers
    }

    {:ok, accept(state)}
  end

  @impl true
  def handle_call(:port, _from, state), do: {:reply, state.port, state}

  def handle_call({:answer, request, reply}, _from, state),
    do: {:reply, :ok, put_in(state.answers[request], reply)}

  def handle_call({:say, line}, _from, state),
    do: {:reply, :gen_tcp.send(state.socket, line <> "\n"), state}

  def handle_call(:close_connection, _from, state), do: {:reply, :ok, close(state)}

  def handle_call(:off, _from, state) do
    :gen_tcp.close(state.listen)
    {:reply, :ok, close(state)}
  end

  def handle_call(:on, _from, state) do
    {:ok, listen} = listen(state.port)
    {:reply, :ok, accept(%{state | listen: listen})}
  end

  @impl true
  def handle_info({:accepted, socket}, state) do
    :inet.setopts(socket, active: true)
    {:noreply, %{state | socket: socket, connection: state.connection + 1}}
  end

  def handle_info({:tcp, socket, line}, state) do
    case String.trim_trailing(line, "\n") do
      "ping " <> id ->
        :gen_tcp.send(socket, "pong #{id} [null,{}]\n")

      request ->
        time = System.monotonic_time(:millisecond)
        send(state.owner, {:request, state.connection, request, time})

        case state.answers[request] do
          nil -> :ok
          :close -> :gen_tcp.close(socket)
          reply -> :gen_tcp.send(socket, reply <> "\n")
        end
    end

    {:noreply, state}
  end

  def handle_info({:tcp_closed, _socket}, state), do: {:noreply, state}

  # Not from the range the system takes ports for outgoing connections from: a
  # client could get the port of a node that is off, and connect to itself.
  defp listen_anywhere do
    port = Enum.random(10_000..32_000)

    case listen(port) do
      {:ok, listen} -> {listen, port}
      {:error, :eaddrinuse} -> listen_anywhere()
    end
  end

  defp listen(port),
    do: :gen_tcp.listen(port, [:binary, packet: :line, active: false, reuseaddr: true])

  defp accept(state) do
    server = self()
    spawn_link(fn -> accept(state.listen, server) end)
    state
  end

  defp accept(listen, server) do
    case :gen_tcp.accept(listen) do
      {:ok, socket} ->
        :ok = :gen_tcp.controlling_process(socket, server)
        send(server, {:accepted, socket})
        accept(listen, server)

      {:error, :closed} ->
        :ok
    end
  end

  defp close(%{socket: nil} = state), do: state

  defp close(state) do
    :gen_tcp.close(state.socket)
    %{state | socket: nil}
  end
end
