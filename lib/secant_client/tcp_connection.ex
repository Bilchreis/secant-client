defmodule SecantClient.TcpConnection do
  @moduledoc """
  Owns the TCP socket of one SEC node and reconnects when it drops: at once,
  or after `reconnect_backoff` if the connection lasted less than that.

  Received data is split into lines here and each line is handed to
  `SecantClient.Parser` in arrival order. The socket runs in `{:active, :once}`
  mode: it delivers one chunk and pauses until that chunk has been parsed. A
  node that floods the connection therefore cannot grow the mailbox, and a
  request to the node waits for one chunk at most, not for a backlog of them.

  A send blocks only when the node has stopped reading for so long that the
  socket buffers are full. It then fails after `:send_timeout` with
  `{:error, :timeout}`, and the connection is closed and opened again.

  A line without an end would fill the memory. So when more than
  `:max_line_length` bytes have come without a newline, that is logged and the
  connection is closed and opened again after `reconnect_backoff`. This is
  checked after each chunk of data, so a line can be longer by one chunk.

      config :secant_client, max_line_length: 256 * 1024 * 1024

  The default is 128 MiB. The longest lines are the data of an acquisition:
  1,000,000 points in one reply to `_get_data` are about 23 MB.

  The node's `SecantClient.NodeStatem` is told about the connection with
  `:socket_connected` and `:socket_disconnected` messages.
  """

  alias SecantClient.{Parser, TcpConnectionBehaviour}

  require Logger

  @behaviour :gen_statem
  @behaviour TcpConnectionBehaviour

  @initial_state :disconnected
  # Shorter than @call_timeout, so send_message/2 still gets its answer.
  @send_timeout 3_000
  # Shorter than @call_timeout, so a connected?/1 call that waits for a
  # connect attempt still gets its answer.
  @connect_timeout 3_000
  @call_timeout 5_000
  @max_line_length 128 * 1024 * 1024

  ## Public API

  def start_link(opts) do
    :gen_statem.start_link(
      {:via, Registry, {SecantClient.Registry.TcpConnection, {opts[:host], opts[:port]}}},
      __MODULE__,
      opts,
      []
    )
  end

  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      restart: :transient,
      shutdown: 500
    }
  end

  @impl TcpConnectionBehaviour
  def connected?(node_id), do: call(node_id, :connected?) == true

  @impl TcpConnectionBehaviour
  def send_message(node_id, data), do: call(node_id, {:send, data})

  @impl TcpConnectionBehaviour
  def disconnect(node_id), do: call(node_id, :disconnect)

  def stop(node_id), do: call(node_id, :stop)

  defp call(node_id, request) do
    case Registry.lookup(SecantClient.Registry.TcpConnection, node_id) do
      [{pid, _value}] ->
        try do
          :gen_statem.call(pid, request, @call_timeout)
        catch
          :exit, {:timeout, _} -> {:error, :timeout}
          :exit, {reason, _} when reason in [:noproc, :normal, :shutdown] -> {:error, :not_found}
        end

      [] ->
        {:error, :not_found}
    end
  end

  ## Callbacks

  @impl :gen_statem
  def callback_mode, do: :handle_event_function

  @impl :gen_statem
  def init(opts) do
    state = %{
      host: opts[:host],
      port: opts[:port],
      node_id: {opts[:host], opts[:port]},
      socket: nil,
      # Bytes received after the last complete line
      buffer: "",
      # The node's table and topics, resolved once for all lines
      parser: Parser.context({opts[:host], opts[:port]}),
      max_line_length: Application.get_env(:secant_client, :max_line_length, @max_line_length),
      send_timeout: opts[:send_timeout] || @send_timeout,
      reconnect_backoff: opts[:reconnect_backoff] || 500,
      # Failed attempts since the last connection: only the first is logged
      # above debug, a node that is down would log every reconnect_backoff
      connect_failures: 0,
      # When the current connection was made, in monotonic ms
      connected_at: nil
    }

    {:ok, @initial_state, state, {:next_event, :internal, :connect}}
  end

  @impl :gen_statem
  def handle_event(:internal, :connect, :disconnected, state) do
    # nodelay: requests are single short lines, and Nagle's algorithm holds
    # one back until the node has acknowledged the request before it.
    # send_timeout_close: a send that timed out may have written part of a
    # line, so the socket cannot be used any further.
    options = [
      :binary,
      active: :once,
      keepalive: true,
      nodelay: true,
      send_timeout: state.send_timeout,
      send_timeout_close: true
    ]

    case :gen_tcp.connect(state.host, state.port, options, @connect_timeout) do
      {:ok, socket} ->
        # TCP_KEEPIDLE=30s, TCP_KEEPINTVL=10s, TCP_KEEPCNT=3 (Linux: SOL_TCP=6, opts 4/5/6)
        # Dead connection detected within ~60s; setopts returns {:error,_} on non-Linux, safe to ignore
        :inet.setopts(socket, [{:raw, 6, 4, <<30::native-32>>}])
        :inet.setopts(socket, [{:raw, 6, 5, <<10::native-32>>}])
        :inet.setopts(socket, [{:raw, 6, 6, <<3::native-32>>}])

        notify_statem(state.node_id, :socket_connected)
        log_connected(state)

        {:next_state, :connected,
         %{
           state
           | socket: socket,
             buffer: "",
             connect_failures: 0,
             connected_at: System.monotonic_time(:millisecond)
         }}

      {:error, reason} ->
        log_connect_failed(state, reason)

        {:keep_state, %{state | connect_failures: state.connect_failures + 1},
         {{:timeout, :reconnect}, state.reconnect_backoff, nil}}
    end
  end

  def handle_event({:timeout, :reconnect}, nil, :disconnected, _state) do
    {:keep_state_and_data, {:next_event, :internal, :connect}}
  end

  def handle_event({:timeout, :reconnect}, nil, _state_name, _state), do: :keep_state_and_data

  # Lines are parsed here, in the order they arrive, so updates of the same
  # parameter are applied in order. Only messages of the current socket are
  # handled; a closed socket can still have messages in the mailbox.
  def handle_event(:info, {:tcp, socket, data}, :connected, %{socket: socket} = state) do
    state = %{state | buffer: handle_data(state.buffer, data, state.parser)}

    if byte_size(state.buffer) > state.max_line_length,
      do: line_too_long(state),
      else: read_on(state)
  end

  def handle_event(:info, {:tcp_closed, socket}, :connected, %{socket: socket} = state) do
    Logger.warning("Connection to #{state.host}:#{state.port} closed by server")
    close(state)
  end

  def handle_event(:info, {:tcp_error, socket, reason}, :connected, %{socket: socket} = state) do
    Logger.error("TCP error on #{state.host}:#{state.port}: #{inspect(reason)}")
    close(state)
  end

  def handle_event(:info, message, _state_name, _state) do
    Logger.debug("Dropped message of a previous socket: #{inspect(message, limit: 3)}")
    :keep_state_and_data
  end

  def handle_event({:call, from}, {:send, data}, :connected, state) do
    case :gen_tcp.send(state.socket, data) do
      {:error, :timeout} ->
        Logger.error("Send to #{state.host}:#{state.port} timed out, reconnecting")
        {:next_state, :disconnected, state, actions} = close(state)

        {:next_state, :disconnected, state,
         [{:reply, from, {:error, :timeout}} | List.wrap(actions)]}

      result ->
        {:keep_state_and_data, {:reply, from, result}}
    end
  end

  def handle_event({:call, from}, {:send, _data}, :disconnected, _state) do
    {:keep_state_and_data, {:reply, from, {:error, :not_connected}}}
  end

  def handle_event({:call, from}, :connected?, state_name, _state) do
    {:keep_state_and_data, {:reply, from, state_name == :connected}}
  end

  def handle_event({:call, from}, :disconnect, :connected, state) do
    {:next_state, :disconnected, data, actions} = close(state)
    {:next_state, :disconnected, data, [{:reply, from, :ok} | List.wrap(actions)]}
  end

  def handle_event({:call, from}, :disconnect, :disconnected, _state) do
    {:keep_state_and_data, {:reply, from, :ok}}
  end

  def handle_event({:call, from}, :stop, _state_name, state) do
    if state.socket, do: :gen_tcp.close(state.socket)
    notify_statem(state.node_id, :socket_disconnected)
    {:stop_and_reply, :normal, {:reply, from, :ok}}
  end

  defp read_on(state) do
    case :inet.setopts(state.socket, active: :once) do
      :ok ->
        {:keep_state, state}

      {:error, reason} ->
        Logger.error("TCP error on #{state.host}:#{state.port}: #{inspect(reason)}")
        close(state)
    end
  end

  # Never connects again at once: the node may send the same line again.
  defp line_too_long(state) do
    Logger.error(
      "#{state.host}:#{state.port} sent more than #{state.max_line_length} bytes " <>
        "without a newline, reconnecting. It began with " <>
        inspect(binary_part(state.buffer, 0, min(byte_size(state.buffer), 100)))
    )

    {:next_state, :disconnected, state, _reconnect} = close(state)
    {:next_state, :disconnected, state, reconnect_later(state)}
  end

  defp log_connected(%{connect_failures: 0} = state) do
    Logger.info("Connected to #{state.host}:#{state.port}")
  end

  defp log_connected(state) do
    Logger.info(
      "Connected to #{state.host}:#{state.port} after #{state.connect_failures} failed attempt(s)"
    )
  end

  defp log_connect_failed(%{connect_failures: 0} = state, reason) do
    Logger.warning(
      "Failed to connect to #{state.host}:#{state.port}: #{inspect(reason)}, " <>
        "retrying every #{state.reconnect_backoff} ms"
    )
  end

  defp log_connect_failed(state, reason) do
    Logger.debug("Failed to connect to #{state.host}:#{state.port}: #{inspect(reason)}")
  end

  defp close(state) do
    :gen_tcp.close(state.socket)
    notify_statem(state.node_id, :socket_disconnected)

    {:next_state, :disconnected, %{state | socket: nil, buffer: ""}, reconnect(state)}
  end

  # Something that accepts connections and closes them, such as a port forward
  # to a node that is down, would otherwise be connected to without a pause.
  defp reconnect(state) do
    if System.monotonic_time(:millisecond) - state.connected_at < state.reconnect_backoff,
      do: reconnect_later(state),
      else: {:next_event, :internal, :connect}
  end

  defp reconnect_later(state), do: {{:timeout, :reconnect}, state.reconnect_backoff, nil}

  defp notify_statem(node_id, message) do
    Registry.dispatch(SecantClient.Registry.NodeStatem, node_id, fn entries ->
      for {pid, _} <- entries, do: send(pid, message)
    end)
  end

  ## Line framing

  @doc false
  # Appends `data` to `buffer`, parses every complete line and returns the
  # rest. Only `data` is searched for a newline, so a long message arriving in
  # many packets is not rescanned for each one. `node` is the node id or its
  # `Parser.context/1`.
  def handle_data(buffer, data, node) do
    case :binary.split(data, "\n", [:global]) do
      [incomplete] ->
        buffer <> incomplete

      [first | rest] ->
        parse_line(buffer <> first, node)
        {lines, [incomplete]} = Enum.split(rest, -1)
        Enum.each(lines, &parse_line(&1, node))
        incomplete
    end
  end

  defp parse_line("", _node), do: :ok

  # A malformed line must not take down the connection.
  defp parse_line(line, node) do
    Parser.parse(node, line)
  rescue
    error ->
      node_id = Parser.context(node).node_id

      Logger.error(
        "Could not parse message from #{inspect(node_id)}: #{Exception.message(error)} " <>
          "line: #{inspect(line, printable_limit: 200)}"
      )
  end
end
