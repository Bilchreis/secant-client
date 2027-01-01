defmodule SecantClient.NodeStatem do
  @moduledoc """
  The state machine of one SEC node: it waits for the connection, runs the
  handshake (`*IDN?`, `describe`, `activate`) and sends requests to the node.

  Requests (`read/3`, `change/4`, `execute_command/4`, `ping/1`, `describe/1`,
  `activate/1`, `deactivate/1`) do not block the state machine. Each waits in
  the state under a key of its kind and specifier, and the node's answer goes
  to the oldest request with the same key, so an answer never goes to a
  request for another specifier.

  A request that times out keeps its place for `stale_reply_ttl`, so its late
  answer is dropped instead of answering a retry of the same request. SECoP
  replies carry no request id, though, so a lost answer and a late one look
  the same. To keep one lost answer from making every retry time out, a retry
  whose answer may have been dropped this way does not keep its place when it
  times out in turn. A node that always answers later than the timeout can
  therefore still have a late answer taken by the next retry of the same
  request.

  State changes are published on `:secant_client_pubsub`.

  `disconnected_at` in the state is when the connection to the node was lost
  (a UTC `DateTime`). It is kept until the node is initialized again, so
  attempts that connect but fail the handshake do not move it. A
  `:disconnected` node without it was never connected. A node started with a
  session (see `SecantClient.NodeSupervisor.start_child/1`) was connected
  before, but the time is not known: if it is off, it gets the time of its
  start.

  A node that answers `describe` with an error, or `*IDN?` or `describe` not
  at all, is `:could_not_initialize`. The handshake is repeated on the open
  connection until it succeeds, first after 5 s, then after twice as long each
  time, up to 60 s (`:handshake_retry_delay` and `:handshake_retry_max` in the
  compile-time config, in ms). The state does not change meanwhile. `handshake_error` in
  the state is the last error, as `%{class: class, text: text}`. It is `nil` if
  there was no answer, and once the node is initialized.

  During a handshake the process answers nobody until the node has answered or
  time is up. `fetch_state/1` gives the last published state without asking the
  process.
  """

  alias SecantClient.{IDN, NodeServices, NodeSupervisor, NodeTable, TcpConnection}
  require Logger

  @behaviour :gen_statem

  @initial_state :connecting
  @tcp_module Application.compile_env(:secant_client, :tcp_connection_module, TcpConnection)
  @inactivity_timeout Application.compile_env(:secant_client, :inactivity_timeout, 15_000)
  @reconnect_timeout Application.compile_env(:secant_client, :reconnect_timeout, 5_000)
  @call_timeout Application.compile_env(:secant_client, :call_timeout, 5_000)
  @handshake_timeout Application.compile_env(:secant_client, :handshake_timeout, 15_000)
  # Pause before a failed handshake is repeated. It doubles with every failure.
  @handshake_retry_delay Application.compile_env(:secant_client, :handshake_retry_delay, 5_000)
  @handshake_retry_max Application.compile_env(:secant_client, :handshake_retry_max, 60_000)
  # How long a timed-out request still takes its late answer
  @stale_reply_ttl Application.compile_env(:secant_client, :stale_reply_ttl, @call_timeout)

  # Error replies and the request they answer.
  @error_requests %{
    error_change: :change,
    error_read: :read,
    error_do: :do,
    error_ping: :ping,
    error_activate: :activate,
    error_deactivate: :deactivate,
    error_describe: :describe
  }

  # Public
  def start_link(opts) do
    :gen_statem.start_link(
      {:via, Registry, {SecantClient.Registry.NodeStatem, {opts[:host], opts[:port]}}},
      __MODULE__,
      opts,
      []
    )
  end

  def child_spec(opts) do
    %{
      id: {opts[:host], opts[:port]},
      start: {__MODULE__, :start_link, [opts]},
      type: :worker,
      restart: opts[:restart] || :permanent,
      shutdown: 500
    }
  end

  @impl :gen_statem
  def callback_mode, do: :handle_event_function

  @doc """
  The state of a node from its state machine. Waits for it, also during a
  handshake (see `fetch_state/1`).
  """
  def get_state(pid) do
    :gen_statem.call(pid, :get_state)
  end

  # What only the state machine needs
  @private_fields [
    :pending,
    :unsure,
    :last_seen_update_ts,
    :handshake_delay,
    :handshake_failure
  ]

  @doc """
  The last published state of a node, at once. Whoever has received a message
  about a change gets at least that change.

  It is the state `get_state/1` gives, without some internal fields. `:error` if
  no process runs for the node, or if it has not published anything yet. A node
  that is being connected is `:connecting` from the start of its process, except
  with `manual: true`: then it is known only once it is connected.
  """
  @spec fetch_state({charlist(), :inet.port_number()}) :: {:ok, map()} | :error
  def fetch_state(node_id) do
    # the table outlives the process, so the state can be that of an earlier one
    with [{pid, _value}] <- Registry.lookup(SecantClient.Registry.NodeStatem, node_id),
         {:ok, table} <- NodeTable.fetch_table(node_id),
         [{_key, {^pid, state}}] <- :ets.lookup(table, :statem_state),
         true <- Process.alive?(pid) do
      {:ok, state}
    else
      _ -> :error
    end
  rescue
    # the table has just been deleted
    ArgumentError -> :error
  end

  def describe(node_id), do: call(node_id, :describe)

  def activate(node_id), do: call(node_id, :activate)

  def deactivate(node_id), do: call(node_id, :deactivate)

  def change(node_id, module, parameter, value),
    do: call(node_id, {:change, module, parameter, value})

  def read(node_id, module, parameter), do: call(node_id, {:read, module, parameter})

  def ping(node_id), do: call(node_id, :ping)

  def execute_command(node_id, module, command, value \\ "null"),
    do: call(node_id, {:do, module, command, value})

  # The statem answers a request within its request timeout. Wait a little
  # longer, so the caller gets {:error, :timeout} instead of an exit.
  @call_margin 1_000

  defp call(node_id, request) do
    case Registry.lookup(SecantClient.Registry.NodeStatem, node_id) do
      [{pid, _value}] ->
        {_key, _line, timeout} = request_spec(request)

        try do
          :gen_statem.call(pid, request, timeout + @call_margin)
        catch
          # Busy in the handshake, or stopped while the request waited
          :exit, {:timeout, _} -> {:error, :timeout}
          :exit, {_reason, _} -> {:error, :not_found}
        end

      [] ->
        {:error, :not_found}
    end
  end

  # callbacks
  @impl true
  def init(opts) do
    state = %{
      host: opts[:host],
      port: opts[:port],
      node_id: {opts[:host], opts[:port]},
      pubsub_topic: "#{opts[:host]}:#{opts[:port]}",
      equipment_id: nil,
      reconnect_backoff: opts[:reconnect_backoff] || 5000,
      description: nil,
      raw_description: nil,
      # Hash of the description the uuid stands for. See store_identity/1.
      description_hash: nil,
      active: false,
      uuid: generate_uuid(),
      error: false,
      state: :disconnected,
      # When the connection was lost, nil if it was not. See mark_disconnected/1.
      disconnected_at: nil,
      manual: opts[:manual] || false,
      last_seen_update_ts: nil,
      idn: nil,
      # What the node answered to a failed handshake. See the moduledoc.
      handshake_error: nil,
      # Why the last handshake failed: {class, text}, :no_idn or
      # :no_description. Tells whether a failure is new.
      handshake_failure: nil,
      # The pause after the next failure
      handshake_delay: @handshake_retry_delay,
      # Requests waiting for the node's answer: key => [{timer_ref, from}],
      # oldest first. See send_request/4.
      pending: %{},
      # Refs of requests whose answer a stale entry may have taken. They do
      # not go stale when they time out, so one lost answer cannot make
      # every retry of the same request time out.
      unsure: MapSet.new()
    }

    Logger.debug("Starting SEC Node State Machine for: #{opts[:host]}:#{opts[:port]}")

    # After a restart, pick up the identity the previous instance stored, so an
    # unchanged description keeps its uuid. The table is owned by
    # NodeTable.Owner and survives a crash of this process. After a restart of
    # the Owner, it holds the session NodeSupervisor remembers.
    state = restore_identity(state)

    # The first attempt to connect can take seconds. A node that is given up if
    # it fails is not there yet.
    unless state.manual, do: store_state(%{state | state: :connecting})

    # No need to manually start TCP connection - supervisor handles it
    {:ok, @initial_state, state, {:next_event, :internal, :connect}}
  end

  @impl :gen_statem
  def handle_event(:internal, :connect, :connecting, %{node_id: node_id, manual: manual} = state) do
    case @tcp_module.connected?(node_id) do
      true ->
        drop_socket_messages()
        updated_state = mark_connected(state)
        publish_new_node(updated_state, state.pubsub_topic)
        {:next_state, :connected, updated_state, {:next_event, :internal, :handshake}}

      false ->
        if manual do
          Logger.warning(
            "Manual connection failed!! stopping all services for: #{inspect(node_id)}"
          )

          publish_new_node(:connection_failed, state.pubsub_topic)
          NodeServices.stop(node_id)
          {:stop, :normal}
        else
          # A description means the node was connected before this process
          # was restarted.
          updated_state =
            if state.description_hash,
              do: mark_disconnected(state),
              else: %{state | state: :disconnected}

          publish_statechange(updated_state, state.pubsub_topic)

          {:next_state, :disconnected, updated_state,
           {{:timeout, :reconnect}, @reconnect_timeout, nil}}
        end
    end
  end

  def handle_event(:internal, :connect, :disconnected, %{node_id: node_id} = state) do
    case @tcp_module.connected?(node_id) do
      true ->
        drop_socket_messages()
        updated_state = mark_connected(state)
        publish_statechange(updated_state, state.pubsub_topic)
        {:next_state, :connected, updated_state, {:next_event, :internal, :handshake}}

      false ->
        {:keep_state, state, {{:timeout, :reconnect}, @reconnect_timeout, nil}}
    end
  end

  # periodically check if socket is connected
  def handle_event({:timeout, :reconnect}, nil, :disconnected, state) do
    {:keep_state, state, {:next_event, :internal, :connect}}
  end

  # The timer can outlive :disconnected (the socket came back, or a handshake
  # ended in :could_not_initialize). Ignore it in every other state.
  def handle_event({:timeout, :reconnect}, nil, _state_name, _state) do
    {:keep_state_and_data, []}
  end

  def handle_event(:info, :socket_disconnected, :initialized, state) do
    {updated_state, actions} =
      fail_pending(mark_disconnected(state), {:error, :disconnected})

    publish_statechange(updated_state, state.pubsub_topic)
    {:next_state, :disconnected, updated_state, [{:next_event, :internal, :connect} | actions]}
  end

  def handle_event(:info, :socket_disconnected, :connected, state) do
    updated_state = mark_disconnected(state)
    publish_statechange(updated_state, state.pubsub_topic)
    {:next_state, :disconnected, updated_state, {:next_event, :internal, :connect}}
  end

  def handle_event(:info, :socket_connected, :disconnected, state) do
    updated_state = mark_connected(state)
    publish_statechange(updated_state, state.pubsub_topic)
    {:next_state, :connected, updated_state, {:next_event, :internal, :handshake}}
  end

  def handle_event(:info, :socket_connected, :connected, _state) do
    {:keep_state_and_data, []}
  end

  def handle_event(:info, :socket_connected, :initialized, _state) do
    {:keep_state_and_data, []}
  end

  def handle_event({:call, from}, message, :disconnected, state) do
    reply =
      case message do
        :get_state ->
          {:ok, state}

        _ ->
          Logger.warning("Node call while disconnected: #{inspect(message)}")
          {:error, :disconnected}
      end

    {:keep_state_and_data, {:reply, from, reply}}
  end

  def handle_event({:call, from}, message, :connected, state) do
    reply =
      case message do
        :get_state ->
          {:ok, state}

        _ ->
          Logger.warning("Node call before initialization: #{inspect(message)}")
          {:error, :uninitialized}
      end

    {:keep_state_and_data, {:reply, from, reply}}
  end

  def handle_event(
        :internal,
        :handshake,
        state_name,
        %{node_id: node_id} = previous_state
      )
      when state_name in [:connected, :could_not_initialize] do
    case send_idn_message(node_id) do
      {:ok, idn} ->
        state = %{previous_state | idn: idn}
        Logger.debug("IDN handshake with #{state.pubsub_topic} successful: #{idn.version}")

        case send_describe_message(node_id) do
          {:ok, _specifier, parsed_description, raw_description} ->
            case same_description?(state, parsed_description) do
              # Nothing changed, probably just a prior network disconnect
              true ->
                Logger.info(
                  "#{state.pubsub_topic} initialized (SECoP #{idn.version}), description unchanged"
                )

                updated_state =
                  keep_description(
                    mark_initialized(state),
                    parsed_description,
                    raw_description
                  )

                publish_statechange(updated_state, state.pubsub_topic)

                {:next_state, :initialized, updated_state,
                 [
                   {:next_event, :internal, :activate},
                   {{:timeout, :inactivity_check}, @inactivity_timeout, nil}
                 ]}

              # Description changed update uuid, equipment_id and description
              false ->
                Logger.info(
                  "#{state.pubsub_topic} initialized (SECoP #{idn.version}), new description"
                )

                # Values of the previous description, possibly in another unit
                # or type. The activation below brings the current ones.
                NodeTable.clear_reports(node_id)

                updated_state_descr =
                  apply_description_change(
                    mark_initialized(state),
                    parsed_description,
                    raw_description
                  )

                publish_statechange(updated_state_descr, state.pubsub_topic)

                {:next_state, :initialized, updated_state_descr,
                 [
                   {:next_event, :internal, :activate},
                   {{:timeout, :inactivity_check}, @inactivity_timeout, nil}
                 ]}
            end

          {:error, failure} ->
            handshake_failed(previous_state, state, failure)
        end

      {:error, failure} ->
        handshake_failed(previous_state, previous_state, failure)
    end
  end

  def handle_event({:timeout, :handshake}, nil, :could_not_initialize, _state) do
    {:keep_state_and_data, {:next_event, :internal, :handshake}}
  end

  # The timer can outlive the connection it was started on.
  def handle_event({:timeout, :handshake}, nil, _state_name, _state) do
    :keep_state_and_data
  end

  def handle_event(:internal, :activate, :initialized, state) do
    case send_request(state, :activate, :internal) do
      {:ok, state, action} -> {:keep_state, state, action}
      {:error, _reason} -> :keep_state_and_data
    end
  end

  def handle_event({:call, from}, :get_state, state_name, state)
      when state_name in [
             :initialized,
             :connected,
             :disconnected,
             :connecting,
             :could_not_initialize
           ] do
    {:keep_state_and_data, {:reply, from, {:ok, state}}}
  end

  # Requests to the node. The answer arrives later as an info message and is
  # matched to the request by its key (see handle_reply/3), so the statem
  # keeps handling other events while it waits.
  def handle_event({:call, from}, request, :initialized, state) when request != :get_state do
    Logger.debug("#{inspect(request)} sent to #{state.pubsub_topic}")

    case send_request(state, request, from) do
      {:ok, state, action} -> {:keep_state, state, action}
      {:error, reason} -> {:keep_state_and_data, {:reply, from, {:error, reason}}}
    end
  end

  def handle_event({:call, from}, request, :could_not_initialize, _state)
      when request != :get_state do
    Logger.warning("Node call before initialization: #{inspect(request)}")
    {:keep_state_and_data, {:reply, from, {:error, :uninitialized}}}
  end

  # No answer within the request timeout. The entry stays in its place in the
  # queue as :stale for @stale_reply_ttl, so a late answer is taken by it and
  # cannot answer a retry of the same request. A request whose answer a stale
  # entry may already have taken is removed instead, which ends the chain.
  def handle_event({:timeout, {:request, ref}}, key, _state_name, state) do
    case List.keyfind(Map.get(state.pending, key, []), ref, 0) do
      nil ->
        :keep_state_and_data

      {^ref, :stale} ->
        {_from, state} = pop_pending(state, key, ref)
        {:keep_state, state}

      {^ref, from} ->
        if MapSet.member?(state.unsure, ref) do
          {from, state} = pop_pending(state, key, ref)
          {:keep_state, state, timeout_actions(from, key, state)}
        else
          mark_stale(state, key, ref, from)
        end
    end
  end

  def handle_event(
        {:timeout, :inactivity_check},
        nil,
        :initialized,
        %{node_id: node_id, last_seen_update_ts: last_seen} = state
      ) do
    current_ts =
      case NodeTable.lookup(node_id, :last_update_timestamp) do
        {:ok, ts} -> ts
        {:error, _} -> nil
      end

    if current_ts == last_seen do
      Logger.debug("Inactivity check: sending ping to #{inspect(node_id)}")

      case send_request(state, :ping, :inactivity) do
        {:ok, state, action} -> {:keep_state, state, action}
        {:error, _reason} -> {:keep_state_and_data, inactivity_timer()}
      end
    else
      {:keep_state, %{state | last_seen_update_ts: current_ts}, inactivity_timer()}
    end
  end

  def handle_event({:timeout, :inactivity_check}, nil, _state_name, _state) do
    {:keep_state_and_data, []}
  end

  def handle_event(:info, {:active}, :initialized, state) do
    state |> set_active(true) |> handle_reply(:activate, {:active})
  end

  def handle_event(:info, {:inactive}, :initialized, state) do
    state |> set_active(false) |> handle_reply(:deactivate, {:inactive})
  end

  def handle_event(:info, {:pong, id, data}, :initialized, state) do
    handle_reply(state, {:ping, id}, {:pong, id, data})
  end

  def handle_event(
        :info,
        {:describe, _specifier, parsed_description, raw_description},
        :initialized,
        state
      ) do
    state =
      case same_description?(state, parsed_description) do
        # Nothing changed, probably just a network disconnect
        true ->
          Logger.debug("Description of #{state.pubsub_topic} unchanged")
          state

        # Description changed update uuid, equipment_id and description
        false ->
          Logger.info("Description of #{state.pubsub_topic} changed, issuing a new uuid")
          # No activation follows here, so the values still described are kept
          NodeTable.prune(state.node_id, parsed_description)
          apply_description_change(state, parsed_description, raw_description)
      end

    handle_reply(state, :describe, {:describing, parsed_description})
  end

  def handle_event(:info, {:done, module, command, data_report}, :initialized, state) do
    handle_reply(state, {:do, module, command}, {:done, module, command, data_report})
  end

  def handle_event(:info, {:reply, module, parameter, data_report}, :initialized, state) do
    handle_reply(state, {:read, module, parameter}, {:reply, module, parameter, data_report})
  end

  def handle_event(:info, {:changed, module, parameter, data_report}, :initialized, state) do
    handle_reply(
      state,
      {:change, module, parameter},
      {:changed, module, parameter, data_report}
    )
  end

  def handle_event(
        :info,
        {error_code, specifier, error_class, error_text, error_dict},
        :initialized,
        state
      )
      when is_map_key(@error_requests, error_code) do
    request = Map.fetch!(@error_requests, error_code)
    Logger.error("Error on #{request} request #{specifier}: #{inspect(error_text)}")

    handle_reply(
      state,
      error_key(request, specifier),
      {:error, request, specifier, error_class, error_text, error_dict}
    )
  end

  # The socket can also drop before the handshake has finished. Retry the
  # connection instead of staying in :could_not_initialize.
  def handle_event(:info, :socket_disconnected, :could_not_initialize, state) do
    updated_state = mark_disconnected(state)
    publish_statechange(updated_state, state.pubsub_topic)
    {:next_state, :disconnected, updated_state, {:next_event, :internal, :connect}}
  end

  # A fresh connection means the node may answer now.
  def handle_event(:info, :socket_connected, :could_not_initialize, state) do
    Logger.warning("Retrying handshake for #{state.pubsub_topic} on a new connection")

    updated_state = mark_disconnected(state)
    publish_statechange(updated_state, state.pubsub_topic)
    {:next_state, :disconnected, updated_state, {:next_event, :internal, :connect}}
  end

  # So does an answer that arrives after the handshake timed out waiting for
  # it: run it again at once, on the same connection. After any other failure
  # it is one answer too many. Retrying at once would then never end with a
  # node that always sends more than one.
  def handle_event(:info, message, :could_not_initialize, %{handshake_failure: failure} = state)
      when is_tuple(message) and elem(message, 0) in [:identification, :describe] do
    if {elem(message, 0), failure} in [
         identification: :no_idn,
         describe: :no_idn,
         describe: :no_description
       ] do
      Logger.debug("Late #{elem(message, 0)} of #{state.pubsub_topic}, retrying the handshake")
      {:keep_state_and_data, {:next_event, :internal, :handshake}}
    else
      :keep_state_and_data
    end
  end

  # A late error says why the handshake failed. It is repeated as planned, or
  # at once if the answer that was missing arrives after all.
  def handle_event(
        :info,
        {:error_describe, _specifier, error_class, error_text, _error_dict},
        :could_not_initialize,
        state
      ) do
    updated_state = note_handshake_failure(state, state, {error_class, error_text})
    {:keep_state, %{updated_state | handshake_failure: state.handshake_failure}}
  end

  # Already disconnected (or about to check the connection): nothing to do.
  def handle_event(:info, :socket_disconnected, state_name, _state)
      when state_name in [:connecting, :disconnected] do
    :keep_state_and_data
  end

  # Log and drop any other message instead of crashing the state machine
  # (and getting a new uuid on restart).
  def handle_event(:info, message, state_name, _state) do
    Logger.warning("Unexpected message in state #{state_name}: #{inspect(message, limit: 5)}")
    :keep_state_and_data
  end

  # The first loss since the node was last initialized counts.
  defp mark_disconnected(state) do
    %{
      state
      | state: :disconnected,
        disconnected_at: state.disconnected_at || DateTime.utc_now()
    }
  end

  # The pause between handshakes starts over with a new connection.
  defp mark_connected(state),
    do: %{state | state: :connected, handshake_delay: @handshake_retry_delay}

  # For when TcpConnection has just said that it is connected. What it reported
  # before that is still waiting, and would repeat the handshake at once.
  defp drop_socket_messages do
    receive do
      message when message in [:socket_connected, :socket_disconnected] ->
        drop_socket_messages()
    after
      0 -> :ok
    end
  end

  defp mark_initialized(state) do
    %{
      state
      | state: :initialized,
        disconnected_at: nil,
        handshake_error: nil,
        handshake_failure: nil,
        handshake_delay: @handshake_retry_delay
    }
  end

  # The connection was lost, which says nothing about the node's answers.
  # TcpConnection reports when it is back. The timer is for the case that it
  # still takes itself for connected.
  defp handshake_failed(_previous_state, state, :disconnected) do
    updated_state = mark_disconnected(state)
    publish_statechange(updated_state, state.pubsub_topic)
    {:next_state, :disconnected, updated_state, {{:timeout, :reconnect}, @reconnect_timeout, nil}}
  end

  # Repeats the handshake after a pause. `previous_state` is the state before
  # this attempt.
  defp handshake_failed(previous_state, state, failure) do
    state = note_handshake_failure(previous_state, state, failure)
    next_delay = min(state.handshake_delay * 2, @handshake_retry_max)

    {:next_state, :could_not_initialize, %{state | handshake_delay: next_delay},
     {{:timeout, :handshake}, state.handshake_delay, nil}}
  end

  # The same failure as before is no news: it is not published again, and not
  # logged as a warning.
  defp note_handshake_failure(previous_state, state, failure) do
    error = handshake_error(failure)

    known? =
      if error,
        do: error == previous_state.handshake_error,
        else: failure == previous_state.handshake_failure

    Logger.log(
      if(known?, do: :debug, else: :warning),
      "Handshake with #{state.pubsub_topic} failed: #{describe_failure(failure)}. " <>
        "It is repeated until the node answers."
    )

    updated_state = %{
      state
      | state: :could_not_initialize,
        handshake_failure: failure,
        handshake_error: error
    }

    shown = [:state, :idn, :handshake_error]

    if Map.take(updated_state, shown) != Map.take(previous_state, shown),
      do: publish_statechange(updated_state, state.pubsub_topic)

    updated_state
  end

  defp handshake_error({class, text}), do: %{class: class, text: text}
  defp handshake_error(_no_answer), do: nil

  defp describe_failure(:no_idn), do: "no answer to *IDN?"
  defp describe_failure(:no_description), do: "no answer to describe"

  defp describe_failure({class, text}),
    do: "error on describe, #{inspect(class)}: #{inspect(text)}"

  # Store a changed description under a new uuid and announce the change. The
  # caller has dropped the values that don't belong to it: if this process dies
  # after the identity is stored, the next one sees no change any more.
  defp apply_description_change(state, parsed_description, raw_description) do
    updated_state =
      %{state | description: parsed_description, raw_description: raw_description}
      |> Map.merge(identity(generate_uuid(), parsed_description))

    # Before store_identity/1: if this process dies in between, the next one
    # sees the change again and corrects both. The other way round, the ended
    # session would stay remembered.
    NodeSupervisor.remember_session(state.node_id, %{
      uuid: updated_state.uuid,
      raw_description: raw_description
    })

    store_identity(updated_state)
    publish_descriptive_data_change(updated_state, state.pubsub_topic)
    updated_state
  end

  # Whether `description` is the one the uuid stands for. After a restart the
  # state may have only the hash of that description.
  defp same_description?(%{description: nil, description_hash: hash}, description)
       when hash != nil,
       do: hash == description_hash(description)

  defp same_description?(%{description: current}, description), do: current === description

  defp keep_description(state, parsed_description, raw_description),
    do: %{state | description: parsed_description, raw_description: raw_description}

  defp description_hash(description),
    do: :crypto.hash(:sha256, :erlang.term_to_binary(description, [:deterministic]))

  @identity_fields [:uuid, :equipment_id, :description_hash]

  @doc false
  # What is stored of a session next to its description, as store_identity/1
  # does. For NodeTable.Owner, which stores a session it was given.
  def identity(uuid, parsed_description) do
    %{
      uuid: uuid,
      equipment_id: parsed_description[:properties][:equipment_id],
      description_hash: description_hash(parsed_description)
    }
  end

  # The description itself is not stored a second time: the node's table has
  # it already (Parser stores it), and only its hash is needed to tell
  # whether the next description is still the one this uuid stands for.
  defp store_identity(state) do
    NodeTable.insert(state.node_id, :statem_identity, Map.take(state, @identity_fields))
  rescue
    error -> Logger.warning("Could not store node identity: #{inspect(error)}")
  end

  defp restore_identity(state) do
    case NodeTable.lookup(state.node_id, :statem_identity) do
      {:ok, identity} ->
        Logger.info("Restored identity #{identity.uuid} for #{state.pubsub_topic}")
        # The node was described before, so it exists: with manual: true it
        # would be given up if it is off right now.
        %{state | manual: false} |> Map.merge(identity) |> restore_description()

      {:error, _} ->
        state
    end
  end

  # Parser may have stored a description this process has not seen yet, so
  # the stored one is taken only when it is the one the uuid stands for.
  # Otherwise the description stays empty until the handshake. Parser writes
  # :description before :raw_description, so they are read in the opposite
  # order: a raw description newer than the hashed one cannot be taken.
  defp restore_description(state) do
    with {:ok, raw_description} <- NodeTable.lookup(state.node_id, :raw_description),
         {:ok, description} <- NodeTable.lookup(state.node_id, :description),
         true <- description_hash(description) == state.description_hash do
      %{state | description: description, raw_description: raw_description}
    else
      _ -> state
    end
  end

  # Late answers to earlier attempts are dropped before each request. The node
  # answers in order, so what it sent to an earlier describe is here before its
  # answer to the *IDN? of this attempt.
  defp send_idn_message(node_id) do
    drop_answers(:identification)

    with :ok <- send_handshake_message(node_id, ~c"*IDN?\n") do
      receive do
        {:identification, %IDN{} = idn} -> {:ok, idn}
        :socket_disconnected -> {:error, :disconnected}
      after
        @handshake_timeout -> {:error, :no_idn}
      end
    end
  end

  defp send_describe_message(node_id) do
    drop_answers(:describe)
    drop_answers(:error_describe)

    with :ok <- send_handshake_message(node_id, ~c"describe\n") do
      receive do
        {:describe, specifier, parsed_description, raw_description} ->
          Logger.debug("Description received")
          {:ok, specifier, parsed_description, raw_description}

        {:error_describe, _specifier, error_class, error_text, _error_dict} ->
          {:error, {error_class, error_text}}

        :socket_disconnected ->
          {:error, :disconnected}
      after
        @handshake_timeout -> {:error, :no_description}
      end
    end
  end

  defp send_handshake_message(node_id, message) do
    with {:error, _reason} <- @tcp_module.send_message(node_id, message),
         do: {:error, :disconnected}
  end

  defp drop_answers(kind) do
    receive do
      message when is_tuple(message) and elem(message, 0) == kind -> drop_answers(kind)
    after
      0 -> :ok
    end
  end

  # -- Requests to the node ---------------------------------------------------

  # {key, line, timeout} of a request. A reply is matched to the oldest
  # pending request with the same key, so a late reply cannot answer a
  # request for another specifier.
  defp request_spec({:change, module, parameter, value}),
    do:
      {{:change, to_string(module), to_string(parameter)},
       "change #{module}:#{parameter} #{value}\n", @call_timeout}

  defp request_spec({:read, module, parameter}),
    do:
      {{:read, to_string(module), to_string(parameter)}, "read #{module}:#{parameter}\n",
       @call_timeout}

  defp request_spec({:do, module, command, value}),
    do:
      {{:do, to_string(module), to_string(command)}, "do #{module}:#{command} #{value}\n",
       @call_timeout}

  defp request_spec(:ping) do
    id = Integer.to_string(:rand.uniform(100_000))
    {{:ping, id}, "ping #{id}\n", @call_timeout}
  end

  defp request_spec(:activate), do: {:activate, "activate\n", @handshake_timeout}
  defp request_spec(:deactivate), do: {:deactivate, "deactivate\n", @call_timeout}
  defp request_spec(:describe), do: {:describe, "describe\n", @handshake_timeout}

  defp error_key(request, specifier) when request in [:change, :read, :do] do
    case String.split(specifier, ":", parts: 2) do
      [module, accessible] -> {request, module, accessible}
      _ -> {request, specifier}
    end
  end

  defp error_key(:ping, id), do: {:ping, id}
  defp error_key(request, _specifier), do: request

  # Sends a request and records `from` until the matching reply or the
  # request timeout. `from` is a gen_statem caller, :internal (activate after
  # the handshake) or :inactivity (the inactivity ping).
  defp send_request(state, request, from) do
    {key, line, timeout} = request_spec(request)

    case @tcp_module.send_message(state.node_id, to_charlist(line)) do
      :ok ->
        ref = make_ref()
        entry = {ref, from}
        pending = Map.update(state.pending, key, [entry], &(&1 ++ [entry]))
        {:ok, %{state | pending: pending}, {{:timeout, {:request, ref}}, timeout, key}}

      {:error, reason} ->
        Logger.warning("Could not send #{inspect(request)}: #{inspect(reason)}")
        {:error, reason}
    end
  end

  # Answers the oldest pending request with `key`. A reply without one is
  # late (its request timed out) or unsolicited and is dropped.
  defp handle_reply(state, key, reply) do
    case Map.get(state.pending, key, []) do
      [] ->
        Logger.debug("Dropped reply without a pending request: #{inspect(reply, limit: 5)}")
        {:keep_state, state}

      # The answer may be the late one of the stale request, or the answer to
      # a newer request: drop it, and keep the newer ones from going stale.
      [{ref, :stale} | rest] ->
        newer = for {newer_ref, from} <- rest, from != :stale, do: newer_ref

        state = %{
          state
          | pending: put_pending(state.pending, key, rest),
            unsure: MapSet.union(state.unsure, MapSet.new(newer))
        }

        {:keep_state, state,
         [{{:timeout, {:request, ref}}, :cancel} | reply_actions(:stale, reply)]}

      [{ref, from} | rest] ->
        pending = put_pending(state.pending, key, rest)
        state = %{state | pending: pending, unsure: MapSet.delete(state.unsure, ref)}

        {:keep_state, state,
         [{{:timeout, {:request, ref}}, :cancel} | reply_actions(from, reply)]}
    end
  end

  defp reply_actions(:stale, reply) do
    Logger.debug("Dropped late reply to a timed-out request: #{inspect(reply, limit: 5)}")
    []
  end

  defp reply_actions(:internal, _reply), do: []
  defp reply_actions(:inactivity, _reply), do: [inactivity_timer()]
  defp reply_actions(from, reply), do: [{:reply, from, reply}]

  defp timeout_actions(:internal, key, _state) do
    Logger.warning("No answer to #{inspect(key)}")
    []
  end

  defp timeout_actions(:inactivity, _key, state) do
    Logger.warning(
      "Inactivity check timed out for #{inspect(state.node_id)}, forcing TCP disconnect"
    )

    @tcp_module.disconnect(state.node_id)
    [inactivity_timer()]
  end

  defp timeout_actions(from, _key, _state), do: [{:reply, from, {:error, :timeout}}]

  # Keeps the timed-out entry in its place as :stale for @stale_reply_ttl.
  defp mark_stale(state, key, ref, from) do
    pending = Map.update!(state.pending, key, &List.keyreplace(&1, ref, 0, {ref, :stale}))
    state = %{state | pending: pending}

    {:keep_state, state,
     [{{:timeout, {:request, ref}}, @stale_reply_ttl, key} | timeout_actions(from, key, state)]}
  end

  # Removes the entry `ref` and returns who waited for it.
  defp pop_pending(state, key, ref) do
    entries = Map.get(state.pending, key, [])

    case List.keytake(entries, ref, 0) do
      {{^ref, from}, rest} ->
        pending = put_pending(state.pending, key, rest)
        {from, %{state | pending: pending, unsure: MapSet.delete(state.unsure, ref)}}

      nil ->
        {nil, state}
    end
  end

  defp put_pending(pending, key, []), do: Map.delete(pending, key)
  defp put_pending(pending, key, entries), do: Map.put(pending, key, entries)

  # Answers every pending request with `reply` and cancels their timers.
  defp fail_pending(state, reply) do
    actions =
      for {_key, entries} <- state.pending,
          {ref, from} <- entries,
          action <- [{{:timeout, {:request, ref}}, :cancel} | failure_actions(from, reply)],
          do: action

    {%{state | pending: %{}, unsure: MapSet.new()}, actions}
  end

  defp failure_actions(from, _reply) when from in [:internal, :inactivity, :stale], do: []
  defp failure_actions(from, reply), do: [{:reply, from, reply}]

  defp inactivity_timer, do: {{:timeout, :inactivity_check}, @inactivity_timeout, nil}

  defp set_active(%{active: active} = state, active), do: state

  defp set_active(state, active) do
    state = %{state | active: active}
    publish_secop_conn_state(state, state.pubsub_topic)
    state
  end

  # A random (version 4) UUID.
  defp generate_uuid do
    <<a::48, _::4, b::12, _::2, c::62>> = :crypto.strong_rand_bytes(16)
    hex = Base.encode16(<<a::48, 4::4, b::12, 2::2, c::62>>, case: :lower)
    <<p1::binary-8, p2::binary-4, p3::binary-4, p4::binary-4, p5::binary-12>> = hex
    Enum.join([p1, p2, p3, p4, p5], "-")
  end

  # For fetch_state/1. Called before the change is announced. Without a table
  # (its owner is restarting, and this process with it) there is nothing to do.
  defp store_state(state) do
    with {:ok, table} <- NodeTable.fetch_table(state.node_id),
         do:
           NodeTable.insert_into(table, statem_state: {self(), Map.drop(state, @private_fields)})
  rescue
    ArgumentError -> :ok
  end

  defp publish_descriptive_data_change(state, pubsub_topic) do
    store_state(state)
    Logger.debug("publish descriptive data change for #{pubsub_topic}")

    Phoenix.PubSub.broadcast(
      :secant_client_pubsub,
      "descriptive_data_change",
      {:description_change, pubsub_topic, state}
    )
  end

  defp publish_secop_conn_state(%{active: active} = state, pubsub_topic) do
    store_state(state)
    Logger.debug("publish conn state change for #{pubsub_topic} connection is active: #{active}")

    Phoenix.PubSub.broadcast(
      :secant_client_pubsub,
      "secop_conn_state",
      {:conn_state, pubsub_topic, active}
    )
  end

  defp publish_statechange(state, pubsub_topic) do
    store_state(state)
    Logger.debug("publish statechange for #{pubsub_topic} --> #{state.state}")

    Phoenix.PubSub.broadcast(
      :secant_client_pubsub,
      "state_change",
      {:state_change, pubsub_topic, state}
    )
  end

  # `state` is :connection_failed for a manual connection that failed
  defp publish_new_node(state, pubsub_topic) do
    if is_map(state), do: store_state(state)
    Logger.debug("publish new node added at: #{pubsub_topic}")

    Phoenix.PubSub.broadcast(
      :secant_client_pubsub,
      "new_node",
      {:new_node, pubsub_topic, state}
    )
  end
end
