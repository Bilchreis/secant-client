defmodule SecantClient.NodeSupervisor do
  @moduledoc """
  Starts and lists the nodes, one `SecantClient.NodeServices` per node.

  The options every node was started with are kept in a table that
  `SecantClient.Supervisor` owns, until the node is stopped with
  `SecantClient.NodeServices.stop/1`. When this supervisor is restarted (it
  crashed, or a registry it depends on did), `restore/0` starts them again:
  a node connected by hand would otherwise be gone for good, a discovered one
  until its next announcement.

  The node's session is kept with them: the uuid and the description it stands
  for. It follows the node, so after a restart a node with an unchanged
  description keeps its uuid. A host application can hand over a session it has
  stored, see `start_child/1`.
  """

  alias SecantClient.{NodeServices, NodeStatem}
  # Automatically defines child_spec/1
  use DynamicSupervisor
  @reconnect_backoff 5000
  @nodes :secant_client_nodes
  # How long restore/0 waits for a node's previous processes to be gone
  @restore_tries 50
  @restore_pause 100
  # How long a start waits for the end of a node that is being stopped
  @ending_timeout 1_000

  def start_link(init_arg) do
    DynamicSupervisor.start_link(__MODULE__, init_arg, name: __MODULE__)
  end

  @impl true
  def init(_init_arg) do
    DynamicSupervisor.init(strategy: :one_for_one)
  end

  @doc """
  Starts a node and remembers it. `opts` is a map:

    * `:host` - the address as a charlist, required
    * `:port` - required
    * `:reconnect_backoff` - ms between two attempts to connect
    * `:manual` - `true` gives the node up if the first attempt to connect
      fails. Default `false`. A node with a known session is never given up.
    * `:session` - the session to continue:
      `%{uuid: uuid, raw_description: description}`, with the description as
      JSON text or decoded. The node has this uuid and description from the
      start, and keeps the uuid if it reports the same description once it is
      connected. If the session can't be read, that is logged and the node
      starts without one.

  If the node is remembered but not running, because it is about to be started
  again, its remembered session is continued and not the given one, which can
  only be older. A node that is running is left as it is.
  """
  def start_child(opts) do
    opts |> Map.put(:restart, :transient) |> start_node()
  end

  @doc false
  # Called by SecantClient.Supervisor, which owns the table. Its rows are
  # {node_id, opts, session, ref}. The session is nil until there is one. The
  # ref is a new one each time a node is added, see NodeServices.
  def init_nodes_table do
    :ets.new(@nodes, [:set, :public, :named_table])
    :ok
  rescue
    ArgumentError ->
      :ok
  end

  @doc """
  The ids `{host, port}` of the nodes that were started and not stopped again.
  After a restart of this supervisor they can be missing among the running
  nodes for a moment. A node whose processes crashed too often stays missing
  until the next such restart, or until it is started or stopped.
  """
  def remembered, do: :ets.select(@nodes, [{{:"$1", :_, :_, :_}, [], [:"$1"]}])

  @doc false
  def remembered?(node_id, ref),
    do: match?([{_node_id, _opts, _session, ^ref}], :ets.lookup(@nodes, node_id))

  @doc false
  # The session the node had last, nil if it has none.
  def session(node_id) do
    case :ets.lookup(@nodes, node_id) do
      [{_node_id, _opts, session, _ref}] -> session
      [] -> nil
    end
  end

  @doc false
  # Does nothing for a node that was forgotten: update_element/3 adds no row.
  def remember_session(node_id, session) do
    :ets.update_element(@nodes, node_id, {3, session})
    :ok
  end

  @doc false
  # The node is stopped on purpose: do not start it again.
  def forget(node_id) do
    :ets.delete(@nodes, node_id)
    :ok
  end

  @doc false
  # See NodeServices.stop/1.
  def stop_child(node_id) do
    locked(node_id, fn ->
      forget(node_id)

      case running(node_id) do
        nil -> {:error, :not_found}
        pid -> stop_services(pid)
      end
    end)
  end

  defp stop_services(pid) do
    Supervisor.stop(pid, :normal)
  catch
    # It ended by itself at the same time: there is no timeout, so this is the
    # only way to fail.
    :exit, _reason -> :ok
  end

  # The node is remembered before it is started, as NodeTable.Owner takes the
  # session from the table.
  defp start_node(opts) do
    {session, opts} = Map.pop(opts, :session)
    node_id = {opts[:host], opts[:port]}

    locked(node_id, fn ->
      pid = running(node_id)

      if pid == nil or ending?(node_id, pid),
        do: start_node(node_id, opts, session),
        else: {:error, {:already_started, pid}}
    end)
  end

  # A node that runs but is not remembered is being stopped: wait for its end.
  # The lock does not cover this if its state machine stops it, as that is the
  # first process to end.
  defp ending?(node_id, pid) do
    if :ets.member(@nodes, node_id) do
      false
    else
      ref = Process.monitor(pid)

      receive do
        {:DOWN, ^ref, :process, ^pid, _reason} -> true
      after
        @ending_timeout ->
          Process.demonitor(ref, [:flush])
          false
      end
    end
  end

  defp start_node(node_id, opts, session) do
    remembered = remember(node_id, opts, session)

    try do
      start_services(node_id, opts)
    catch
      :exit, reason ->
        undo(remembered, node_id, session)
        exit(reason)
    else
      {:ok, _pid} = started ->
        :ets.update_element(@nodes, node_id, {2, opts})
        started

      # An automatic restart was faster, and may have taken the session.
      {:error, {:already_started, _pid}} = running when remembered == :session ->
        running

      not_started ->
        undo(remembered, node_id, session)
        not_started
    end
  end

  # Returns what is new: the node, only its session, or nothing.
  defp remember(node_id, opts, session) do
    cond do
      :ets.insert_new(@nodes, {node_id, opts, session, make_ref()}) -> :node
      session != nil and swap_session(node_id, nil, session) -> :session
      true -> :nothing
    end
  end

  defp undo(:node, node_id, _session), do: forget(node_id)
  defp undo(:session, node_id, session), do: swap_session(node_id, session, nil)
  defp undo(:nothing, _node_id, _session), do: :ok

  # In one step, as an automatic restart does not wait for the lock and the
  # node can change its session at any time.
  defp swap_session(node_id, from, to) do
    row = {:"$1", :"$2", :"$3", :"$4"}
    guards = [{:"=:=", :"$1", {:const, node_id}}, {:"=:=", :"$3", {:const, from}}]
    new_row = {{:"$1", :"$2", {:const, to}, :"$4"}}

    :ets.select_replace(@nodes, [{row, guards, [new_row]}]) == 1
  end

  defp start_services(node_id, opts) do
    [{_node_id, _opts, _session, ref}] = :ets.lookup(@nodes, node_id)

    spec =
      Supervisor.child_spec({NodeServices, opts},
        start: {NodeServices, :start_remembered, [opts, ref]}
      )

    DynamicSupervisor.start_child(__MODULE__, spec)
  end

  # The registry still lists a process for a moment after it has ended.
  defp running(node_id) do
    case Registry.lookup(SecantClient.Registry.NodeServices, node_id) do
      [{pid, _}] -> if Process.alive?(pid), do: pid
      [] -> nil
    end
  end

  # Starting and stopping a node are several steps each. One after the other, a
  # node can't stay remembered that was stopped while it was being started, and
  # one that is started while it is being stopped is not taken as running.
  defp locked(node_id, fun),
    do: :global.trans({{__MODULE__, node_id}, self()}, fun, [node()])

  @doc false
  # Starts every remembered node that is not running. Runs after each
  # (re)start of this supervisor, see SecantClient.Supervisor.
  def restore do
    for node_id <- remembered(), do: restore(node_id, @restore_tries)
    :ok
  end

  # A supervisor that was killed leaves the nodes' processes behind for a
  # moment, still registered: try again until they are gone.
  defp restore(node_id, tries) do
    case locked(node_id, fn -> restore_node(node_id) end) do
      :still_registered when tries > 0 ->
        Process.sleep(@restore_pause)
        restore(node_id, tries - 1)

      _started_or_given_up ->
        :ok
    end
  end

  defp restore_node(node_id) do
    with [{_node_id, opts, _session, _ref}] <- :ets.lookup(@nodes, node_id),
         {:error, {:already_started, pid}} <- start_services(node_id, opts) do
      if DynamicSupervisor.which_children(__MODULE__) |> Enum.any?(&(elem(&1, 1) == pid)),
        do: :ok,
        else: :still_registered
    end
  end

  def get_active_nodes() do
    Registry.select(SecantClient.Registry.NodeStatem, [
      {{:"$1", :"$2", :"$3"}, [], [{{:"$1", :"$2", :"$3"}}]}
    ])
    |> Enum.reduce(%{}, fn {_id, pid, _value}, acc ->
      case NodeStatem.get_state(pid) do
        {:ok, state} ->
          node_id = state.node_id

          Map.put(acc, node_id, state)

        _ ->
          acc
      end
    end)
  end

  @doc """
  The callback for `SecantClient.NodeDiscover`: starts the node that answered a
  scan, unless it is running already.
  """
  def start_child_from_discovery(ip, _port, discovery_message) do
    discover_map = Jason.decode!(discovery_message)

    chl_ip = ip |> Tuple.to_list() |> Enum.join(".") |> String.to_charlist()

    node_port = Map.get(discover_map, "port")

    opts = %{
      host: chl_ip,
      port: node_port,
      reconnect_backoff: @reconnect_backoff
    }

    case Registry.lookup(SecantClient.Registry.NodeStatem, {chl_ip, node_port}) do
      [] -> start_node(opts)
      _ -> {:ok, :node_already_running}
    end
  end
end
