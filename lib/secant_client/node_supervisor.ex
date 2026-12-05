defmodule SecantClient.NodeSupervisor do
  @moduledoc """
  Starts and lists the nodes, one `SecantClient.NodeServices` per node.

  The options every node was started with are kept in a table that
  `SecantClient.Supervisor` owns, until the node is stopped with
  `SecantClient.NodeServices.stop/1`. When this supervisor is restarted (it
  crashed, or a registry it depends on did), `restore/0` starts them again:
  a node connected by hand would otherwise be gone for good, a discovered one
  until its next announcement.
  """

  alias SecantClient.{NodeServices, NodeStatem}
  # Automatically defines child_spec/1
  use DynamicSupervisor
  @reconnect_backoff 5000
  @nodes :secant_client_nodes
  # How long restore/0 waits for a node's previous processes to be gone
  @restore_tries 50
  @restore_pause 100

  def start_link(init_arg) do
    DynamicSupervisor.start_link(__MODULE__, init_arg, name: __MODULE__)
  end

  @impl true
  def init(_init_arg) do
    DynamicSupervisor.init(strategy: :one_for_one)
  end

  def start_child(opts) do
    opts = Map.put(opts, :restart, :transient)

    DynamicSupervisor.start_child(__MODULE__, {NodeServices, opts})
    |> remember(opts)
  end

  @doc false
  # Called by SecantClient.Supervisor, which owns the table.
  def init_nodes_table do
    :ets.new(@nodes, [:set, :public, :named_table])
    :ok
  rescue
    ArgumentError ->
      :ok
  end

  defp remember({:ok, _pid} = result, opts) do
    :ets.insert(@nodes, {{opts[:host], opts[:port]}, opts})
    result
  end

  defp remember(result, _opts), do: result

  @doc false
  # The node was stopped on purpose: do not start it again.
  def forget(node_id) do
    :ets.delete(@nodes, node_id)
    :ok
  end

  @doc false
  # Starts every remembered node that is not running. Runs after each
  # (re)start of this supervisor, see SecantClient.Supervisor.
  def restore do
    for {node_id, opts} <- :ets.tab2list(@nodes), do: restore(node_id, opts, @restore_tries)
    :ok
  end

  # A supervisor that was killed leaves the nodes' processes behind for a
  # moment, still registered: try again until they are gone.
  defp restore(node_id, opts, tries) do
    case DynamicSupervisor.start_child(__MODULE__, {NodeServices, opts}) do
      {:error, {:already_started, pid}} when tries > 0 ->
        if DynamicSupervisor.which_children(__MODULE__) |> Enum.any?(&(elem(&1, 1) == pid)) do
          :ok
        else
          Process.sleep(@restore_pause)
          restore(node_id, opts, tries - 1)
        end

      _started_or_given_up ->
        :ok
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
      [] -> DynamicSupervisor.start_child(__MODULE__, {NodeServices, opts}) |> remember(opts)
      _ -> {:ok, :node_already_running}
    end
  end
end
