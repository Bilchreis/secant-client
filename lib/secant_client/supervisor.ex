defmodule SecantClient.Supervisor do
  @moduledoc """
  The top of the secant_client supervision tree. Start it in the host
  application's supervision tree.

  The children depend on each other in start order: the nodes' processes are
  registered in the registries and publish on the PubSub, and both link the
  processes registered with them. So the strategy is `:rest_for_one`: when one
  of them dies, what was started after it is restarted with it, in order,
  instead of each process failing to start until the one it needs is back.

  The nodes themselves outlast such a restart: `SecantClient.NodeSupervisor`
  remembers what it was asked to start in a table owned by this supervisor,
  and starts those nodes again whenever it was restarted.

  ## Options

    * `:name` - the name of the supervisor, by default this module
    * `:discover` - `false` starts no `SecantClient.NodeDiscover`, for a host
      application that starts it itself. Default `true`. With
      `config :secant_client, start_node_discover: false` it is never started,
      whatever this option says.
  """

  alias SecantClient.{NodeDiscover, NodeSupervisor, NodeTable}
  use Supervisor

  def start_link(opts \\ []) do
    Supervisor.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))
  end

  @impl true
  def init(opts) do
    :ok = NodeTable.init_lookup_table()
    :ok = NodeSupervisor.init_nodes_table()

    base_children = [
      {Phoenix.PubSub, name: :secant_client_pubsub},
      {Registry, keys: :unique, name: SecantClient.Registry.TcpConnection},
      {Registry, keys: :unique, name: SecantClient.Registry.NodeStatem},
      {Registry, keys: :unique, name: SecantClient.Registry.NodeServices},
      {NodeSupervisor, []},
      # After every (re)start of the NodeSupervisor. A finished :transient
      # child is started again when a child before it is restarted.
      %{
        id: :restore_nodes,
        start: {Task, :start_link, [&NodeSupervisor.restore/0]},
        restart: :transient
      }
    ]

    children =
      if Keyword.get(opts, :discover, true) and
           Application.get_env(:secant_client, :start_node_discover, true) do
        base_children ++ [{NodeDiscover, &NodeSupervisor.start_child_from_discovery/3}]
      else
        base_children
      end

    Supervisor.init(children, strategy: :rest_for_one)
  end
end
