defmodule SecantClient.NodeServices do
  @moduledoc """
  Supervises the processes of one node: its `SecantClient.NodeTable.Owner`,
  `SecantClient.TcpConnection` and `SecantClient.NodeStatem`, `:rest_for_one`.
  """

  alias SecantClient.{NodeStatem, NodeSupervisor, NodeTable, TcpConnection}
  use Supervisor

  def start_link(opts) do
    node_id = {opts[:host], opts[:port]}

    Supervisor.start_link(__MODULE__, opts,
      name: {:via, Registry, {SecantClient.Registry.NodeServices, node_id}}
    )
  end

  @doc false
  # Like start_link/1, but only as long as NodeSupervisor remembers the node
  # with this `ref`. It starts its nodes this way, so one that was stopped in
  # the meantime is not started again, also if it was then started anew.
  def start_remembered(opts, ref) do
    node_id = {opts[:host], opts[:port]}

    Supervisor.start_link(__MODULE__, {:remembered, opts, ref},
      name: {:via, Registry, {SecantClient.Registry.NodeServices, node_id}}
    )
  end

  def stop(node_id), do: NodeSupervisor.stop_child(node_id)

  # Here the node's name is registered already: stop/1 either finds this
  # process, or has forgotten the node before this check.
  @impl true
  def init({:remembered, opts, ref}) do
    if NodeSupervisor.remembered?({opts[:host], opts[:port]}, ref), do: init(opts), else: :ignore
  end

  def init(opts) do
    node_id = {opts[:host], opts[:port]}

    children = [
      # Owns the node's ETS table, so values and identity survive restarts
      # of the processes below
      {NodeTable.Owner, node_id},
      # TCP connection for this specific node; it also parses the lines it receives
      {TcpConnection, opts},
      # Main state machine for this node
      {NodeStatem, opts}
    ]

    # Use :rest_for_one strategy - if NodeStatem crashes,
    # restart it but keep the TCP connection
    # If TCP connection crashes, restart it and NodeStatem
    Supervisor.init(children, strategy: :rest_for_one)
  end

  def child_spec(opts) do
    %{
      id: {opts[:host], opts[:port]},
      start: {__MODULE__, :start_link, [opts]},
      type: :supervisor,
      restart: :transient,
      shutdown: :infinity
    }
  end
end
