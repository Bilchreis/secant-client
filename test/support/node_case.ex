defmodule SecantClient.NodeCase do
  @moduledoc """
  For tests that run a whole node against a `SecantClient.FakeNode`: the state
  machine gets the real `SecantClient.TcpConnection` behind the mock, and the
  test gets everything the node publishes.
  """
  use ExUnit.CaseTemplate

  import ExUnit.Assertions

  alias SecantClient.{FakeNode, NodeServices, NodeStatem, NodeSupervisor}

  @topics ["state_change", "new_node", "descriptive_data_change"]

  using do
    quote do
      import SecantClient.NodeCase
      alias SecantClient.{FakeNode, NodeServices, NodeStatem, NodeSupervisor, NodeTable}

      @moduletag :capture_log
    end
  end

  setup do
    Mox.set_mox_global()
    Mox.stub_with(MockTcpConnection, SecantClient.TcpConnection)
    for topic <- @topics, do: Phoenix.PubSub.subscribe(:secant_client_pubsub, topic)

    node = start_supervised!({FakeNode, {self(), description("first")}})
    node_id = FakeNode.node_id(node)
    on_exit(fn -> NodeServices.stop(node_id) end)

    {:ok, node: node, node_id: node_id, topic: "localhost:#{elem(node_id, 1)}"}
  end

  # A description as a node sends it, with what could get another form when it
  # is stored and read again: floats, numbers as keys, and more members than
  # fit into a small map.
  def description(text) do
    members =
      Enum.map_join(1..40, ",", fn n ->
        ~s("#{n}":#{n / 4})
      end)

    ~s({"equipment_id": "eq", "description": "#{text} \\u00b0C", "_limits": {#{members}},) <>
      ~s( "_big": 1.0e22, "_int": 1, "_float": 1.0, "_null": null, "modules": {"T": {) <>
      ~s("description": "a module", "accessibles": {) <>
      ~s("value": {"description": "v", "datainfo": {"type": "double", "min": 0.1}},) <>
      ~s("stop": {"description": "s", "datainfo": {"type": "command"}}}}}})
  end

  def start_node(node_id, opts \\ %{}) do
    {host, port} = node_id

    %{host: host, port: port, reconnect_backoff: 20}
    |> Map.merge(opts)
    |> NodeSupervisor.start_child()
  end

  def session(uuid, description), do: %{uuid: uuid, raw_description: description}

  # The next published state that is `state`
  def await_state(topic, state) do
    assert_receive {:state_change, ^topic, %{state: ^state} = published}, 3_000
    published
  end

  def statem(node_id), do: whereis(SecantClient.Registry.NodeStatem, node_id)
  def services(node_id), do: whereis(SecantClient.Registry.NodeServices, node_id)

  defp whereis(registry, node_id) do
    case Registry.lookup(registry, node_id) do
      [{pid, _}] -> if Process.alive?(pid), do: pid
      [] -> nil
    end
  end

  def current_state(node_id) do
    {:ok, state} = NodeStatem.get_state(statem(node_id))
    state
  end

  def kill(pid) do
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, 1_000
  end

  # Stops the NodeSupervisor with its nodes. In this way, not with a crash, as
  # three crashes within five seconds end the tree all tests share.
  def stop_node_supervisor do
    # the other tests need it, also if this one fails
    on_exit(fn -> Supervisor.restart_child(SecantClient.Supervisor, NodeSupervisor) end)
    :ok = Supervisor.terminate_child(SecantClient.Supervisor, NodeSupervisor)
  end

  # As it runs after a crash, but without its nodes
  def start_node_supervisor,
    do: {:ok, _pid} = Supervisor.restart_child(SecantClient.Supervisor, NodeSupervisor)

  def restart_node_supervisor do
    stop_node_supervisor()
    start_node_supervisor()
    NodeSupervisor.restore()
  end
end
