defmodule SecantClient.SupervisorTest do
  @moduledoc """
  A process of the tree dying must not lose the nodes: what depends on it is
  restarted with it, and the nodes are started again.
  """
  alias SecantClient.{NodeServices, NodeSupervisor}
  use ExUnit.Case, async: false
  import Mox

  setup :set_mox_global

  @moduletag :capture_log

  setup do
    # no node answers: the state machines stay in their reconnect loop
    stub(MockTcpConnection, :connected?, fn _id -> false end)
    stub(MockTcpConnection, :send_message, fn _id, _msg -> :ok end)
    stub(MockTcpConnection, :disconnect, fn _id -> :ok end)

    port = rem(:erlang.unique_integer([:positive, :monotonic]), 50_000) + 10_000
    node_id = {~c"localhost", port}
    {:ok, _pid} = NodeSupervisor.start_child(%{host: ~c"localhost", port: port})
    on_exit(fn -> NodeServices.stop(node_id) end)

    {:ok, node_id: node_id, statem: eventually(fn -> statem(node_id) end)}
  end

  defp statem(node_id) do
    case Registry.lookup(SecantClient.Registry.NodeStatem, node_id) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  defp pid(name), do: Process.whereis(name)

  defp eventually(fun, tries \\ 300) do
    case fun.() do
      result when result not in [nil, false] ->
        result

      _ ->
        if tries == 0, do: flunk("condition not met in time")
        Process.sleep(20)
        eventually(fun, tries - 1)
    end
  end

  # the node runs again, as a new process
  defp restored(node_id, old) do
    eventually(fn ->
      new = statem(node_id)
      new != nil and new != old and Process.alive?(new)
    end)
  end

  # Three restarts in this file, and no more: a fourth within five seconds
  # would end the supervisor that the whole test run shares.

  # Killed, not stopped: the nodes' processes are left behind for a moment,
  # still registered, while their replacements are started.
  test "a restarted NodeSupervisor starts its nodes again, except stopped ones", ctx do
    top = pid(SecantClient.Supervisor)
    stopped = {~c"localhost", elem(ctx.node_id, 1) + 50_000}
    {:ok, _pid} = NodeSupervisor.start_child(%{host: ~c"localhost", port: elem(stopped, 1)})
    eventually(fn -> statem(stopped) end)
    assert :ok = NodeServices.stop(stopped)

    Process.exit(pid(NodeSupervisor), :kill)

    assert restored(ctx.node_id, ctx.statem)
    assert statem(stopped) == nil
    assert pid(SecantClient.Supervisor) == top
  end

  for name <- [
        SecantClient.Registry.TcpConnection,
        Module.concat(:secant_client_pubsub, "Supervisor")
      ] do
    test "#{inspect(name)} stopping restarts what depends on it, nodes included", ctx do
      top = pid(SecantClient.Supervisor)
      node_supervisor = pid(NodeSupervisor)

      # the way a supervisor ends when its children crash too often
      Supervisor.stop(unquote(name), :shutdown)

      assert restored(ctx.node_id, ctx.statem)
      assert pid(NodeSupervisor) != node_supervisor
      assert pid(SecantClient.Supervisor) == top
      assert Phoenix.PubSub.subscribe(:secant_client_pubsub, "new_node") == :ok
    end
  end

  # Only the list of children is looked at: discovery would scan the network.
  describe "discovery" do
    setup do
      Application.put_env(:secant_client, :start_node_discover, true)
      on_exit(fn -> Application.put_env(:secant_client, :start_node_discover, false) end)
    end

    defp children(opts) do
      {:ok, {_flags, children}} = SecantClient.Supervisor.init(opts)
      Enum.map(children, & &1.id)
    end

    test "is started by default" do
      assert List.last(children([])) == SecantClient.NodeDiscover
    end

    test "is not started with discover: false" do
      assert SecantClient.NodeDiscover not in children(discover: false)
      assert children(discover: false) == children([]) -- [SecantClient.NodeDiscover]
    end

    test "is not started if the config says so" do
      Application.put_env(:secant_client, :start_node_discover, false)
      assert SecantClient.NodeDiscover not in children([])
      assert SecantClient.NodeDiscover not in children(discover: true)
    end
  end
end
