defmodule SecantClient.FetchStateTest do
  @moduledoc """
  The last state of a node is there without asking its process, which waits up
  to 500 ms (test config) for each answer in a handshake.
  """
  use SecantClient.NodeCase, async: false

  defp await_request(request), do: assert_receive({:request, _, ^request, _}, 3_000)

  # the process waits for the node, and answers nobody
  defp assert_busy(node_id),
    do: assert(catch_exit(:gen_statem.call(statem(node_id), :get_state, 20)))

  test "during the first handshake a node is connected", ctx do
    topic = ctx.topic
    FakeNode.answer(ctx.node, "describe", nil)
    {:ok, _} = start_node(ctx.node_id)
    assert_receive {:new_node, ^topic, %{state: :connected}}, 3_000
    await_request("describe")
    assert_busy(ctx.node_id)

    assert {:ok, %{state: :connected, description: nil} = state} =
             NodeStatem.fetch_state(ctx.node_id)

    assert NodeSupervisor.get_active_nodes()[ctx.node_id] == state
    refute Map.has_key?(state, :pending)
  end

  test "during a later handshake it still has its description", ctx do
    {:ok, _} = start_node(ctx.node_id)
    %{uuid: uuid} = await_state(ctx.topic, :initialized)
    FakeNode.answer(ctx.node, "*IDN?", nil)
    FakeNode.close_connection(ctx.node)
    await_state(ctx.topic, :connected)
    assert_busy(ctx.node_id)

    assert {:ok, %{state: :connected, uuid: ^uuid, equipment_id: "eq"}} =
             NodeStatem.fetch_state(ctx.node_id)
  end

  test "who hears of a change finds it", ctx do
    test = self()

    # reads in the moment the message comes
    listener =
      spawn_link(fn ->
        for topic <- ["state_change", "secop_conn_state", "descriptive_data_change"],
            do: Phoenix.PubSub.subscribe(:secant_client_pubsub, topic)

        send(test, :listening)
        listen(test, ctx.node_id)
      end)

    assert_receive :listening
    {:ok, _} = start_node(ctx.node_id)

    assert_receive {:heard, {:description_change, _, %{uuid: uuid}}, {:ok, %{uuid: uuid}}}, 3_000
    assert_receive {:heard, {:state_change, _, %{state: state}}, {:ok, %{state: state}}}, 3_000
    assert state == :initialized
    assert_receive {:heard, {:conn_state, _, true}, {:ok, %{active: true}}}, 3_000
    Process.unlink(listener)
    Process.exit(listener, :kill)
  end

  defp listen(test, node_id) do
    receive do
      message -> send(test, {:heard, message, NodeStatem.fetch_state(node_id)})
    end

    listen(test, node_id)
  end

  test "nothing is left of a process that has ended, and the next one has its own", ctx do
    {:ok, _} = start_node(ctx.node_id)
    %{uuid: uuid} = await_state(ctx.topic, :initialized)
    FakeNode.answer(ctx.node, "describe", nil)
    pid = statem(ctx.node_id)
    kill(pid)

    case NodeStatem.fetch_state(ctx.node_id) do
      # not started again yet
      :error -> :ok
      {:ok, state} -> assert state.state in [:connecting, :connected]
    end

    await_request("describe")
    await_request("describe")
    assert {:ok, %{state: :connected, uuid: ^uuid}} = NodeStatem.fetch_state(ctx.node_id)

    :ok = NodeServices.stop(ctx.node_id)
    assert NodeStatem.fetch_state(ctx.node_id) == :error
    refute Map.has_key?(NodeSupervisor.get_active_nodes(), ctx.node_id)
  end

  describe "while the first attempt to connect lasts" do
    setup ctx do
      test = self()

      Mox.stub(MockTcpConnection, :connected?, fn _node_id ->
        send(test, {:asked, self()})
        receive do: (:answer -> false)
      end)

      {:ok, ctx}
    end

    test "a node is connecting", ctx do
      {:ok, _} = start_node(ctx.node_id)
      assert_receive {:asked, pid}
      assert {:ok, %{state: :connecting}} = NodeStatem.fetch_state(ctx.node_id)
      send(pid, :answer)
    end

    test "a node connected by hand is not known", ctx do
      topic = ctx.topic
      {:ok, _} = start_node(ctx.node_id, %{manual: true})
      assert_receive {:asked, pid}
      assert NodeStatem.fetch_state(ctx.node_id) == :error
      send(pid, :answer)
      assert_receive {:new_node, ^topic, :connection_failed}, 1_000
    end
  end
end
