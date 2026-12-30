defmodule SecantClient.SessionTest do
  @moduledoc "A node continues the session it was started with, or had before a restart."
  use SecantClient.NodeCase, async: false

  import ExUnit.CaptureLog

  @uuid "11111111-2222-4333-8444-555555555555"

  defp stored(node_id) do
    for key <- [:description, :raw_description], into: %{} do
      {:ok, value} = NodeTable.lookup(node_id, key)
      {key, value}
    end
  end

  defp owner(node_id) do
    {_, pid, _, _} =
      node_id
      |> services()
      |> Supervisor.which_children()
      |> Enum.find(&match?({{NodeTable.Owner, _}, _, _, _}, &1))

    pid
  end

  defp wait_until(fun, tries \\ 200) do
    cond do
      fun.() ->
        :ok

      tries == 0 ->
        flunk("condition not met")

      true ->
        Process.sleep(5)
        wait_until(fun, tries - 1)
    end
  end

  # The node runs with a session, and then reports another description.
  defp start_and_change(ctx) do
    {:ok, _} = start_node(ctx.node_id, %{session: session(@uuid, description("first"))})
    assert await_state(ctx.topic, :initialized).uuid == @uuid

    FakeNode.describe(ctx.node, description("second"))
    {:describing, _} = NodeStatem.describe(ctx.node_id)
    %{uuid: uuid} = current_state(ctx.node_id)
    assert uuid != @uuid
    uuid
  end

  describe "a session in the start options" do
    test "is continued if the description is unchanged", ctx do
      {:ok, _} = start_node(ctx.node_id, %{session: session(@uuid, description("first"))})

      state = await_state(ctx.topic, :initialized)
      assert state.uuid == @uuid
      assert state.equipment_id == "eq"
      refute_received {:description_change, _, _}
    end

    for {form, decode} <- [
          {"JSON text", quote(do: & &1)},
          {"decoded with string keys", quote(do: &Jason.decode!/1)},
          {"decoded with atom keys", quote(do: &Jason.decode!(&1, keys: :atoms))}
        ] do
      test "is stored like a received description, given as #{form}", ctx do
        {:ok, _} = start_node(ctx.node_id)
        await_state(ctx.topic, :initialized)
        received = stored(ctx.node_id)
        :ok = NodeServices.stop(ctx.node_id)

        FakeNode.switch_off(ctx.node)
        given = unquote(decode).(description("first"))
        {:ok, _} = start_node(ctx.node_id, %{session: session(@uuid, given)})

        assert stored(ctx.node_id) === received
        state = await_state(ctx.topic, :disconnected)
        assert state.description === received.description
        assert state.raw_description === received.raw_description
      end
    end

    test "ends if the description has changed", ctx do
      {:ok, _} = start_node(ctx.node_id, %{session: session(@uuid, description("other"))})

      state = await_state(ctx.topic, :initialized)
      assert state.uuid != @uuid
      topic = ctx.topic
      assert_received {:description_change, ^topic, %{uuid: uuid}}
      assert uuid == state.uuid
      assert %{uuid: ^uuid} = NodeSupervisor.session(ctx.node_id)
    end

    for {name, session} <- [
          {"no JSON", %{uuid: @uuid, raw_description: "not json"}},
          {"without modules", %{uuid: @uuid, raw_description: "{}"}},
          {"no text and no JSON term", %{uuid: @uuid, raw_description: {1}}},
          {"missing", %{uuid: @uuid}},
          {"without a uuid", %{uuid: nil, raw_description: ~s({"modules": {}})}}
        ] do
      test "is left out if it can't be read: #{name}", ctx do
        FakeNode.switch_off(ctx.node)

        log =
          capture_log(fn ->
            {:ok, _} = start_node(ctx.node_id, %{session: unquote(Macro.escape(session))})
          end)

        assert log =~ "starting without it"
        state = await_state(ctx.topic, :disconnected)
        assert state.uuid != @uuid
        assert state.description == nil
        assert NodeSupervisor.session(ctx.node_id) == nil

        FakeNode.switch_on(ctx.node)
        assert await_state(ctx.topic, :initialized).uuid not in [nil, @uuid]
      end
    end

    test "is kept while the node is off, also if it was connected by hand", ctx do
      FakeNode.switch_off(ctx.node)
      opts = %{manual: true, session: session(@uuid, description("first"))}
      {:ok, _} = start_node(ctx.node_id, opts)

      state = await_state(ctx.topic, :disconnected)
      assert state.uuid == @uuid
      assert state.description.properties.equipment_id == "eq"
      assert %DateTime{} = state.disconnected_at

      FakeNode.switch_on(ctx.node)
      assert %{uuid: @uuid, disconnected_at: nil} = await_state(ctx.topic, :initialized)
    end
  end

  describe "after a description change" do
    test "a restart of the NodeSupervisor continues the latest session", ctx do
      uuid = start_and_change(ctx)
      restart_node_supervisor()
      assert await_state(ctx.topic, :initialized).uuid == uuid
    end

    test "a restart of the table's owner continues the latest session", ctx do
      uuid = start_and_change(ctx)
      kill(owner(ctx.node_id))
      assert await_state(ctx.topic, :initialized).uuid == uuid
    end
  end

  describe "a node connected by hand" do
    setup ctx do
      {:ok, _} = start_node(ctx.node_id, %{manual: true})
      %{uuid: uuid} = await_state(ctx.topic, :initialized)
      {:ok, uuid: uuid}
    end

    test "is not given up if it is off while the NodeSupervisor restarts", ctx do
      FakeNode.switch_off(ctx.node)
      await_state(ctx.topic, :disconnected)
      restart_node_supervisor()

      assert await_state(ctx.topic, :disconnected).uuid == ctx.uuid
      FakeNode.switch_on(ctx.node)
      assert await_state(ctx.topic, :initialized).uuid == ctx.uuid
    end

    test "is not given up if it is off while its state machine restarts", ctx do
      FakeNode.switch_off(ctx.node)
      await_state(ctx.topic, :disconnected)
      kill(statem(ctx.node_id))

      assert await_state(ctx.topic, :disconnected).uuid == ctx.uuid
      FakeNode.switch_on(ctx.node)
      assert await_state(ctx.topic, :initialized).uuid == ctx.uuid
    end
  end

  test "a node connected by hand is given up if it never answered", ctx do
    FakeNode.switch_off(ctx.node)
    {:ok, pid} = start_node(ctx.node_id, %{manual: true})
    ref = Process.monitor(pid)

    topic = ctx.topic
    assert_receive {:new_node, ^topic, :connection_failed}, 1_000
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 2_000
    refute ctx.node_id in NodeSupervisor.remembered()
  end

  describe "what is remembered" do
    test "are the nodes that were started and not stopped", ctx do
      refute ctx.node_id in NodeSupervisor.remembered()
      {:ok, _} = start_node(ctx.node_id)
      assert ctx.node_id in NodeSupervisor.remembered()

      stop_node_supervisor()
      assert ctx.node_id in NodeSupervisor.remembered()
      assert services(ctx.node_id) == nil
      start_node_supervisor()
      NodeSupervisor.restore()
      assert services(ctx.node_id)

      :ok = NodeServices.stop(ctx.node_id)
      refute ctx.node_id in NodeSupervisor.remembered()
    end

    test "does not change when a running node is started again", ctx do
      {:ok, pid} = start_node(ctx.node_id, %{session: session(@uuid, description("first"))})
      row = :ets.lookup(:secant_client_nodes, ctx.node_id)

      again = %{manual: true, session: session("another", description("second"))}
      assert start_node(ctx.node_id, again) == {:error, {:already_started, pid}}
      assert :ets.lookup(:secant_client_nodes, ctx.node_id) == row
    end

    test "is not a node that could not be started", ctx do
      # the name of the node's state machine is taken
      {:ok, _} = Registry.register(SecantClient.Registry.NodeStatem, ctx.node_id, nil)

      assert {:error, _} =
               start_node(ctx.node_id, %{session: session(@uuid, description("first"))})

      refute ctx.node_id in NodeSupervisor.remembered()
    end

    test "is not a node that was started without a NodeSupervisor", ctx do
      stop_node_supervisor()
      assert {:noproc, _} = catch_exit(start_node(ctx.node_id))
      refute ctx.node_id in NodeSupervisor.remembered()
      start_node_supervisor()
      NodeSupervisor.restore()
    end

    test "is not a forgotten node whose description changes", ctx do
      {:ok, _} = start_node(ctx.node_id)
      %{uuid: uuid} = await_state(ctx.topic, :initialized)

      # as in NodeServices.stop/1, just before the processes are stopped
      NodeSupervisor.forget(ctx.node_id)
      FakeNode.describe(ctx.node, description("second"))
      {:describing, _} = NodeStatem.describe(ctx.node_id)

      assert current_state(ctx.node_id).uuid != uuid
      refute ctx.node_id in NodeSupervisor.remembered()
    end

    test "is not a node that is stopped while it is being started", ctx do
      supervisor = Process.whereis(NodeSupervisor)
      :ok = :sys.suspend(supervisor)

      try do
        start = Task.async(fn -> start_node(ctx.node_id) end)
        wait_until(fn -> ctx.node_id in NodeSupervisor.remembered() end)

        # the stop waits for the start, instead of finding nothing to stop
        stop = Task.async(fn -> NodeServices.stop(ctx.node_id) end)
        assert Task.yield(stop, 100) == nil

        :ok = :sys.resume(supervisor)
        assert {:ok, _} = Task.await(start)
        assert :ok = Task.await(stop, 10_000)
      after
        :sys.resume(supervisor)
      end

      refute ctx.node_id in NodeSupervisor.remembered()
      assert services(ctx.node_id) == nil
    end

    test "is not a node that is started and stopped at the same time" do
      # nobody listens on these ports of the loopback interface
      1..40
      |> Task.async_stream(
        fn n ->
          node_id = {~c"127.0.0.1", 1_000 + n}
          start = Task.async(fn -> start_node(node_id) end)
          stop = Task.async(fn -> NodeServices.stop(node_id) end)
          # one after the other: the start never takes the ending node as running
          assert [{:ok, _}, _] = Task.await_many([start, stop], 10_000)

          assert node_id in NodeSupervisor.remembered() == (services(node_id) != nil)
          NodeServices.stop(node_id)
        end,
        timeout: 20_000
      )
      |> Enum.each(fn result -> assert {:ok, _} = result end)
    end
  end

  test "a node can be started again right after it was stopped", ctx do
    for _ <- 1..20 do
      assert {:ok, _} = start_node(ctx.node_id)
      assert :ok = NodeServices.stop(ctx.node_id)
    end
  end

  test "a node started anew is not the one an automatic restart brings back", ctx do
    {:ok, _} = start_node(ctx.node_id, %{session: session(@uuid, description("first"))})
    supervisor = Process.whereis(NodeSupervisor)
    :ok = :sys.suspend(supervisor)

    start =
      try do
        # the restart waits in the supervisor, while the node is stopped and started
        kill(services(ctx.node_id))
        {:error, :not_found} = NodeServices.stop(ctx.node_id)
        start = Task.async(fn -> start_node(ctx.node_id) end)
        wait_until(fn -> ctx.node_id in NodeSupervisor.remembered() end)
        start
      after
        :sys.resume(supervisor)
      end

    assert {:ok, pid} = Task.await(start)
    assert services(ctx.node_id) == pid
    assert ctx.node_id in NodeSupervisor.remembered()
  end

  test "a start that comes too late leaves the session of the running node", ctx do
    FakeNode.switch_off(ctx.node)
    {:ok, _} = start_node(ctx.node_id)
    supervisor = Process.whereis(NodeSupervisor)
    session = session(@uuid, description("first"))
    :ok = :sys.suspend(supervisor)

    start =
      try do
        # the automatic restart waits in the supervisor, before the start
        kill(services(ctx.node_id))
        start = Task.async(fn -> start_node(ctx.node_id, %{session: session}) end)
        wait_until(fn -> NodeSupervisor.session(ctx.node_id) == session end)
        start
      after
        :sys.resume(supervisor)
      end

    assert {:error, {:already_started, _}} = Task.await(start)
    assert current_state(ctx.node_id).uuid == @uuid
    assert NodeSupervisor.session(ctx.node_id) == session
  end

  test "a start that fails leaves no session at a node that had none", ctx do
    FakeNode.switch_off(ctx.node)
    {:ok, _} = start_node(ctx.node_id)
    stop_node_supervisor()

    session = session(@uuid, description("first"))
    assert {:noproc, _} = catch_exit(start_node(ctx.node_id, %{session: session}))
    assert ctx.node_id in NodeSupervisor.remembered()
    assert NodeSupervisor.session(ctx.node_id) == nil

    start_node_supervisor()
    NodeSupervisor.restore()
  end

  test "a start waits for the end of a node that stops itself", ctx do
    {:ok, pid} = start_node(ctx.node_id)
    # as after a failed manual connect, when the state machine has ended
    NodeSupervisor.forget(ctx.node_id)
    start = Task.async(fn -> start_node(ctx.node_id) end)
    assert Task.yield(start, 100) == nil

    :ok = Supervisor.stop(pid)
    assert {:ok, _} = Task.await(start)
    assert ctx.node_id in NodeSupervisor.remembered()
  end

  test "a restarted owner does not use the table of the one before", ctx do
    {:ok, previous} = GenServer.start(NodeTable.Owner, ctx.node_id)
    start_supervised!({NodeTable.Owner, ctx.node_id})
    kill(previous)

    assert {:ok, :inserted} = NodeTable.insert(ctx.node_id, :key, 1)
    assert NodeTable.lookup(ctx.node_id, :key) == {:ok, 1}
  end

  test "a node found by discovery before it was started again keeps its session", ctx do
    # discovery knows the node by its address
    {_, port} = ctx.node_id
    node_id = {~c"127.0.0.1", port}
    on_exit(fn -> NodeServices.stop(node_id) end)
    message = ~s({"SECoP": "node", "port": #{port}})

    {:ok, _} = NodeSupervisor.start_child_from_discovery({127, 0, 0, 1}, 10_767, message)
    %{uuid: uuid} = await_state("127.0.0.1:#{port}", :initialized)

    stop_node_supervisor()
    start_node_supervisor()
    {:ok, _} = NodeSupervisor.start_child_from_discovery({127, 0, 0, 1}, 10_767, message)
    assert await_state("127.0.0.1:#{port}", :initialized).uuid == uuid

    assert {:ok, :node_already_running} =
             NodeSupervisor.start_child_from_discovery({127, 0, 0, 1}, 10_767, message)

    NodeSupervisor.restore()
  end
end
