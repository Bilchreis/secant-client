defmodule SecantClient.HandshakeTest do
  @moduledoc """
  A handshake that fails is repeated on the open connection. The pauses in the
  test config are 50 ms, doubling up to 400 ms.
  """
  use SecantClient.NodeCase, async: false

  import ExUnit.CaptureLog

  @uuid "11111111-2222-4333-8444-555555555555"
  @error ~s(error_describe . ["InternalError", "still starting", {}])
  @kept %{class: "InternalError", text: "still starting"}

  defp start_with_session(ctx) do
    {:ok, _} = start_node(ctx.node_id, %{session: session(@uuid, description("first"))})
  end

  # Waits for the next `request` and returns the number of its connection.
  defp await_request(request) do
    assert_receive {:request, connection, ^request, _time}, 3_000
    connection
  end

  defp request_times(connection, count) do
    for _ <- 1..count do
      assert_receive {:request, ^connection, "*IDN?", time}, 3_000
      time
    end
  end

  defp pauses(times), do: Enum.zip_with(times, tl(times), &(&2 - &1))

  test "an error on describe, then a success on the same connection", ctx do
    FakeNode.answer(ctx.node, "describe", @error)
    start_with_session(ctx)

    failed = await_state(ctx.topic, :could_not_initialize)
    assert failed.handshake_error == @kept
    assert failed.uuid == @uuid
    for _ <- 1..3, do: assert(await_request("describe") == 1)
    assert %{state: :could_not_initialize, handshake_error: @kept} = current_state(ctx.node_id)

    FakeNode.answer(ctx.node, "describe", "describing . " <> description("first"))

    # nothing is published until the handshake succeeds
    topic = ctx.topic
    assert_receive {:state_change, ^topic, published}, 3_000
    assert %{state: :initialized, uuid: @uuid, handshake_error: nil} = published
    assert await_request("activate") == 1
  end

  for request <- ["*IDN?", "describe"] do
    test "no answer to #{request}, then a success on the same connection", ctx do
      FakeNode.answer(ctx.node, unquote(request), nil)
      start_with_session(ctx)

      failed = await_state(ctx.topic, :could_not_initialize)
      assert failed.handshake_error == nil
      assert failed.uuid == @uuid

      FakeNode.answer(ctx.node, "*IDN?", "ISSE,SECoP,,v1.0")
      FakeNode.describe(ctx.node, description("first"))

      topic = ctx.topic
      assert_receive {:state_change, ^topic, published}, 3_000
      assert %{state: :initialized, uuid: @uuid} = published
      assert await_request("activate") == 1
    end
  end

  test "a changed description after an error starts a new session", ctx do
    FakeNode.answer(ctx.node, "describe", @error)
    start_with_session(ctx)
    await_state(ctx.topic, :could_not_initialize)

    FakeNode.describe(ctx.node, description("second"))
    assert await_state(ctx.topic, :initialized).uuid != @uuid
  end

  test "the pauses grow, and start over with a new connection and after a success", ctx do
    FakeNode.answer(ctx.node, "describe", @error)
    start_with_session(ctx)

    assert [first, second, third, fourth, fifth] = pauses(request_times(1, 6))
    assert first >= 50 and first < 400
    assert second >= 100
    assert third >= 200
    assert fourth >= 400
    assert fifth >= 400

    FakeNode.close_connection(ctx.node)
    assert [pause] = pauses(request_times(2, 2))
    assert pause >= 50 and pause < 400
    request_times(2, 1)

    FakeNode.describe(ctx.node, description("first"))
    await_state(ctx.topic, :initialized)
    assert current_state(ctx.node_id).handshake_delay == 50
  end

  test "only a new error is logged as a warning and published", ctx do
    FakeNode.answer(ctx.node, "describe", @error)

    log =
      capture_log([level: :warning], fn ->
        start_with_session(ctx)
        for _ <- 1..4, do: await_request("describe")
        assert await_state(ctx.topic, :could_not_initialize).handshake_error == @kept

        FakeNode.answer(ctx.node, "describe", ~s(error_describe  ["IsError", "broken", {}]))

        # the next published state is that of the new error
        error = %{class: "IsError", text: "broken"}
        assert await_state(ctx.topic, :could_not_initialize).handshake_error == error
      end)

    assert [_, _] =
             Regex.scan(~r/#{ctx.topic} failed.*still starting|#{ctx.topic} failed.*broken/, log)
  end

  test "an error that comes late is kept, and the handshake repeated as planned", ctx do
    FakeNode.answer(ctx.node, "describe", nil)
    start_with_session(ctx)
    assert await_state(ctx.topic, :could_not_initialize).handshake_error == nil

    FakeNode.say(ctx.node, @error)
    assert await_state(ctx.topic, :could_not_initialize).handshake_error == @kept
  end

  test "a second answer to *IDN? does not repeat a handshake that failed on describe", ctx do
    FakeNode.answer(ctx.node, "*IDN?", "ISSE,SECoP,,v1.0\nISSE,SECoP,,v1.0")
    FakeNode.answer(ctx.node, "describe", @error)
    start_with_session(ctx)

    assert [first, second] = pauses(request_times(1, 3))
    assert first >= 50
    assert second >= 100
  end

  # The next failure is followed by a pause that no test waits for, so a
  # handshake after it was repeated at once.
  defp pause_long_after_next_failure(ctx) do
    :sys.replace_state(statem(ctx.node_id), fn {name, state} ->
      {name, %{state | handshake_delay: 60_000}}
    end)
  end

  test "an answer that comes late repeats the handshake at once", ctx do
    FakeNode.answer(ctx.node, "describe", nil)
    start_with_session(ctx)
    await_state(ctx.topic, :could_not_initialize)
    pause_long_after_next_failure(ctx)
    for _ <- 1..2, do: await_request("describe")
    # answers when the second attempt has failed as well
    assert current_state(ctx.node_id).state == :could_not_initialize

    FakeNode.describe(ctx.node, description("first"))
    FakeNode.say(ctx.node, "describing . " <> description("first"))
    assert await_state(ctx.topic, :initialized).uuid == @uuid
  end

  test "a node that sends an error and a description is not asked again at once", ctx do
    both = @error <> "\ndescribing . " <> description("first")
    FakeNode.answer(ctx.node, "describe", both)
    start_with_session(ctx)

    assert [first, second] = pauses(request_times(1, 3))
    assert first >= 50
    assert second >= 100
  end

  test "an answer to an earlier describe does not end a later handshake", ctx do
    FakeNode.answer(ctx.node, "describe", nil)
    start_with_session(ctx)
    await_request("*IDN?")
    await_request("describe")
    FakeNode.answer(ctx.node, "*IDN?", nil)
    await_state(ctx.topic, :could_not_initialize)
    await_request("*IDN?")
    # while the second attempt waits for the *IDN? answer
    FakeNode.say(ctx.node, @error)
    FakeNode.describe(ctx.node, description("first"))
    FakeNode.say(ctx.node, "ISSE,SECoP,,v1.0")

    topic = ctx.topic
    assert_receive {:state_change, ^topic, published}, 3_000
    assert %{state: :initialized, uuid: @uuid} = published
  end

  test "a connection lost during the handshake is no missing answer", ctx do
    FakeNode.answer(ctx.node, "describe", @error)
    start_with_session(ctx)
    assert await_state(ctx.topic, :could_not_initialize).handshake_error == @kept
    await_request("describe")

    FakeNode.answer(ctx.node, "describe", nil)
    flush_requests()
    await_request("describe")
    FakeNode.close_connection(ctx.node)

    # known at once, and the error stays the last one
    topic = ctx.topic
    assert_receive {:state_change, ^topic, published}, 400
    assert %{state: :disconnected, handshake_error: @kept} = published
  end

  test "a node that hangs up is not connected to without a pause", ctx do
    FakeNode.answer(ctx.node, "*IDN?", :close)
    {:ok, _} = start_node(ctx.node_id, %{reconnect_backoff: 100})

    times =
      for connection <- 1..3 do
        assert_receive {:request, ^connection, "*IDN?", time}, 3_000
        time
      end

    assert Enum.all?(pauses(times), &(&1 >= 100))
  end

  test "an error that is still the same is no news when it comes late", ctx do
    FakeNode.answer(ctx.node, "describe", nil)

    log =
      capture_log([level: :warning], fn ->
        start_with_session(ctx)
        await_state(ctx.topic, :could_not_initialize)
        pause_long_after_next_failure(ctx)
        for _ <- 1..2, do: await_request("describe")
        current_state(ctx.node_id)
        FakeNode.say(ctx.node, Enum.join([@error, @error, @error], "\n"))
        assert await_state(ctx.topic, :could_not_initialize).handshake_error == @kept
        current_state(ctx.node_id)
      end)

    assert [_] = Regex.scan(~r/#{ctx.topic} failed.*still starting/, log)
  end

  defp flush_requests do
    receive do
      {:request, _, _, _} -> flush_requests()
    after
      0 -> :ok
    end
  end
end
