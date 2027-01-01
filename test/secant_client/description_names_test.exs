defmodule SecantClient.DescriptionNamesTest do
  @moduledoc """
  The names in a description become atoms: a node can add a limited number.
  """
  use SecantClient.NodeCase, async: false

  alias SecantClient.Parser

  setup do
    Application.put_env(:secant_client, :max_new_names, 100)
    on_exit(fn -> Application.delete_env(:secant_client, :max_new_names) end)
  end

  # `count` names that no atom exists for
  defp with_names(count, name \\ "unheard_of_#{System.unique_integer([:positive])}") do
    names = Enum.map_join(1..count, ",", &~s("#{name}_#{&1}": {"type": "double"}))
    {name, ~s({"equipment_id": "eq", "_custom": [{#{names}}], "modules": {}})}
  end

  defp atom?(name) do
    is_atom(String.to_existing_atom(name))
  rescue
    ArgumentError -> false
  end

  test "a description with too many new names is refused without an atom", ctx do
    {name, description} = with_names(101)
    FakeNode.describe(ctx.node, description)
    {:ok, _} = start_node(ctx.node_id)

    await_state(ctx.topic, :could_not_initialize)
    refute atom?(name <> "_1")

    # the node is asked again, and works once its description does
    FakeNode.describe(ctx.node, description("first"))
    assert %{description: %{modules: %{T: _}}} = await_state(ctx.topic, :initialized)
  end

  test "names in a value that a duplicate key hides make no atom", ctx do
    {:ok, _} = NodeTable.start(ctx.node_id)
    json = ~s({"modules": {}, "_x": 2, "_x": {"hidden_by_a_duplicate": 1}})
    assert {_, %{modules: %{}, _x: 2}} = Parser.read_description(ctx.node_id, json)
    refute atom?("hidden_by_" <> "a_duplicate")
  end

  test "a name too long for an atom uses up nothing", ctx do
    {:ok, _} = NodeTable.start(ctx.node_id)
    {name, description} = with_names(60)

    # the limit is one of code points: an é can be two
    for long <- [String.duplicate("x", 256), String.duplicate("e\u0301", 128)] do
      long = String.replace(description, name <> "_60", long)

      assert_raise ArgumentError, ~r/longer than 255/, fn ->
        Parser.read_description(ctx.node_id, long)
      end
    end

    refute atom?(name <> "_1")
    assert {_, %{}} = Parser.read_description(ctx.node_id, description)
  end

  test "the names of all descriptions of a node count, each once", ctx do
    {name, description} = with_names(60)
    FakeNode.describe(ctx.node, description)
    {:ok, _} = start_node(ctx.node_id)
    await_state(ctx.topic, :initialized)
    assert atom?(name <> "_60")

    # the same names again
    FakeNode.close_connection(ctx.node)
    await_state(ctx.topic, :disconnected)
    await_state(ctx.topic, :initialized)

    {other, description} = with_names(60)
    FakeNode.describe(ctx.node, description)
    FakeNode.close_connection(ctx.node)
    await_state(ctx.topic, :could_not_initialize)
    refute atom?(other <> "_1")
  end
end
