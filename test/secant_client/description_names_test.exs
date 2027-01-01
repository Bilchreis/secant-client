defmodule SecantClient.DescriptionNamesTest do
  @moduledoc """
  The names in a description become atoms: a node can add a limited number.
  """
  use SecantClient.NodeCase, async: false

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
