defmodule SecantClient.NodeTable.Owner do
  @moduledoc """
  Owns a node's ETS table. It runs as the first child of NodeServices,
  so the table outlives restarts of the TCP connection and the state machine,
  and is deleted when the node is stopped.

  If `SecantClient.NodeSupervisor` remembers a session of the node, its
  description and identity are put into the new table, where
  `SecantClient.NodeStatem` finds them as after a crash of its own.
  """

  alias SecantClient.{NodeStatem, NodeSupervisor, NodeTable, Parser}
  require Logger
  use GenServer

  def start_link(node_id), do: GenServer.start_link(__MODULE__, node_id)

  def child_spec(node_id) do
    %{id: {__MODULE__, node_id}, start: {__MODULE__, :start_link, [node_id]}}
  end

  @impl true
  def init(node_id) do
    # After a crash, the table of the previous owner can still be there. It goes
    # with that process, so it must not be used.
    NodeTable.disown(node_id)
    {:ok, _table} = NodeTable.start(node_id)
    # The remembered session, not the one in the node's start options: that
    # one may have ended since.
    restore_session(node_id, NodeSupervisor.session(node_id))
    {:ok, node_id}
  end

  defp restore_session(_node_id, nil), do: :ok

  defp restore_session(node_id, session) do
    case read_session(node_id, session) do
      {:ok, uuid, parsed_description, raw_description} ->
        Parser.store_description(node_id, parsed_description, raw_description)
        identity = NodeStatem.identity(uuid, parsed_description)
        {:ok, :inserted} = NodeTable.insert(node_id, :statem_identity, identity)

      {:error, reason} ->
        Logger.warning(
          "Could not read the session of #{inspect(node_id)}, starting without it: #{reason}"
        )

        NodeSupervisor.remember_session(node_id, nil)
    end
  end

  # The session comes from outside, so anything can be in it.
  defp read_session(node_id, %{uuid: uuid, raw_description: description})
       when is_binary(uuid) and uuid != "" do
    {parsed_description, raw_description} = Parser.read_description(node_id, description)
    {:ok, uuid, parsed_description, raw_description}
  rescue
    error -> {:error, inspect(error, limit: 5, printable_limit: 200)}
  end

  defp read_session(_node_id, _session), do: {:error, "no uuid or no raw_description"}
end
