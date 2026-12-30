defmodule Scriba.Test.Faults do
  @moduledoc """
  Makes chosen events fail the first time a projection handles them.

  `arm/1` takes a map of event id to fault. Each fault happens once: when the
  event is delivered again, it is handled normally. That is what a passing
  problem looks like, and it is what makes a lost event distinguishable from
  one that can never be applied.

  A fault is one of:

    * `:transient` — the commit is refused as a dropped connection would be.
    * `:integrity` — the commit violates a constraint.
    * `:structural` — the commit fails for a reason nobody can classify.
    * `:commit_exit` — the process exits inside the commit transaction.
    * `:handler_exit` — the handler exits, as a `GenServer.call/3` that times
      out does.
    * a function of no arguments — called inside the commit transaction.
    * `{:handler, function}` — called inside the handler.

  Events without a fault are inserted as `Scriba.Test.AppliedEvent` rows.
  """

  use Agent

  alias Ecto.Multi
  alias Scriba.Test.AppliedEvent

  defmodule Happened do
    @moduledoc "The event these tests append."
    defstruct [:id]
  end

  def start_link(_opts), do: Agent.start_link(fn -> %{} end, name: __MODULE__)

  @spec arm(%{String.t() => term()}) :: :ok
  def arm(faults), do: Agent.update(__MODULE__, &Map.merge(&1, faults))

  @doc "Faults that have not happened yet."
  @spec remaining() :: map()
  def remaining, do: Agent.get(__MODULE__, & &1)

  def handle(%Happened{id: id}, meta) do
    insert = {:insert, AppliedEvent.Handler.row(%{meta | id: id})}

    __MODULE__
    |> Agent.get_and_update(&Map.pop(&1, id))
    |> fail(insert)
  end

  defp fail(nil, insert), do: insert

  defp fail(:transient, _insert),
    do: failing(%DBConnection.ConnectionError{message: "injected: connection closed"})

  defp fail(:integrity, _insert),
    do: failing(%Ecto.ConstraintError{type: :unique, constraint: "injected", message: "injected"})

  defp fail(:structural, _insert),
    do: failing(%RuntimeError{message: "injected: not classifiable"})

  defp fail(:commit_exit, insert), do: in_commit(insert, fn -> exit(:injected) end)
  defp fail(:handler_exit, _insert), do: exit({:timeout, {GenServer, :call, [:injected]}})

  defp fail({:handler, function}, insert) do
    function.()
    insert
  end

  defp fail(function, insert) when is_function(function, 0), do: in_commit(insert, function)

  defp failing(reason),
    do: {:multi, Multi.run(Multi.new(), make_ref(), fn _, _ -> {:error, reason} end)}

  # The row is part of the same commit, so an event whose fault did not stop
  # the commit is still seen to have been applied.
  defp in_commit({:insert, row}, function) do
    {:multi,
     Multi.new()
     |> Multi.insert({:row, row.event_id}, row)
     |> Multi.run(make_ref(), fn _, _ ->
       function.()
       {:ok, nil}
     end)}
  end
end
