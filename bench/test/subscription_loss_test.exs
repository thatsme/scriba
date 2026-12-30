defmodule ScribaBench.SubscriptionLossTest do
  @moduledoc """
  Does a projection notice that its subscription process died?

  EventStore runs each subscription in a process of its own. It dies when a
  call to the store's advisory lock times out, which happens while a database
  comes back from an outage. The subscriber is not told. A source that does not
  watch that process waits for events that nobody will send, and the projection
  reports `:running`.

  Here the process is killed under a projection that is up to date. An event
  appended afterwards must be applied, without a restart by hand.
  """

  use ExUnit.Case, async: false

  alias Ecto.Adapters.SQL
  alias ScribaBench.{CommandedApp, Repo, Wait}
  alias ScribaBench.Events.Ticked

  defmodule Row do
    @moduledoc false
    # No unique key on the event: applying one twice leaves two rows.
    use Ecto.Schema

    schema "subscription_loss_rows" do
      field(:n, :integer)
    end
  end

  defmodule Projection do
    @moduledoc false
    use Scriba.Projection,
      name: "subscription-loss",
      source: {Scriba.Source.Commanded, application: ScribaBench.CommandedApp},
      target: {Scriba.Target.Ecto, repo: ScribaBench.Repo},
      parallelism: 2

    def handle(%Ticked{n: n}, _meta), do: {:insert, %Row{n: n}}
  end

  setup do
    reset_event_store()
    SQL.query!(Repo, "TRUNCATE scriba_positions, scriba_dead_letters, scriba_watermarks", [])
    SQL.query!(Repo, "DROP TABLE IF EXISTS subscription_loss_rows", [])

    SQL.query!(
      Repo,
      "CREATE TABLE subscription_loss_rows (id bigserial PRIMARY KEY, n integer)",
      []
    )

    on_exit(fn ->
      for {_, pid, _, _} <- DynamicSupervisor.which_children(Scriba.Projections.Supervisor) do
        DynamicSupervisor.terminate_child(Scriba.Projections.Supervisor, pid)
      end

      SQL.query!(Repo, "DROP TABLE subscription_loss_rows", [])
    end)

    :ok
  end

  test "an event appended after the subscription process died is applied" do
    subscription = "subscription-loss-#{System.unique_integer([:positive])}"
    for n <- 1..100, do: append("loss-#{rem(n, 5)}", n)

    {:ok, _pid} =
      Scriba.start_projection(Projection,
        source:
          {Scriba.Source.Commanded,
           application: CommandedApp,
           subscription_name: subscription,
           start_from: :origin,
           buffer_size: 500}
      )

    assert Wait.until(fn -> map_size(applied()) == 100 end)
    {:ok, before} = Scriba.info(Projection)
    assert before.status == :running

    kill_subscription_process(subscription)
    append("loss-1", 101)

    assert Wait.until(fn -> map_size(applied()) == 101 end),
           "event 101 was not applied; the projection reports " <>
             inspect(elem(Scriba.info(Projection), 1).status)

    assert applied() == Map.new(1..101, &{&1, 1})
  end

  ## Helpers

  defp kill_subscription_process(subscription) do
    registry = Module.concat(ScribaBench.EventStore, EventStore.Subscriptions.Registry)
    [{pid, _}] = Registry.lookup(registry, {"$all", subscription})
    monitor = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^pid, :killed}
  end

  defp reset_event_store do
    config = ScribaBench.EventStore.config()
    {:ok, conn} = Postgrex.start_link(config)
    EventStore.Storage.Initializer.reset!(conn, config)
    GenServer.stop(conn)
  end

  defp append(stream, n) do
    event = %Commanded.EventStore.EventData{
      causation_id: Commanded.UUID.uuid4(),
      correlation_id: Commanded.UUID.uuid4(),
      event_type: "Elixir.ScribaBench.Events.Ticked",
      data: %Ticked{stream: stream, n: n},
      metadata: %{}
    }

    :ok = Commanded.EventStore.append_to_stream(CommandedApp, stream, :any_version, [event])
  end

  defp applied do
    %{rows: rows} =
      SQL.query!(Repo, "SELECT n, count(*) FROM subscription_loss_rows GROUP BY n", [])

    Map.new(rows, fn [n, times] -> {n, times} end)
  end
end
