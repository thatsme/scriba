defmodule ScribaBench.CommitOrderAfterFailureTest do
  @moduledoc """
  Does one failed commit lose events when others are already in flight?

  With `buffer_size: 500` the event store has sent hundreds of events before
  the first is acknowledged. When a batch then fails to commit, the batches
  behind it hold later events of the same streams. If those commit, each
  cursor passes the failed events, and their redelivery is skipped as a
  duplicate: they are in neither the read model nor `scriba_dead_letters`,
  and the projection reports `:running`.

  One commit fails here, once, as a dropped connection would make it. Every
  event must still be applied exactly once.

  The main suite covers the other ways an event can fail, against an
  in-memory store that follows the same delivery rules
  (`test/property_db/commit_order_after_failure_test.exs`). This is the same
  question put to the real one.
  """

  use ExUnit.Case, async: false

  alias Ecto.Adapters.SQL
  alias ScribaBench.{CommandedApp, Repo, Wait}
  alias ScribaBench.Events.Ticked

  @events 3_000
  @streams 20

  defmodule Row do
    @moduledoc false
    # No unique key on the event: applying one twice leaves two rows instead
    # of an error.
    use Ecto.Schema

    schema "commit_order_rows" do
      field(:n, :integer)
    end
  end

  defmodule FailsOnceProjection do
    @moduledoc false
    use Scriba.Projection,
      name: "commit-order",
      source: {Scriba.Source.Commanded, application: ScribaBench.CommandedApp},
      target: {Scriba.Target.Ecto, repo: ScribaBench.Repo},
      parallelism: 2

    def handle(%Ticked{n: n}, _meta) do
      if n == 301 and :counters.get(failures(), 1) == 0 do
        :counters.add(failures(), 1, 1)
        {:multi, Ecto.Multi.run(Ecto.Multi.new(), :fail, &connection_lost/2)}
      else
        {:insert, %Row{n: n}}
      end
    end

    # A lost connection is noticed after a while, not at once. By then the
    # events behind this batch have been handled and are waiting to commit.
    defp connection_lost(_repo, _changes) do
      Process.sleep(200)
      {:error, %DBConnection.ConnectionError{message: "injected: connection closed"}}
    end

    # A counter rather than a process: a call per event would slow the
    # handlers enough to change which batches are in flight at the failure.
    def failures, do: :persistent_term.get(__MODULE__)
    def reset_failures, do: :persistent_term.put(__MODULE__, :counters.new(1, []))
  end

  setup do
    reset_event_store()
    SQL.query!(Repo, "TRUNCATE scriba_positions, scriba_dead_letters, scriba_watermarks", [])
    SQL.query!(Repo, "DROP TABLE IF EXISTS commit_order_rows", [])
    SQL.query!(Repo, "CREATE TABLE commit_order_rows (id bigserial PRIMARY KEY, n integer)", [])

    on_exit(fn ->
      for {_, pid, _, _} <- DynamicSupervisor.which_children(Scriba.Projections.Supervisor) do
        DynamicSupervisor.terminate_child(Scriba.Projections.Supervisor, pid)
      end

      SQL.query!(Repo, "DROP TABLE commit_order_rows", [])
    end)

    %{store: start_supervised!({Postgrex, ScribaBench.EventStore.config()})}
  end

  test "one failed commit with 500 events in flight loses nothing", %{store: store} do
    FailsOnceProjection.reset_failures()

    # Interleaved, so that every batch holds events of every stream.
    for n <- 1..@events, do: append("order-#{rem(n, @streams)}", n)

    subscription = "commit-order-#{System.unique_integer([:positive])}"

    {:ok, _pid} =
      Scriba.start_projection(FailsOnceProjection,
        source:
          {Scriba.Source.Commanded,
           application: CommandedApp,
           subscription_name: subscription,
           start_from: :origin,
           buffer_size: 500}
      )

    assert Wait.until(fn -> last_acknowledged(store, subscription) == @events end, 60_000),
           "acknowledged only up to event #{last_acknowledged(store, subscription)} of #{@events}"

    assert :counters.get(FailsOnceProjection.failures(), 1) == 1

    # The store considers every event delivered, so whatever is missing now
    # is not coming back.
    applied = applied()
    lost = Enum.reject(1..@events, &Map.has_key?(applied, &1))
    twice = for {n, times} <- applied, times > 1, do: n

    assert count("scriba_dead_letters") == 0
    assert lost == [], "#{length(lost)} event(s) lost: #{inspect(lost)}"
    assert twice == [], "#{length(twice)} event(s) applied twice: #{inspect(twice)}"
  end

  ## Helpers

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

  # The subscription's checkpoint, read from the event store's own database.
  defp last_acknowledged(store, subscription) do
    query = "SELECT last_seen FROM subscriptions WHERE subscription_name = $1"

    case Postgrex.query!(store, query, [subscription]).rows do
      [[last_seen]] when is_integer(last_seen) -> last_seen
      _ -> 0
    end
  end

  defp applied do
    %{rows: rows} = SQL.query!(Repo, "SELECT n, count(*) FROM commit_order_rows GROUP BY n", [])
    Map.new(rows, fn [n, times] -> {n, times} end)
  end

  defp count(table) do
    %{rows: [[n]]} = SQL.query!(Repo, "SELECT count(*) FROM #{table}", [])
    n
  end
end
