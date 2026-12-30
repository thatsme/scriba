defmodule Scriba.PropertyDb.CommitOrderAfterFailureTest do
  @moduledoc """
  An event that fails is not overtaken by later events of its stream.

  A cursor at N says that everything at or below N on that stream is settled:
  committed, skipped or dead-lettered. If event 3 fails while 4 and 5 are
  already in flight, and 4 and 5 commit, the cursor says so of event 3 as
  well. Its redelivery is then skipped as a duplicate, and it is in neither
  the read model nor `scriba_dead_letters`.

  Every test makes one event fail once, with others of the same stream in
  flight behind it, and waits until the event store has nothing left to
  deliver. Each event must then be in the read model exactly once.

  The source is the real `Scriba.Source.Commanded`, on a store that keeps
  `:buffer_size` events in flight — see `Scriba.Test.BufferedEventStore`.
  """

  use ExUnit.Case, async: false
  use ExUnitProperties

  @moduletag :property_db
  @moduletag :capture_log
  @moduletag timeout: 600_000

  alias Scriba.Projection.Coordinator
  alias Scriba.Projection.Supervisor, as: ProjSup
  alias Scriba.Test.BufferedEventStore
  alias Scriba.Test.DirectRepo
  alias Scriba.Test.Faults
  alias Scriba.Test.PropertyDbHelpers, as: H

  defmodule App do
    @moduledoc false
    use Commanded.Application,
      otp_app: :scriba,
      event_store: [adapter: Scriba.Test.BufferedEventStore]
  end

  defmodule LookupRepo do
    @moduledoc false
    # Reads cursors for dedup, so that a failing lookup can be told apart from
    # a failing commit.
    use Ecto.Repo, otp_app: :scriba, adapter: Ecto.Adapters.Postgres
  end

  setup do
    start_supervised!({DirectRepo, DirectRepo.options(pool_size: 4)})
    start_supervised!(Faults)
    start_supervised!(App)

    name = H.unique_name("order")
    on_exit(fn -> H.delete_committed_rows(name) end)

    %{name: name}
  end

  describe "the projection keeps running, and the failed event is replayed" do
    test "after a transient commit failure", %{name: name} do
      fail_third_event(name, :transient)

      assert settled(name) == every_event_once()
      assert dead_letters(name) == 0
    end

    test "after an exit inside the commit", %{name: name} do
      fail_third_event(name, :commit_exit)

      assert settled(name) == every_event_once()
      assert dead_letters(name) == 0
    end

    test "after an exit in the handler", %{name: name} do
      fail_third_event(name, :handler_exit)

      assert settled(name) == every_event_once()
      assert dead_letters(name) == 0
    end

    test "after the cursor lookup before the handler raises", %{name: name} do
      start_supervised!({LookupRepo, DirectRepo.options(pool_size: 2)})
      break_lookup_after_event(name, 1)

      # Event 1 is on another stream, so event 2 is the first of its own and
      # the first to look its cursor up.
      start_projection(name, repo: LookupRepo)
      append(name, "other", 1..1)
      append(name, "s", 2..20)

      assert settled(name) == every_event_once()
      assert dead_letters(name) == 0
    end

    test "after a transient failure next to an integrity failure", %{name: name} do
      # The integrity failure sends the batch through the per-event pass, and
      # the transient one stops that pass part way.
      Faults.arm(%{"#{name}-3" => :integrity, "#{name}-4" => :transient})
      start_projection(name)
      append(name, "s", 1..20)

      assert settled(name) == Map.delete(every_event_once(), 3)
      assert dead_letters(name) == 1
    end
  end

  describe "the projection is started again" do
    test "after a structural failure halted it", %{name: name} do
      fail_third_event(name, :structural)
      assert H.wait_until(fn -> match?({:ok, %{status: :halted}}, Scriba.info(name, 1)) end)

      restart_projection(name)

      assert settled(name) == every_event_once()
      assert dead_letters(name) == 0
    end

    test "after it was stopped while a batch was failing", %{name: name} do
      fail_third_event(name, fn ->
        # A stop is refused until the projection is running.
        H.wait_until(fn -> match?({:ok, %{status: :running}}, Scriba.info(name, 1)) end)
        spawn(fn -> Coordinator.stop(name, 1) end)
        # Long enough for the shutdown to begin; the batches behind this one
        # are then committed while the pipeline drains.
        Process.sleep(100)
        exit(:injected)
      end)

      assert H.wait_until(fn -> match?({:ok, %{status: :stopped}}, Scriba.info(name, 1)) end)
      restart_projection(name)

      assert settled(name) == every_event_once()
      assert dead_letters(name) == 0
    end

    test "after its batch processor was killed", %{name: name} do
      fail_third_event(name, fn -> kill(name, "BatchProcessor_default_0") end)

      assert settled_after_restart(name) == every_event_once()
      assert dead_letters(name) == 0
    end

    test "after its batcher was killed", %{name: name} do
      fail_third_event(name, fn -> kill(name, "Batcher_default") end)

      assert settled_after_restart(name) == every_event_once()
      assert dead_letters(name) == 0
    end

    test "after a processor was killed", %{name: name} do
      fail_third_event(name, {:handler, fn -> kill(name, "Processor_default_0") end})

      assert settled_after_restart(name) == every_event_once()
      assert dead_letters(name) == 0
    end
  end

  property "every event is applied exactly once, wherever transient failures fall" do
    check all streams <- list_of(integer(1..4), min_length: 2, max_length: 40),
              failing <- list_of(integer(1..length(streams)), max_length: 3),
              buffer_size <- integer(1..40),
              parallelism <- integer(1..4),
              batch_size <- integer(1..10),
              max_runs: 100 do
      name = H.unique_name("order-prop")
      count = length(streams)
      stop_supervised(App)
      start_supervised!(App)

      try do
        Faults.arm(Map.new(failing, &{"#{name}-#{&1}", :transient}))

        for {stream, n} <- Enum.with_index(streams, 1), do: append(name, "s#{stream}", n..n)

        start_projection(name,
          buffer_size: buffer_size,
          parallelism: parallelism,
          batch_size: batch_size
        )

        assert settled(name, count) == every_event_once(count)
        assert dead_letters(name) == 0
      after
        stop_supervised(name)
        H.delete_committed_rows(name)
      end
    end
  end

  ## Helpers

  # Twenty events of one stream arrive together, in batches of two, so several
  # batches are behind the one with event 3.
  defp fail_third_event(name, fault) do
    Faults.arm(%{"#{name}-3" => fault})
    start_projection(name)
    append(name, "s", 1..20)
  end

  defp start_projection(name, opts \\ []) do
    {buffer_size, opts} = Keyword.pop(opts, :buffer_size, 50)

    source_opts = [application: App, subscription_name: name, buffer_size: buffer_size]

    opts =
      Keyword.merge(
        [
          name: name,
          version: 1,
          source: {Scriba.Source.Commanded, source_opts},
          target: {Scriba.Target.Ecto, repo: DirectRepo},
          handler: Faults,
          parallelism: 1,
          batch_size: 2,
          batch_timeout: 20,
          lag_interval: 0
        ],
        opts
      )

    start_supervised!(Supervisor.child_spec({ProjSup, opts}, id: name))
  end

  defp restart_projection(name) do
    :ok = stop_supervised(name)
    start_projection(name)
  end

  defp append(name, stream, numbers) do
    events =
      for n <- numbers do
        %Commanded.EventStore.EventData{
          event_type: Atom.to_string(Faults.Happened),
          data: %Faults.Happened{id: "#{name}-#{n}"},
          metadata: %{}
        }
      end

    :ok = Commanded.EventStore.append_to_stream(App, stream, :any_version, events)
  end

  # Waits until the store has had every event acknowledged, then returns
  # `%{event number => times applied}`. An event missing here will not come
  # back: nothing is left to deliver.
  defp settled(name, count \\ 20) do
    assert H.wait_until(fn -> BufferedEventStore.checkpoint(App, name) == count end, 20_000),
           "acknowledged only up to event #{BufferedEventStore.checkpoint(App, name)} of #{count}"

    for {id, times} <- H.applications(DirectRepo, name), into: %{} do
      {id |> String.replace_prefix("#{name}-", "") |> String.to_integer(), times}
    end
  end

  # Killing one of Broadway's processes can leave events that nobody will
  # acknowledge. That a restart is needed is a separate matter; what is asked
  # here is whether it brings everything back.
  defp settled_after_restart(name) do
    assert H.wait_until(fn -> Faults.remaining() == %{} end)
    H.wait_until(fn -> BufferedEventStore.checkpoint(App, name) == 20 end, 1_000)

    restart_projection(name)
    settled(name)
  end

  defp every_event_once(count \\ 20), do: Map.new(1..count, &{&1, 1})

  defp dead_letters(name),
    do: Scriba.DeadLetter.count(DirectRepo, %{name: name, version: 1})

  defp kill(name, process) do
    [{pid, _}] = Registry.lookup(Scriba.Internals.Registry, {name, 1, process})
    Process.exit(pid, :kill)
    # A kill aimed at another process takes a moment to land; hold this one
    # where it is until then.
    if pid != self(), do: Process.sleep(50)
  end

  # Takes the repo's name away once event `n` has been handled, and gives it
  # back as soon as one message has failed for the lack of it.
  defp break_lookup_after_event(name, n) do
    test_id = "break-lookup-#{name}"

    Faults.arm(%{
      "#{name}-#{n}" =>
        {:handler,
         fn ->
           repo = Process.whereis(LookupRepo)
           Process.unregister(LookupRepo)

           :telemetry.attach(
             test_id,
             [:broadway, :processor, :message, :exception],
             &__MODULE__.restore_lookup/4,
             repo
           )
         end}
    })

    on_exit(fn -> :telemetry.detach(test_id) end)
  end

  @doc false
  def restore_lookup(_event, _measurements, _metadata, repo) do
    if Process.whereis(LookupRepo) == nil, do: Process.register(repo, LookupRepo)
  end
end
