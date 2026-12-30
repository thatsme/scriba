defmodule Scriba.PropertyDb.RecoveryAfterFailureTest do
  @moduledoc """
  What a projection does between a failure and the next commit.

  `commit_order_after_failure_test.exs` asks whether an event is lost. This
  file asks about the rest: how often a failure is counted and reported, what
  runs while the projection waits, what stops it for good, and what happens
  when a process dies or a source does not send its events again.

  Unless a test says otherwise the source is `Scriba.Source.Commanded` on the
  in-memory `Scriba.Test.BufferedEventStore`, and the commits are real.
  """

  use ExUnit.Case, async: false
  use ExUnitProperties

  import ExUnit.CaptureLog

  @moduletag :property_db
  @moduletag :capture_log
  @moduletag timeout: 600_000

  alias Scriba.Projection.Coordinator
  alias Scriba.Projection.Supervisor, as: ProjSup
  alias Scriba.Projection.WatermarkKeeper
  alias Scriba.Test.BufferedEventStore
  alias Scriba.Test.DirectRepo
  alias Scriba.Test.Faults
  alias Scriba.Test.PropertyDbHelpers, as: H
  alias Scriba.Test.RequeueingSource
  alias Scriba.Watermark

  @batch_failed [:scriba, :source, :batch, :failed]
  @halted [:scriba, :projection, :halted]
  @process_lost [:scriba, :projection, :pipeline_process_lost]

  defmodule App do
    @moduledoc false
    use Commanded.Application,
      otp_app: :scriba,
      event_store: [adapter: Scriba.Test.BufferedEventStore]
  end

  defmodule Outage do
    @moduledoc false
    # Commits fail as they do on a dropped connection while the switch is on.
    def switch(on?), do: :persistent_term.put(__MODULE__, on?)

    def handle(event, meta) do
      if :persistent_term.get(__MODULE__),
        do: {:multi, Ecto.Multi.run(Ecto.Multi.new(), make_ref(), &refuse/2)},
        else: Faults.handle(event, meta)
    end

    defp refuse(_repo, _changes),
      do: {:error, %DBConnection.ConnectionError{message: "injected: connection closed"}}
  end

  defmodule SlowFirst do
    @moduledoc false
    # Event 1 takes its time and never commits. The other partition is done
    # with its events by then, at the first attempt and at every replay.
    def handle(%{id: id} = event, meta) do
      if String.ends_with?(id, "-1") do
        Process.sleep(250)
        {:multi, Ecto.Multi.run(Ecto.Multi.new(), make_ref(), &refuse/2)}
      else
        Faults.handle(event, meta)
      end
    end

    defp refuse(_repo, _changes),
      do: {:error, %DBConnection.ConnectionError{message: "injected: connection closed"}}
  end

  defmodule Recording do
    @moduledoc false
    def handle(%{id: id} = event, meta) do
      send(__MODULE__, {:handled, id |> String.split("-") |> List.last() |> String.to_integer()})
      Faults.handle(event, meta)
    end
  end

  defmodule ExtraProcessorSource do
    @moduledoc false
    # Broadway lets a producer change the topology it is started in.
    @behaviour Broadway.Producer
    use GenStage

    @impl GenStage
    defdelegate init(opts), to: Scriba.Test.Source

    @impl GenStage
    defdelegate handle_demand(demand, state), to: Scriba.Test.Source

    @impl GenStage
    defdelegate handle_info(message, state), to: Scriba.Test.Source

    @impl Broadway.Producer
    def prepare_for_start(_module, opts) do
      {[], update_in(opts, [:processors, :default, :concurrency], &(&1 + 1))}
    end
  end

  setup do
    start_supervised!({DirectRepo, DirectRepo.options(pool_size: 4)})
    start_supervised!(Faults)
    start_supervised!(App)

    name = H.unique_name("recovery")
    on_exit(fn -> H.delete_committed_rows(name) end)

    %{name: name}
  end

  describe "the backoff" do
    test "takes one step per delivery in an outage, with 500 events in flight", %{name: name} do
      events = watch([@batch_failed])
      Outage.switch(true)
      append(name, "s", 1..600)
      start_projection(name, handler: Outage, buffer_size: 500, batch_size: 50)

      # Ten batches are in flight in each delivery, and all of them would fail.
      assert H.wait_until(fn -> length(seen(events)) == 4 end, 10_000)
      Outage.switch(false)

      assert settled(name, 600) == every_event_once(600)
      assert dead_letters(name) == 0
      assert Enum.map(seen(events), &delay/1) == [0, 100, 500, 1000]
    end

    test "grows although every replay begins with duplicates that commit", %{name: name} do
      events = watch([@batch_failed])
      [slow, quick] = streams_on_different_partitions()
      append(name, slow, 1..1)
      append(name, quick, 2..15)
      start_projection(name, handler: SlowFirst, buffer_size: 500, parallelism: 2)

      assert H.wait_until(fn -> length(seen(events)) >= 5 end, 10_000)
      assert events |> seen() |> Enum.take(5) |> Enum.map(&delay/1) == [0, 100, 500, 1000, 5000]
      # They did commit, so the backoff had its chance to be reset by them.
      assert map_size(applied(name)) > 0
    end
  end

  describe "while the projection waits for the replay" do
    # A processor receives up to ten events at a time and works through all of
    # them, so those that came together with the failed one are still handled.
    test "handlers are not called, except for events received with the failed one",
         %{name: name} do
      Process.register(self(), Recording)
      Faults.arm(%{"#{name}-3" => :handler_exit})
      append(name, "s", 1..40)
      start_projection(name, handler: Recording)

      assert settled(name, 40) == every_event_once(40)

      {first_delivery, _replay} = split_at_second(handled(), 3)
      assert Enum.max(first_delivery) <= 10
    end

    test "one batch is committed at a time", %{name: name} do
      start_projection(name)

      assert [%{concurrency: 1}] = Broadway.topology(pipeline(name))[:batchers]
    end
  end

  describe "a halt" do
    for buffer_size <- [1, 50] do
      test "lets nothing commit, also from a new Pipeline (buffer #{buffer_size})",
           %{name: name} do
        Faults.arm(%{"#{name}-11" => :structural})
        append(name, "s", 1..60)
        start_projection(name, buffer_size: unquote(buffer_size))
        assert H.wait_until(fn -> status(name) == :halted end)
        committed = applied(name)

        old = GenServer.whereis(pipeline(name))
        Broadway.stop(old, :shutdown)
        assert H.wait_until(fn -> GenServer.whereis(pipeline(name)) not in [nil, old] end)
        Process.sleep(500)

        assert applied(name) == committed
        assert status(name) == :halted

        restart_projection(name)
        assert settled(name, 60) == every_event_once(60)
        assert dead_letters(name) == 0
      end
    end
  end

  describe "a pipeline process that dies" do
    for {what, buffer_size} <- [
          {"BatchProcessor_default_0", 1},
          {"Batcher_default", 1},
          {"Processor_default_0", 1},
          {"BatchProcessor_default_0", 50},
          {"Batcher_default", 50},
          {"Processor_default_0", 50}
        ] do
      test "is recovered from with nothing behind it (#{what}, buffer #{buffer_size})",
           %{name: name} do
        events = watch([@process_lost])
        Faults.arm(%{"#{name}-3" => fault_that_kills(name, unquote(what))})
        append(name, "s", 1..3)
        start_projection(name, buffer_size: unquote(buffer_size))

        assert settled(name, 3) == every_event_once(3)
        assert [{_, _, %{reason: :killed}}] = seen(events)
      end
    end

    for buffer_size <- [1, 50] do
      test "five times in a row halts the projection (buffer #{buffer_size})", %{name: name} do
        events = watch([@halted])
        kill_processor_times(name, 3, 5)
        append(name, "s", 1..20)
        start_projection(name, buffer_size: unquote(buffer_size))

        assert H.wait_until(fn -> status(name) == :halted end, 15_000)
        reason = {:pipeline_process_lost, :killed}
        assert {:ok, %{halt_reason: ^reason}} = Scriba.info(name, 1)
        assert [{_, _, %{reason: ^reason, failure: "pipeline process lost" <> _}}] = seen(events)
        assert Enum.all?(applied(name), fn {n, _times} -> n < 3 end)

        restart_projection(name)
        assert settled(name) == every_event_once()
      end

      test "four times in a row does not (buffer #{buffer_size})", %{name: name} do
        events = watch([@halted])
        kill_processor_times(name, 3, 4)
        append(name, "s", 1..20)
        start_projection(name, buffer_size: unquote(buffer_size))

        assert settled(name) == every_event_once()
        assert Faults.remaining() == %{}
        assert seen(events) == []
      end
    end

    test "is counted again from none after a batch that moved a cursor", %{name: name} do
      kill_processor_times(name, 3, 4)
      kill_processor_times(name, 10, 4)
      append(name, "s", 1..20)
      # One event at a time, so that 3 to 9 are committed before 10 is handled.
      start_projection(name, buffer_size: 1)

      assert settled(name) == every_event_once()
      assert Faults.remaining() == %{}
    end

    # The Coordinator may be busy when a Pipeline starts.
    test "is reported with the reason it died of, however late the Coordinator is",
         %{name: name} do
      events = watch([@process_lost])
      kill_processor_times(name, 1, 1)
      start_projection(name)
      assert H.wait_until(fn -> status(name) == :running end)

      with_busy_coordinator(name, fn ->
        replace_pipeline(name)
        append(name, "s", 1..3)
        Process.sleep(200)
        refute Faults.remaining() == %{}
      end)

      assert settled(name, 3) == every_event_once(3)
      assert [{_, _, %{reason: :killed}}] = seen(events)
    end

    test "is not a loss before the first handler has run", %{name: name} do
      events = watch([@process_lost, @halted])
      start_projection(name)
      assert H.wait_until(fn -> status(name) == :running end)

      for _ <- 1..6 do
        with_busy_coordinator(name, fn ->
          replace_pipeline(name)
          send(self(), {:unwatched, GenServer.whereis(pipeline(name))})
          kill_process(name, "Processor_default_0")
          Process.sleep(50)
        end)

        assert_received {:unwatched, unwatched}

        # The Coordinator replaces this Pipeline too. Stopping it here at the
        # same moment would fail the test, not the projection.
        assert H.wait_until(fn ->
                 GenServer.whereis(pipeline(name)) not in [nil, unwatched] and
                   status(name) == :running
               end)
      end

      append(name, "s", 1..3)
      assert settled(name, 3) == every_event_once(3)
      assert seen(events) == []
    end

    test "is not waited for when the Coordinator dies first", %{name: name} do
      start_projection(name)
      assert H.wait_until(fn -> status(name) == :running end)

      with_busy_coordinator(name, fn ->
        replace_pipeline(name)
        append(name, "s", 1..3)
        Process.sleep(100)
        name |> coordinator() |> Process.exit(:kill)
      end)

      # The processors are waiting for the Coordinator. Left alone they would do
      # so until they are killed, after thirty seconds.
      assert H.wait_until(fn -> map_size(applied(name)) == 3 end, 5_000)
      assert applied(name) == every_event_once(3)
    end

    test "is not reported when a failure led to it", %{name: name} do
      # Three replays within a second are more than Broadway lets a producer
      # restart, so it takes every process of the pipeline down and starts anew.
      events = watch([@process_lost, @batch_failed])
      again = fn next -> {:handler, fn -> next && arm(name, 3, next) && exit(:injected) end} end
      arm(name, 3, again.(again.(again.(:handler_exit))))
      append(name, "s", 1..20)
      start_projection(name)

      assert settled(name) == every_event_once()
      assert length(seen(events, @batch_failed)) == 4
      assert seen(events, @process_lost) == []
    end
  end

  describe "while the watermark cannot be written" do
    # Commits go on; only the table of the watermark is locked. The grace period
    # is far shorter than the lock, so a source that reacts only once its writes
    # are through is taken for one that does not replay.
    for {place, failing} <- [{"early", 3}, {"late", 15}] do
      test "a failed batch is replayed, and nothing halts (#{place} in the buffer)",
           %{name: name} do
        events = watch([@halted])
        arm(name, unquote(failing), :transient)

        with_locked_watermarks(fn ->
          append(name, "s", 1..20)
          start_projection(name, buffer_size: 500, replay_grace: 500)

          assert H.wait_until(fn -> map_size(applied(name)) == 20 end, 5_000),
                 "applied #{map_size(applied(name))} of 20, status #{status(name)}"
        end)

        assert settled(name) == every_event_once()
        assert seen(events) == []
        assert dead_letters(name) == 0
      end
    end
  end

  describe "while the table of the watermark is locked" do
    test "the source reacts to a failed batch at once", %{name: name} do
      events = watch([@batch_failed])

      with_locked_watermarks(fn ->
        start_projection(name, buffer_size: 500)
        append(name, "s", 1..4)
        assert H.wait_until(fn -> BufferedEventStore.checkpoint(App, name) == 4 end)
        producer = producer(name)
        monitor = Process.monitor(producer)

        arm(name, 5, :transient)
        append(name, "s", 5..6)
        assert H.wait_until(fn -> length(seen(events)) == 1 end)
        assert_receive {:DOWN, ^monitor, :process, ^producer, _reason}, 2_000
      end)

      assert settled(name, 6) == every_event_once(6)
    end

    test "the Coordinator answers", %{name: name} do
      start_projection(name, lag_interval: 20)
      assert H.wait_until(fn -> status(name) == :running end)

      with_locked_watermarks(fn ->
        Process.sleep(100)
        started = System.monotonic_time(:millisecond)
        assert :ok = Coordinator.pause(name, 1)
        assert :ok = Coordinator.resume(name, 1)
        assert :ok = Coordinator.stop(name, 1)
        assert System.monotonic_time(:millisecond) - started < 2_000
      end)
    end

    # A process is lost, the batch it was part of fails, and the source has
    # started over long before the lag read ends. The loss belongs to the
    # delivery that failed, so it is no failure of its own.
    test "a lost process is attributed to the delivery it died in", %{name: name} do
      events = watch([@process_lost])
      start_projection(name, lag_interval: 20)
      assert H.wait_until(fn -> status(name) == :running end)

      with_locked_watermarks(fn ->
        Process.sleep(100)
        arm(name, 2, kills_processor_and_fails(name))
        append(name, "s", 1..4)
        assert H.wait_until(fn -> map_size(applied(name)) == 4 end)
        Process.sleep(200)
      end)

      assert settled(name, 4) == every_event_once(4)
      Process.sleep(200)
      assert seen(events) == []
    end

    test "a loss is counted before the progress that follows it", %{name: name} do
      events = watch([@halted])
      start_projection(name, lag_interval: 20)
      assert H.wait_until(fn -> status(name) == :running end)

      with_locked_watermarks(fn ->
        Process.sleep(100)
        arm(name, 2, kills_processor_and_fails(name))
        append(name, "s", 1..4)
        assert H.wait_until(fn -> map_size(applied(name)) == 4 end)
        Process.sleep(200)
      end)

      assert settled(name, 4) == every_event_once(4)
      Process.sleep(200)

      # Four losses in a row do not halt a projection. A fifth would.
      kill_processor_times(name, 5, 4)
      append(name, "s", 5..6)
      assert settled(name, 6) == every_event_once(6)
      assert seen(events) == []
    end

    test "the newest position is written after it, whatever becomes of the producer",
         %{name: name} do
      start_projection(name, buffer_size: 500)

      with_locked_watermarks(fn ->
        append(name, "s", 1..4)
        assert H.wait_until(fn -> BufferedEventStore.checkpoint(App, name) == 4 end)
        keeper = keeper(name)
        assert H.wait_until(fn -> waiting_for_the_database?(keeper) end)

        producer = producer(name)
        Process.exit(producer, :kill)
        assert H.wait_until(fn -> producer(name) not in [nil, producer] end)

        append(name, "s", 5..8)
        assert H.wait_until(fn -> BufferedEventStore.checkpoint(App, name) == 8 end)
        assert keeper(name) == keeper
      end)

      assert H.wait_until(fn -> stored_watermark(name) == 8 end)
    end

    test "reset waits for a write that is still running", %{name: name} do
      start_projection(name, buffer_size: 500)
      assert H.wait_until(fn -> status(name) == :running end)
      test = self()

      with_locked_watermarks(fn ->
        append(name, "s", 1..4)
        assert H.wait_until(fn -> BufferedEventStore.checkpoint(App, name) == 4 end)
        assert :ok = Coordinator.stop(name, 1)
        assert waiting_for_the_database?(keeper(name))
        spawn_link(fn -> send(test, {:reset, Scriba.reset(name, repo: DirectRepo)}) end)
        refute_receive {:reset, _}, 200
      end)

      assert_receive {:reset, {:ok, %{positions: 1, watermark: 1}}}, 5_000
      Process.sleep(200)
      assert stored_watermark(name) == nil
    end

    test "reset is not undone by a write of a projection that is gone", %{name: name} do
      start_projection(name, buffer_size: 500)
      test = self()

      with_locked_watermarks(fn ->
        append(name, "s", 1..4)
        assert H.wait_until(fn -> BufferedEventStore.checkpoint(App, name) == 4 end)
        assert H.wait_until(fn -> waiting_for_the_database?(keeper(name)) end)
        :ok = stop_supervised(name)
        # The registry forgets a process a moment after it ended.
        registered = fn -> Registry.lookup(Scriba.Registry, {:coordinator, name, 1}) end
        assert H.wait_until(fn -> registered.() == [] end)
        spawn_link(fn -> send(test, {:reset, Scriba.reset(name, repo: DirectRepo)}) end)
        Process.sleep(300)
      end)

      assert_receive {:reset, {:ok, %{positions: 1}}}, 5_000
      Process.sleep(200)
      assert stored_watermark(name) == nil
    end
  end

  describe "the process of the watermark" do
    test "dies alone, and its replacement goes on", %{name: name} do
      start_projection(name)
      append(name, "s", 1..3)
      assert settled(name, 3) == every_event_once(3)
      others = [coordinator(name), GenServer.whereis(pipeline(name)), producer(name)]

      for _ <- 1..5 do
        keeper = keeper(name)
        Process.exit(keeper, :kill)
        assert H.wait_until(fn -> keeper(name) not in [nil, keeper] end)
      end

      append(name, "s", 4..6)
      assert settled(name, 6) == every_event_once(6)
      assert H.wait_until(fn -> stored_watermark(name) == 6 end)
      assert [coordinator(name), GenServer.whereis(pipeline(name)), producer(name)] == others
    end

    test "records a projection from the start again after a reset", %{name: name} do
      start_projection(name)
      append(name, "s", 1..3)
      assert settled(name, 3) == every_event_once(3)
      assert H.wait_until(fn -> stored_watermark(name) == 3 end)
      projection = %{name: name, version: 1}

      assert H.wait_until(fn -> status(name) == :running end)
      :ok = Coordinator.stop(name, 1)
      assert {:ok, %{watermark: 1}} = Scriba.reset(name, repo: DirectRepo)

      WatermarkKeeper.report(projection, 2, DateTime.utc_now(), true)
      assert H.wait_until(fn -> stored_watermark(name) == 2 end)
    end
  end

  describe "a subscription process that dies" do
    test "is replaced, and later events are applied", %{name: name} do
      start_projection(name)
      append(name, "s", 1..3)
      assert settled(name, 3) == every_event_once(3)

      Process.exit(BufferedEventStore.subscription_process(App, name), :kill)
      append(name, "s", 4..6)
      assert settled(name, 6) == every_event_once(6)
    end

    # The commit goes on while the new producer already sends the same events.
    for {count, batch_size} <- [{1, 1}, {4, 4}, {12, 50}] do
      test "during a commit applies nothing twice (#{count} events, batch size #{batch_size})",
           %{name: name} do
        count = unquote(count)
        test = self()

        arm(name, 1, fn ->
          send(test, :committing)
          Process.sleep(1_800)
        end)

        start_projection(name, batch_size: unquote(batch_size), parallelism: 3)
        for n <- 1..count, do: append(name, "s#{rem(n, 3)}", n..n)
        assert_receive :committing, 5_000
        Process.exit(BufferedEventStore.subscription_process(App, name), :kill)

        assert settled(name, count) == every_event_once(count)
      end
    end

    # The commit of 1 to 3 is running when the replacement delivers 1 to 6. They
    # are handled before it ends, and make up one batch after it.
    test "during a commit leaves out what that commit did, and no more", %{name: name} do
      events =
        watch([
          @batch_failed,
          [:scriba, :projection, :event, :skipped],
          [:scriba, :projection, :batch, :stop]
        ])

      test = self()

      arm(name, 1, fn ->
        send(test, :committing)
        Process.sleep(1_000)
      end)

      start_projection(name, buffer_size: 50, batch_size: 50)
      # A subscription that dies within a second is replaced only after it.
      Process.sleep(1_100)
      append(name, "s", 1..3)
      assert_receive :committing, 5_000
      append(name, "s", 4..6)
      Process.exit(BufferedEventStore.subscription_process(App, name), :kill)

      assert settled(name, 6) == every_event_once(6)

      assert events
             |> seen([:scriba, :projection, :event, :skipped])
             |> Enum.map(fn {_, _, %{reason: reason, position: n}} -> {reason, n} end) ==
               [dedup: 1, dedup: 2, dedup: 3]

      assert events
             |> seen([:scriba, :projection, :batch, :stop])
             |> Enum.map(fn {_, %{batch_size: size}, _} -> size end) == [3, 6]

      # Nothing is missing before the next event.
      append(name, "s", 7..7)
      assert settled(name, 7) == every_event_once(7)
      assert seen(events, @batch_failed) == []
    end

    test "again and again reaches no restart budget", %{name: name} do
      start_projection(name)
      assert H.wait_until(fn -> status(name) == :running end)
      pipeline = GenServer.whereis(pipeline(name))

      for _ <- 1..8 do
        producer = producer(name)
        Process.exit(BufferedEventStore.subscription_process(App, name), :kill)
        assert H.wait_until(fn -> producer(name) not in [nil, producer] end)
        assert H.wait_until(fn -> subscribed?(name) end)
      end

      assert GenServer.whereis(pipeline(name)) == pipeline
      append(name, "s", 1..3)
      assert settled(name, 3) == every_event_once(3)
    end
  end

  describe "an event store" do
    test "that is gone for a while is waited for by the same producer", %{name: name} do
      events = watch([[:scriba, :source, :standby]])
      start_projection(name)
      append(name, "s", 1..3)
      assert settled(name, 3) == every_event_once(3)
      pipeline = GenServer.whereis(pipeline(name))
      producer = producer(name)

      :ok = stop_supervised(App)
      # The one whose subscription died is replaced, once.
      assert H.wait_until(fn -> producer(name) not in [nil, producer] end)
      producer = producer(name)

      log =
        capture_log(fn ->
          Process.sleep(4_000)
          assert producer(name) == producer
          start_supervised!(App)
          # The store kept nothing, so the subscription is all there is to see.
          assert H.wait_until(fn -> BufferedEventStore.subscribed?(App, name) end)
        end)

      assert producer(name) == producer
      assert GenServer.whereis(pipeline(name)) == pipeline
      refute log =~ "terminating"
      assert [_, _] = String.split(log, "could not subscribe to")

      delays = for {_, %{retry_in_ms: delay}, _} <- seen(events), do: delay
      assert [50, 100, 200, 400, 800, 1_000 | _] = delays
      assert Enum.all?(seen(events), fn {_, _, meta} -> match?({:error, _}, meta.reason) end)
    end

    # The producer gives up waiting for the answer after five seconds. By the
    # time it asks again it is itself the subscriber.
    test "that answers too late is subscribed to all the same", %{name: name} do
      store = Process.whereis(Module.concat(App, "BufferedEventStore"))
      append(name, "s", 1..3)
      :ok = :sys.suspend(store)
      start_projection(name)
      producer = producer(name)
      Process.sleep(5_500)
      :ok = :sys.resume(store)

      assert settled(name, 3) == every_event_once(3)
      assert producer(name) == producer
    end
  end

  test "a message that did not come from the source is not handled, and halts the projection",
       %{name: name} do
    Process.register(self(), Recording)
    events = watch([@halted])
    append(name, "s", 1..5)
    start_projection(name, handler: Recording)
    assert settled(name, 5) == every_event_once(5)
    _ = handled()

    acknowledger = Broadway.CallerAcknowledger.init({self(), make_ref()}, :ignored)
    message = %Broadway.Message{data: event(name, 6), acknowledger: acknowledger}
    :ok = Broadway.push_messages(pipeline(name), [message])

    assert_receive {:ack, _ref, [], [_failed]}, 5_000
    assert H.wait_until(fn -> status(name) == :halted end)
    reason = {:unnumbered_message, stream_id: "s", position: 6}
    assert {:ok, %{halt_reason: ^reason}} = Scriba.info(name, 1)
    assert [{_, _, %{reason: ^reason}}] = seen(events)
    assert handled() == []
    assert applied(name) == every_event_once(5)
  end

  test "a pipeline with more processes than are watched does not start", %{name: name} do
    Process.flag(:trap_exit, true)
    opts = options(name, source: {ExtraProcessorSource, events: [event(name, 1)]}, parallelism: 2)

    assert {:error, {:shutdown, {:failed_to_start_child, _, reason}}} = ProjSup.start_link(opts)
    assert reason == {:unexpected_pipeline_workers, expected: 4, found: 5}
    assert applied(name) == %{}
  end

  describe "a source" do
    test "that starts over after a failure loses nothing", %{name: name} do
      Faults.arm(%{"#{name}-3" => :transient, "#{name}-9" => :handler_exit})
      start_projection(name, source: {Scriba.Test.Source, events: events(name, 1..20)})

      assert H.wait_until(fn -> map_size(applied(name)) == 20 end)
      producer = H.lookup_source(name, 1)
      assert H.wait_until(fn -> Scriba.Test.Source.acked_cursor(producer) == 20 end)
      assert applied(name) == every_event_once()
      assert dead_letters(name) == 0
    end

    for on_pause <- [:ok, :refuse, :raise] do
      test "that does not is halted, and nothing is lost (pause: #{on_pause})", %{name: name} do
        events = watch([@halted])
        Faults.arm(%{"#{name}-11" => :transient})
        source = {RequeueingSource, events: events(name, 1..60), pause: unquote(on_pause)}
        start_projection(name, source: source, replay_grace: 500)

        assert H.wait_until(fn -> Faults.remaining() == %{} end)
        coordinator = GenServer.whereis(Scriba.Projection.Coordinator.via_tuple(name, 1))
        Process.sleep(200)
        committed = applied(name)
        assert status(name) == :running

        assert H.wait_until(fn -> status(name) == :halted end)
        reason = {:source_did_not_replay, RequeueingSource}
        assert {:ok, %{halt_reason: ^reason}} = Scriba.info(name, 1)
        assert [{_, _, %{reason: ^reason}}] = seen(events)
        assert Process.alive?(coordinator)

        # It stood still, and no cursor is past an event that was not applied.
        assert applied(name) == committed
        assert map_size(committed) < 60
        assert H.stored_cursors(DirectRepo, name) == %{"s" => map_size(committed)}

        :ok = stop_supervised(name)
        start_projection(name, source: {Scriba.Test.Source, events: events(name, 1..60)})
        assert H.wait_until(fn -> map_size(applied(name)) == 60 end)
        assert applied(name) == every_event_once(60)
      end
    end
  end

  property "every event is applied or dead-lettered exactly once, whatever fails" do
    kinds = [
      :transient,
      :integrity,
      :structural,
      :commit_exit,
      :handler_exit,
      "BatchProcessor_default_0",
      "Batcher_default",
      "Processor_default_0"
    ]

    check all streams <- list_of(integer(1..4), min_length: 2, max_length: 40),
              failing <-
                list_of({integer(1..length(streams)), member_of(kinds)}, max_length: 3),
              buffer_size <- integer(1..40),
              parallelism <- integer(1..4),
              batch_size <- integer(1..10),
              max_runs: 100 do
      name = H.unique_name("recovery-prop")
      count = length(streams)
      stop_supervised(App)
      start_supervised!(App)

      try do
        failing = Map.new(failing)

        for {n, kind} <- failing do
          arm(name, n, if(is_binary(kind), do: fault_that_kills(name, kind), else: kind))
        end

        for {stream, n} <- Enum.with_index(streams, 1), do: append(name, "s#{stream}", n..n)

        start_projection(name,
          buffer_size: buffer_size,
          parallelism: parallelism,
          batch_size: batch_size
        )

        settle_restarting(name, count, map_size(failing))

        dead = dead_positions(name)
        applied = applied(name)
        integrity = for {n, :integrity} <- failing, do: n

        assert dead -- integrity == []
        assert Enum.uniq(dead) == dead
        assert applied == Map.drop(every_event_once(count), dead)
      after
        stop_supervised(name)
        H.delete_committed_rows(name)
      end
    end
  end

  ## Helpers

  defp options(name, opts) do
    {buffer_size, opts} = Keyword.pop(opts, :buffer_size, 50)
    source_opts = [application: App, subscription_name: name, buffer_size: buffer_size]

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
  end

  defp start_projection(name, opts \\ []) do
    start_supervised!(Supervisor.child_spec({ProjSup, options(name, opts)}, id: name))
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

  defp events(name, numbers), do: for(n <- numbers, do: event(name, n))

  defp event(name, n) do
    %Scriba.Event{
      id: "#{name}-#{n}",
      stream_id: "s",
      type: "Happened",
      data: %Faults.Happened{id: "#{name}-#{n}"},
      metadata: %{},
      position: n,
      occurred_at: DateTime.utc_now()
    }
  end

  defp streams_on_different_partitions do
    for partition <- 0..1 do
      Enum.find(
        Stream.map(1..100, &"s#{&1}"),
        &(Scriba.Partitioner.partition(&1, 2) == partition)
      )
    end
  end

  defp settled(name, count \\ 20) do
    assert H.wait_until(fn -> BufferedEventStore.checkpoint(App, name) == count end, 20_000),
           "acknowledged only up to event #{BufferedEventStore.checkpoint(App, name)} of " <>
             "#{count}, status #{status(name)}"

    applied(name)
  end

  # Some faults halt the projection, and a person would then start it again.
  defp settle_restarting(name, count, restarts) do
    # The status is read once. It can leave `:halted` for a moment, when a
    # process was lost along with the halt and the pipeline is replaced.
    test = self()

    H.wait_until(
      fn ->
        halted? = status(name) == :halted
        if halted?, do: send(test, {:halted, name})
        halted? or BufferedEventStore.checkpoint(App, name) == count
      end,
      20_000
    )

    halted? =
      receive do
        {:halted, ^name} -> true
      after
        0 -> false
      end

    if halted? and restarts > 0 do
      restart_projection(name)
      settle_restarting(name, count, restarts - 1)
    else
      settled(name, count)
    end
  end

  defp applied(name) do
    for {id, times} <- H.applications(DirectRepo, name), into: %{} do
      {id |> String.replace_prefix("#{name}-", "") |> String.to_integer(), times}
    end
  end

  defp every_event_once(count \\ 20), do: Map.new(1..count, &{&1, 1})

  defp dead_letters(name), do: Scriba.DeadLetter.count(DirectRepo, %{name: name, version: 1})

  defp dead_positions(name) do
    %{rows: rows} =
      DirectRepo.query!("SELECT position FROM scriba_dead_letters WHERE projection_name = $1", [
        name
      ])

    List.flatten(rows)
  end

  defp status(name) do
    {:ok, %{status: status}} = Scriba.info(name, 1)
    status
  end

  defp coordinator(name),
    do: GenServer.whereis(Scriba.Projection.Coordinator.via_tuple(name, 1))

  # The Coordinator takes no message while `fun` runs.
  defp with_busy_coordinator(name, fun) do
    pid = coordinator(name)
    :ok = :sys.suspend(pid)
    fun.()
    if Process.alive?(pid), do: :sys.resume(pid)
  end

  defp keeper(name), do: GenServer.whereis(WatermarkKeeper.via_tuple(name, 1))

  # In a query, and not in its own loop.
  defp waiting_for_the_database?(pid) do
    {:current_stacktrace, stack} = Process.info(pid, :current_stacktrace)
    Enum.any?(stack, fn {module, function, _, _} -> {module, function} == {Watermark, :put} end)
  end

  defp stored_watermark(name) do
    with %{position: position} <- Watermark.get(DirectRepo, %{name: name, version: 1}),
         do: position
  end

  defp producer(name), do: Scriba.Projection.Pipeline.get_producer_pid(name, 1)

  defp subscribed?(name) do
    [{pid, _}] = Registry.lookup(Scriba.Internals.Registry, {name, 1, "Producer_0"})
    :sys.get_state(pid).state.module_state.subscribed
  end

  # In the commit, so that the batch fails right after the process died.
  defp kills_processor_and_fails(name) do
    fn ->
      kill_process(name, "Processor_default_0")
      exit(:injected)
    end
  end

  defp replace_pipeline(name) do
    old = GenServer.whereis(pipeline(name))
    :ok = Broadway.stop(old, :shutdown)

    assert H.wait_until(fn ->
             GenServer.whereis(pipeline(name)) not in [nil, old] and
               Registry.lookup(Scriba.Internals.Registry, {name, 1, "Processor_default_0"}) != []
           end)
  end

  defp kill_process(name, process) do
    [{pid, _}] = Registry.lookup(Scriba.Internals.Registry, {name, 1, process})
    Process.exit(pid, :kill)
  end

  defp with_locked_watermarks(fun) do
    options = Keyword.take(DirectRepo.options(), ~w(hostname port username password database)a)
    locker = start_supervised!({Postgrex, options}, id: :locker)
    test = self()

    holder =
      spawn_link(fn ->
        Postgrex.transaction(
          locker,
          fn connection ->
            Postgrex.query!(connection, "LOCK scriba_watermarks IN ACCESS EXCLUSIVE MODE", [])
            send(test, :locked)

            receive do
              :unlock -> :ok
            end
          end,
          timeout: :infinity
        )

        send(test, :unlocked)
      end)

    assert_receive :locked, 5_000

    try do
      fun.()
    after
      send(holder, :unlock)
      assert_receive :unlocked, 5_000
    end
  end

  defp pipeline(name), do: {:via, Registry, {Scriba.Registry, {:pipeline, name, 1}}}

  defp arm(name, n, fault), do: Faults.arm(%{"#{name}-#{n}" => fault})

  defp fault_that_kills(_name, "Processor" <> _),
    do: {:handler, fn -> Process.exit(self(), :kill) end}

  # Once. If another event of the batch fails on integrity grounds, each event
  # is committed again by itself, and this one runs a second time: its process
  # is dead by then, and may not have been replaced.
  defp fault_that_kills(name, process) do
    happened = :atomics.new(1, [])

    fn -> if :atomics.exchange(happened, 1, 1) == 0, do: kill_and_wait(name, process) end
  end

  defp kill_and_wait(name, process) do
    [{pid, _}] = Registry.lookup(Scriba.Internals.Registry, {name, 1, process})
    Process.exit(pid, :kill)
    if pid != self(), do: Process.sleep(50)
  end

  # The event kills the processor the first `times` times it is handled.
  defp kill_processor_times(name, n, times) do
    arm(
      name,
      n,
      {:handler,
       fn ->
         if times > 1, do: kill_processor_times(name, n, times - 1)
         Process.exit(self(), :kill)
       end}
    )
  end

  defp watch(events) do
    agent = start_supervised!({Agent, fn -> [] end})
    id = {__MODULE__, make_ref()}
    :telemetry.attach_many(id, events, &__MODULE__.record/4, agent)
    on_exit(fn -> :telemetry.detach(id) end)
    agent
  end

  @doc false
  def record(event, measurements, metadata, agent),
    do: Agent.update(agent, &[{event, measurements, metadata} | &1])

  defp seen(agent), do: Agent.get(agent, &Enum.reverse/1)
  defp seen(agent, event), do: agent |> seen() |> Enum.filter(&(elem(&1, 0) == event))

  defp delay({_event, _measurements, %{reason: {:scriba_replay, _reason, delay}}}), do: delay

  defp handled do
    receive do
      {:handled, n} -> [n | handled()]
    after
      0 -> []
    end
  end

  defp split_at_second(numbers, n) do
    first = Enum.find_index(numbers, &(&1 == n))
    second = numbers |> Enum.drop(first + 1) |> Enum.find_index(&(&1 == n))
    Enum.split(numbers, first + 1 + second)
  end
end
