defmodule Mix.Tasks.Bench.Throughput do
  @shortdoc "Measures projection catch-up throughput against a real event store"

  @moduledoc """
  Measures how fast a Scriba projection catches up on history it has never
  seen — the number that decides whether a rebuild or a post-outage
  catch-up is minutes or days.

      mix bench.throughput                        # 2000 events over 50 streams
      mix bench.throughput --events 5000 --streams 100
      mix bench.throughput --reseed               # append a fresh batch first

  Method: append N events to a real EventStore, truncate the read model and
  Scriba's cursor tables, then start the projection from `:origin` under a
  subscription name never used before, and time how long every event takes
  to be committed. Each run subscribes fresh, so runs are independent and
  repeatable.

  The clock stops in the telemetry handler of the batch that completes the
  count, in the process that committed it, so the time is not rounded to a
  polling interval and nothing queries the read model during the run. The
  rows are counted once afterwards; a run in which they do not match is
  reported as such.

  Source options can be passed through to the subscription, which is what
  makes before/after comparisons possible:

      mix bench.throughput --source-opt buffer_size=100

  A `--source-opt` the engine does not forward reaches nothing; that is
  itself a result worth recording.
  """

  use Mix.Task

  alias ScribaBench.{EventStore, ReadModel, Repo}
  alias ScribaBench.Events.Ticked

  @impl true
  def run(argv) do
    {opts, _, _} =
      OptionParser.parse(argv,
        strict: [
          events: :integer,
          streams: :integer,
          reseed: :boolean,
          timeout: :integer,
          source_opt: :keep
        ]
      )

    total = Keyword.get(opts, :events, 2_000)
    streams = Keyword.get(opts, :streams, 50)
    timeout_ms = Keyword.get(opts, :timeout, 600) * 1_000

    Mix.Task.run("app.start")

    source_opts = parse_source_opts(opts)

    stored = count_stored_events()

    if Keyword.get(opts, :reseed, false) or stored < total do
      seed(total, streams)
    else
      IO.puts("Event store already holds #{stored} events; reusing (--reseed to append more).")
    end

    reset_read_side()

    # Random, because the store remembers names and `System.unique_integer/1`
    # repeats between runs of the VM. A name used before is already at the end
    # of the history, and the run would wait for events that never come.
    subscription = "bench-" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

    source =
      {Scriba.Source.Commanded,
       [
         application: ScribaBench.CommandedApp,
         subscription_name: subscription,
         start_from: :origin
       ] ++
         source_opts}

    IO.puts("""

    Catching up #{total} events over #{streams} streams
      subscription: #{subscription}
      source opts:  #{inspect(source_opts)}
    """)

    committed = watch_commits(total)
    started = System.monotonic_time()
    {:ok, _pid} = Scriba.start_projection(ScribaBench.Projection, source: source)

    case await_commits(total, committed, started, timeout_ms) do
      {:ok, elapsed_ms} ->
        report(total, elapsed_ms)
        check_rows(total)

      {:timeout, rows, elapsed_ms} ->
        IO.puts("""
        TIMED OUT after #{div(elapsed_ms, 1000)}s with #{rows}/#{total} events projected.
        Partial rate: #{rate(rows, elapsed_ms)} events/sec
        """)
    end

    Scriba.stop(ScribaBench.Projection)
  end

  defp parse_source_opts(opts) do
    opts
    |> Keyword.get_values(:source_opt)
    |> Enum.map(fn pair ->
      [k, v] = String.split(pair, "=", parts: 2)

      value =
        case Integer.parse(v) do
          {int, ""} -> int
          _ -> String.to_atom(v)
        end

      {String.to_atom(k), value}
    end)
  end

  defp count_stored_events do
    EventStore.stream_all_forward()
    |> Enum.count()
  rescue
    _ -> 0
  end

  # Appends in chunks per stream. Seeding cost is not part of the
  # measurement — the timer starts after this returns.
  defp seed(total, streams) do
    IO.puts("Seeding #{total} events across #{streams} streams...")
    started = System.monotonic_time(:millisecond)

    per_stream = div(total, streams)

    Enum.each(1..streams, fn s ->
      stream_uuid = "bench-stream-#{s}-#{System.unique_integer([:positive])}"

      events =
        Enum.map(1..per_stream, fn n ->
          %Commanded.EventStore.EventData{
            causation_id: Commanded.UUID.uuid4(),
            correlation_id: Commanded.UUID.uuid4(),
            event_type: "Elixir.ScribaBench.Events.Ticked",
            data: %Ticked{stream: stream_uuid, n: n},
            metadata: %{}
          }
        end)

      :ok =
        Commanded.EventStore.append_to_stream(
          ScribaBench.CommandedApp,
          stream_uuid,
          :any_version,
          events
        )
    end)

    elapsed = System.monotonic_time(:millisecond) - started
    IO.puts("Seeded in #{elapsed}ms (#{rate(per_stream * streams, elapsed)} events/sec append).")
  end

  defp reset_read_side do
    Ecto.Adapters.SQL.query!(
      Repo,
      "TRUNCATE bench_rows, scriba_positions, scriba_dead_letters, scriba_watermarks",
      []
    )
  end

  # Sends `{:all_committed, monotonic_time}` once `total` events are committed.
  # Returns the counter, for progress and for a run that times out.
  defp watch_commits(total) do
    committed = :counters.new(1, [])

    :telemetry.attach(
      __MODULE__,
      [:scriba, :projection, :batch, :stop],
      &__MODULE__.count_batch/4,
      %{committed: committed, total: total, runner: self()}
    )

    committed
  end

  @doc false
  # The projection commits one batch at a time, so add and get cannot
  # interleave with another batch.
  def count_batch(_event, %{batch_size: size}, _metadata, config) do
    now = System.monotonic_time()
    before = :counters.get(config.committed, 1)
    :counters.add(config.committed, 1, size)

    if before < config.total and before + size >= config.total,
      do: send(config.runner, {:all_committed, now})
  end

  defp await_commits(total, committed, started, timeout_ms) do
    receive do
      {:all_committed, finished} ->
        {:ok, System.convert_time_unit(finished - started, :native, :microsecond) / 1000}
    after
      5_000 ->
        # A progress line, so that a slow run is visibly alive.
        rows = :counters.get(committed, 1)
        elapsed = System.monotonic_time() - started
        elapsed_ms = System.convert_time_unit(elapsed, :native, :millisecond)

        if elapsed_ms > timeout_ms do
          {:timeout, rows, elapsed_ms}
        else
          IO.puts("  #{rows}/#{total} projected (#{rate(rows, elapsed_ms)} ev/s)")
          await_commits(total, committed, started, timeout_ms)
        end
    end
  end

  defp check_rows(total) do
    rows = Repo.aggregate(ReadModel, :count)
    if rows < total, do: IO.puts("WARNING: only #{rows} of #{total} rows in the read model.")
  end

  defp report(total, elapsed_ms) do
    IO.puts("""

    #{total} events projected in #{Float.round(elapsed_ms, 1)}ms
    Throughput: #{rate(total, elapsed_ms)} events/sec

    Reference points at this rate:
      1M events:  #{humanize(1_000_000, total, elapsed_ms)}
      10M events: #{humanize(10_000_000, total, elapsed_ms)}
    """)
  end

  defp rate(_count, elapsed_ms) when elapsed_ms == 0, do: "n/a"
  defp rate(count, elapsed_ms), do: Float.round(count * 1000 / elapsed_ms, 1)

  defp humanize(target, count, elapsed_ms) do
    seconds = target * (elapsed_ms / 1000) / max(count, 1)

    cond do
      seconds < 120 -> "#{Float.round(seconds, 1)}s"
      seconds < 7200 -> "#{Float.round(seconds / 60, 1)} min"
      seconds < 172_800 -> "#{Float.round(seconds / 3600, 1)} hours"
      true -> "#{Float.round(seconds / 86_400, 1)} days"
    end
  end
end
