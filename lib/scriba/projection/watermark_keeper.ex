defmodule Scriba.Projection.WatermarkKeeper do
  @moduledoc false

  # Everything a projection does with its watermark on its own account: the
  # writes, and the read behind `[:scriba, :projection, :lag]`.
  #
  # It has a process of its own because each of these can wait on the database
  # for as long as a query may take. Neither the source's producer nor the
  # Coordinator can afford that, and neither waits for this process:
  #
  #   * the producer sends it the newest position and goes on;
  #   * the Coordinator does not know it. It is asked for the status at each
  #     lag tick, and a Coordinator that does not answer in time costs that
  #     event.
  #
  # The last child of the projection's `:rest_for_one` supervisor, so nothing is
  # restarted because this process was. A position sent while it is not there is
  # lost, and the stored watermark stays behind until the next one. It never
  # runs ahead: only acknowledged positions are sent.
  #
  # A projection without a repo has no watermark, and no such process.

  use GenServer

  require Logger

  alias Scriba.Projection.Coordinator
  alias Scriba.Watermark

  # How often the watermark is written while events are in flight. The number is
  # for operators, who do not need it to the millisecond.
  @write_interval 1_000

  # How often the lag event fires. Lag is a trend, not an instant: alerting on
  # it means "behind for a while". `lag_interval: 0` turns it off.
  @default_lag_interval 5_000

  @status_timeout 1_000

  defstruct [
    :repo,
    :projection,
    :lag_interval,
    # The last position written, and when a write was last attempted.
    written: 0,
    attempted_at: nil,
    # Whether the last write and the last lag read succeeded. They start true
    # so that the first failure is logged.
    writable: true,
    readable: true
  ]

  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    version = Keyword.fetch!(opts, :version)
    GenServer.start_link(__MODULE__, opts, name: via_tuple(name, version))
  end

  def via_tuple(name, version),
    do: {:via, Registry, {Scriba.Registry, {:watermark, name, version}}}

  @doc """
  Reports that everything up to `position` is acknowledged. `caught_up?` says
  that nothing else is in flight, so that no later report has to be expected.

  A message. It does not wait, and does not fail if there is nobody to take it.
  """
  def report(%{name: name, version: version}, position, occurred_at, caught_up?) do
    case GenServer.whereis(via_tuple(name, version)) do
      nil -> :ok
      pid -> send(pid, {:position, position, occurred_at, caught_up?})
    end

    :ok
  end

  @doc """
  Returns once no write is running and none is outstanding. What was written is
  forgotten, so that a projection that starts over is recorded from the start.

  For a stopped projection: nothing reports a position to it any more.
  """
  def settle(%{name: name, version: version}) do
    GenServer.call(via_tuple(name, version), :settle, :infinity)
  catch
    # Not running, or it ended meanwhile. Either way it writes nothing now.
    :exit, _reason -> :ok
  end

  @impl GenServer
  def init(opts) do
    case Scriba.Position.resolve_repo(opts, Keyword.fetch!(opts, :target)) do
      nil ->
        :ignore

      repo ->
        state = %__MODULE__{
          repo: repo,
          projection: %{
            name: Keyword.fetch!(opts, :name),
            version: Keyword.fetch!(opts, :version)
          },
          lag_interval: Keyword.get(opts, :lag_interval, @default_lag_interval)
        }

        schedule_lag_tick(state)
        {:ok, state}
    end
  end

  @impl GenServer
  def handle_call(:settle, _from, state) do
    # Whatever was reported before has been handled by now.
    {:reply, :ok, %{state | written: 0, attempted_at: nil}}
  end

  @impl GenServer
  def handle_info({:position, position, occurred_at, caught_up?}, state) do
    {position, occurred_at, caught_up?} = newest({position, occurred_at, caught_up?})

    # Throttled while events are in flight, immediate once they are not: the
    # last position of a catch-up would otherwise stay unwritten for as long as
    # the projection is idle.
    if position > state.written and (caught_up? or due?(state)),
      do: {:noreply, write(state, position, occurred_at)},
      else: {:noreply, state}
  end

  def handle_info(:lag_tick, state) do
    state = report_lag(state)
    schedule_lag_tick(state)
    {:noreply, state}
  end

  # A late answer to a call that was given up.
  def handle_info(_other, state), do: {:noreply, state}

  # Reports pile up while a query runs. Only the furthest one matters. It need
  # not be the last: a replacement producer starts again from further back.
  defp newest({position, _, _} = report) do
    receive do
      {:position, later, occurred_at, caught_up?} when later >= position ->
        newest({later, occurred_at, caught_up?})

      {:position, _, _, _} ->
        newest(report)
    after
      0 -> report
    end
  end

  defp due?(%{attempted_at: nil}), do: true
  defp due?(%{attempted_at: at}), do: now() - at >= @write_interval

  defp write(%{repo: repo, projection: projection} = state, position, occurred_at) do
    state = %{state | attempted_at: now()}

    case Watermark.best_effort(fn -> Watermark.put(repo, projection, position, occurred_at) end) do
      {:ok, :ok} -> succeeded(%{state | written: position}, :writable)
      {:error, failure} -> failed(state, :writable, failure)
    end
  end

  # After the work, not before it: a read that takes longer than the interval
  # does not leave a tick waiting behind it.
  defp schedule_lag_tick(%{lag_interval: interval}) when interval in [0, nil], do: :ok

  defp schedule_lag_tick(%{lag_interval: interval}) do
    Process.send_after(self(), :lag_tick, interval)
    :ok
  end

  defp report_lag(%{repo: repo, projection: projection} = state) do
    case Watermark.best_effort(fn -> Watermark.get(repo, projection) end) do
      {:ok, watermark} ->
        emit_lag(watermark, projection)
        succeeded(state, :readable)

      {:error, failure} ->
        failed(state, :readable, failure)
    end
  end

  defp emit_lag(%{position: position, occurred_at: %DateTime{} = at}, projection) do
    with {:ok, status} <- status(projection) do
      lag_ms = DateTime.utc_now() |> DateTime.diff(at, :millisecond) |> max(0)

      :telemetry.execute(
        [:scriba, :projection, :lag],
        %{lag_ms: lag_ms, watermark: position},
        %{projection: projection, status: status}
      )
    end
  end

  # Nothing is committed yet, or the event had no timestamp. A lag of zero would
  # read as caught up.
  defp emit_lag(_no_lag_to_report, _projection), do: :ok

  defp status(%{name: name, version: version}) do
    case Watermark.best_effort(fn -> Coordinator.get_status(name, version, @status_timeout) end) do
      {:ok, {:ok, %{state: status}}} -> {:ok, status}
      _no_answer -> :error
    end
  end

  # Logged when it changes, not every time: an outage would repeat the same line
  # for as long as it lasts.
  defp succeeded(state, what) do
    unless Map.fetch!(state, what),
      do: Logger.info("Scriba can #{describe(what)} again for #{label(state)}")

    Map.replace!(state, what, true)
  end

  defp failed(state, what, failure) do
    if Map.fetch!(state, what) do
      Logger.warning(
        "Scriba could not #{describe(what)} for #{label(state)}: " <>
          Watermark.format_failure(failure)
      )
    end

    Map.replace!(state, what, false)
  end

  defp describe(:writable), do: "persist the watermark"
  defp describe(:readable), do: "read the watermark for lag reporting"

  defp label(%{projection: %{name: name, version: version}}), do: "#{name} v#{version}"

  defp now, do: System.monotonic_time(:millisecond)
end
