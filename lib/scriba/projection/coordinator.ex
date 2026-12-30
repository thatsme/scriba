defmodule Scriba.Projection.Coordinator do
  @moduledoc false

  @behaviour :gen_statem

  require Logger

  alias Scriba.Circuit
  alias Scriba.Delivery
  alias Scriba.Projection.Pipeline
  alias Scriba.Watermark

  defstruct [
    :name,
    :version,
    :source_spec,
    :target_spec,
    :parallelism,
    :handler,
    :supervisor_pid,
    :pipeline_pid,
    :pipeline_ref,
    :repo,
    :lag_interval,
    :replay_grace,
    # Monitors of the processes that hold events between producer and commit,
    # and the Pipeline they belong to.
    workers_of: nil,
    worker_refs: %{},
    # Why one of them died and in which delivery, from its DOWN until the
    # Pipeline is replaced.
    lost: nil,
    # Tracks whether the `:initializing → :running` transition has fired
    # the `[:scriba, :projection, :started]` telemetry event yet. Pipeline
    # DOWN → re-initializing → re-running cycles MUST NOT re-emit
    # `:started` — operators read it as "projection came up for the first
    # time," not "Pipeline restarted." Coordinator crash resets the flag
    # to false via init/1, which is the correct semantic (the projection
    # was effectively restarted from the operator's perspective).
    started: false,
    # Set when the Pipeline reports a structural commit failure. Kept in data
    # rather than inferred, so `Scriba.info/2` can name the cause and not just
    # the state.
    halt_reason: nil,
    # Where to go once a replacement Pipeline has been monitored. A Pipeline
    # that dies is re-monitored through :initializing, and the state it was
    # lost from is not always the one to come back to: `:running` is, but a
    # pause has to be reapplied to the new producer, and a halt has to be
    # preserved rather than cleared by a restart nobody asked for. Reset to
    # `:running` once honoured.
    ready_state: :running,
    # Whether the last lag tick could read the watermark. Starts true so that
    # the first failure is logged; see watermark_unreadable/2.
    watermark_readable: true,
    # The monitor of the lag read that is running.
    lag_reader: nil
  ]

  # Used only for the one-shot pipeline-pid lookup re-arm (see :state_timeout
  # handler below). Do NOT reach for :state_timeout when adding periodic
  # timers — the lag tick below is one, and :state_timeout is reset by
  # every event in the state and silently stops firing under load. Use
  # Process.send_after(self(), :tick, interval) self-messages instead.
  # See SCRIBA_ARCHITECTURE.md §7.5 for the rationale.
  @poll_interval 50

  # How often [:scriba, :projection, :lag] fires. Lag is a trend, not an
  # instant: alerting on it means "behind for a while", so a five-second
  # cadence carries the signal at a fraction of the query cost of a tighter
  # one. `lag_interval: 0` turns it off.
  @default_lag_interval 5_000

  # How long a source may take, on top of the backoff, to begin a new delivery
  # after a failure. The pipeline adds what the source says it can need to
  # react at all; see `reaction_time/0` in Scriba.Source.Commanded.
  @default_replay_grace 30_000

  # A Pipeline that dies as a whole takes its processes with it, and their DOWN
  # messages arrive first. This is how long to wait for the Pipeline's own.
  @worker_down_settle 50

  ## Public API

  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    version = Keyword.fetch!(opts, :version)
    :gen_statem.start_link(via_tuple(name, version), __MODULE__, opts, [])
  end

  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      restart: :permanent,
      type: :worker
    }
  end

  def via_tuple(name, version) do
    {:via, Registry, {Scriba.Registry, {:coordinator, name, version}}}
  end

  @doc """
  Reports a structural commit failure, moving the projection to `:halted`.

  Called by the Pipeline. Asynchronous on purpose: the Pipeline is inside
  `handle_batch/4` on a Broadway batch-processor process, and a synchronous
  call would let a slow or wedged Coordinator block the batcher.

  Halting is terminal. Recovery is fixing the schema or permission and
  restarting the projection, which is a deliberate human step — see
  `Scriba.Failure` for why neither replaying nor dead-lettering is safe here.
  """
  def halt(name, version, reason) do
    :gen_statem.cast(via_tuple(name, version), {:halt, reason})
  end

  @doc """
  Tells the Coordinator that a delivery failed and `producer` has to be replaced
  within `delay` plus a grace period.
  """
  def expect_replay(name, version, producer, delay) do
    :gen_statem.cast(via_tuple(name, version), {:expect_replay, producer, delay})
  end

  @doc """
  Tells the Coordinator which processes of `pipeline` hold events. It monitors
  them, and then sets `flag` to let them call handlers.
  """
  def watch_workers(name, version, pipeline, workers, flag) do
    :gen_statem.cast(via_tuple(name, version), {:watch_workers, pipeline, workers, flag})
  end

  @doc "Answers the workers that wait for `flag`: `:watched`, or `:refused`."
  def release_workers(flag, :watched), do: :atomics.put(flag, 1, 1)
  def release_workers(flag, :refused), do: :atomics.put(flag, 1, 2)

  @doc "What `release_workers/2` answered, or `:not_yet`."
  def workers_released(flag) do
    case :atomics.get(flag, 1) do
      0 -> :not_yet
      1 -> :watched
      2 -> :refused
    end
  end

  def pause(name, version), do: :gen_statem.call(via_tuple(name, version), :pause)
  def resume(name, version), do: :gen_statem.call(via_tuple(name, version), :resume)
  def stop(name, version), do: :gen_statem.call(via_tuple(name, version), :stop)

  def state(name, version) do
    case Registry.lookup(Scriba.Registry, {:coordinator, name, version}) do
      [{pid, _}] ->
        {state_name, _data} = :sys.get_state(pid)
        state_name

      [] ->
        raise "coordinator not found for #{inspect({name, version})}"
    end
  end

  @doc """
  Returns `{:ok, %{state, name, version, source, target, repo, halt_reason}}` for the running
  Coordinator, or `{:error, :not_found}` if no Coordinator is registered
  for `(name, version)`.

  Synchronous gen_statem call (preferred over `:sys.get_state/1` because it
  serializes through the state-machine's normal event loop and reflects
  any in-flight transitions consistently).
  """
  def get_status(name, version) do
    case Registry.lookup(Scriba.Registry, {:coordinator, name, version}) do
      [{_pid, _}] ->
        {:ok, :gen_statem.call(via_tuple(name, version), :get_status)}

      [] ->
        {:error, :not_found}
    end
  end

  ## gen_statem callbacks

  @impl :gen_statem
  def callback_mode, do: [:handle_event_function, :state_enter]

  @impl :gen_statem
  def init(opts) do
    target_spec = Keyword.fetch!(opts, :target)

    data = %__MODULE__{
      name: Keyword.fetch!(opts, :name),
      version: Keyword.fetch!(opts, :version),
      source_spec: Keyword.fetch!(opts, :source),
      target_spec: target_spec,
      parallelism: Keyword.fetch!(opts, :parallelism),
      handler: Keyword.fetch!(opts, :handler),
      supervisor_pid: Keyword.fetch!(opts, :supervisor_pid),
      repo: Scriba.Position.resolve_repo(opts, target_spec),
      lag_interval: Keyword.get(opts, :lag_interval, @default_lag_interval),
      replay_grace: Keyword.get(opts, :replay_grace, @default_replay_grace)
    }

    schedule_lag_tick(data)

    # Initialize the position cache once per Coordinator-process lifetime.
    # The wipe-then-preload runs here (not on every :running enter) so that
    # pause→resume preserves the cache that source-side dedup depends on.
    # Coordinator crash → init/1 re-runs → cache is wiped and reloaded from
    # Postgres, which is the crash-recovery semantic we want.
    Scriba.Position.init_cache(data.name, data.version, repo: data.repo)

    # A new Coordinator is a new start: any halt is over. The Pipeline that
    # recorded it was taken down before this process was started.
    Delivery.reset(data.name, data.version)
    Circuit.clear_losses(data.name, data.version)

    # Start in :initializing. Coordinator polls for the Pipeline's
    # registration via the @poll_interval state_timeout. Once the Pipeline
    # (specifically its Broadway producer) is registered and monitored, we
    # transition to :running. This means :running is an honest "Pipeline is
    # live and the source is reachable" — pause/resume can rely on the
    # producer pid being available without checking for nil.
    {:ok, :initializing, data, [{:next_event, :internal, :try_monitor}]}
  end

  ## :enter handlers — required by :state_enter callback mode

  @impl :gen_statem
  def handle_event(:enter, _from, :initializing, _data), do: :keep_state_and_data
  def handle_event(:enter, _from, :running, _data), do: :keep_state_and_data
  def handle_event(:enter, _from, :paused, _data), do: :keep_state_and_data
  def handle_event(:enter, _from, :draining, _data), do: :keep_state_and_data
  def handle_event(:enter, _from, :halted, _data), do: :keep_state_and_data

  def handle_event(:enter, _from, :stopped, data) do
    # Permanent stop — clean up this projection's rows in the shared cache.
    # Crash-driven Coordinator restarts are covered by init_cache/3's
    # wipe-on-entry; this drop matters for projections the user explicitly
    # stops and never restarts.
    Scriba.Position.drop_cache(data.name, data.version)
    Delivery.reset(data.name, data.version)
    :keep_state_and_data
  end

  ## :initializing — poll until the Pipeline (and its producer) are up

  def handle_event(:internal, :try_monitor, :initializing, data) do
    transition_from_initializing(data)
  end

  def handle_event(:state_timeout, :try_monitor, :initializing, data) do
    transition_from_initializing(data)
  end

  ## Halt — structural commit failure reported by the Pipeline
  #
  # Before this existed, a halted projection was loud exactly once (telemetry
  # plus a log line at the instant it happened) and invisible from then on:
  # `Scriba.info/2` read `:running` for a projection that would never move
  # again. Anyone not subscribed to telemetry at that moment had a stopped
  # projection and no way to see it — the same silent-stall shape the halt
  # path exists to replace, one level up.

  def handle_event(:cast, {:halt, _reason}, :halted, _data) do
    # Already halted. The Pipeline can report repeatedly — a source that
    # redelivers will re-present the same batch — and the first reason is the
    # one worth keeping.
    :keep_state_and_data
  end

  def handle_event(:cast, {:halt, reason}, _state, data) do
    {:next_state, :halted, %{data | halt_reason: reason}}
  end

  ## Lifecycle commands — valid combos
  #
  # Pause: signal source to stop yielding, emit telemetry, transition.
  # Resume: signal source to start yielding, emit telemetry, transition.
  # The source signal is asynchronous send/2 — pause/2 returns :ok as soon
  # as the signal is in the source's mailbox. In-flight events already in
  # the Pipeline processors or batchers continue through their commit
  # lifecycle. See Scriba.Source moduledoc "Pause semantics" for details.

  def handle_event({:call, from}, :pause, :running, data) do
    {source_module, _source_opts} = data.source_spec

    case Pipeline.get_producer_pid(data.name, data.version) do
      nil ->
        # Should not happen — :running means ensure_monitored succeeded —
        # but defensive: if the producer disappeared (e.g. Pipeline died
        # since our last monitor check), surface as :invalid_state.
        {:keep_state_and_data, [{:reply, from, {:error, {:invalid_state, :running}}}]}

      producer_pid ->
        :ok = source_module.pause(producer_pid)

        :telemetry.execute(
          [:scriba, :projection, :paused],
          %{system_time: System.system_time()},
          %{projection: %{name: data.name, version: data.version}}
        )

        {:next_state, :paused, data, [{:reply, from, :ok}]}
    end
  end

  def handle_event({:call, from}, :resume, :paused, data) do
    {source_module, _source_opts} = data.source_spec

    case Pipeline.get_producer_pid(data.name, data.version) do
      nil ->
        {:keep_state_and_data, [{:reply, from, {:error, {:invalid_state, :paused}}}]}

      producer_pid ->
        :ok = source_module.resume(producer_pid)

        :telemetry.execute(
          [:scriba, :projection, :resumed],
          %{system_time: System.system_time()},
          %{projection: %{name: data.name, version: data.version}}
        )

        {:next_state, :running, data, [{:reply, from, :ok}]}
    end
  end

  def handle_event({:call, from}, :stop, :running, data) do
    new_data = demonitor_pipeline(data)

    {:next_state, :draining, %{new_data | pipeline_pid: nil},
     [{:next_event, :internal, {:complete_drain, from}}]}
  end

  def handle_event({:call, from}, :stop, :halted, data) do
    # A halted projection still has a live Pipeline — halting stops
    # acknowledging, it does not tear anything down — so stopping it is the
    # same shutdown the :paused path performs. This is the operator's exit
    # from :halted once the underlying schema or permission is fixed.
    new_data = demonitor_pipeline(data)
    _ = Supervisor.terminate_child(data.supervisor_pid, Pipeline)

    {:next_state, :stopped, %{new_data | pipeline_pid: nil}, [{:reply, from, :ok}]}
  end

  def handle_event({:call, from}, :stop, :paused, data) do
    # Pause keeps the Pipeline alive — :paused →
    # :stopped must terminate it. Skip the :draining state; the source
    # is already paused so no new events are entering, and the Pipeline
    # supervisor's shutdown will drain whatever's in-flight as it
    # terminates Broadway.
    new_data = demonitor_pipeline(data)
    _ = Supervisor.terminate_child(data.supervisor_pid, Pipeline)

    {:next_state, :stopped, %{new_data | pipeline_pid: nil}, [{:reply, from, :ok}]}
  end

  ## :draining: synchronous pipeline shutdown, then :stopped

  def handle_event(:internal, {:complete_drain, from}, :draining, data) do
    _ = Supervisor.terminate_child(data.supervisor_pid, Pipeline)
    {:next_state, :stopped, data, [{:reply, from, :ok}]}
  end

  ## A lag read ended

  def handle_event(:info, {:DOWN, ref, :process, _, reason}, state, %{lag_reader: ref} = data) do
    {:keep_state, emit_lag(%{data | lag_reader: nil}, state, Watermark.task_result(reason))}
  end

  ## Pipeline DOWN — observation only; rest_for_one will restart it
  #
  # On Pipeline death, transition back to :initializing so the state
  # machine honestly reflects "Pipeline is being respawned." The
  # @poll_interval state_timeout pattern in :initializing waits for the
  # new Pipeline (and its producer) to register.

  # `:paused` and `:halted` keep a live Pipeline too — a pause stops the
  # producer yielding and a halt stops the projection acknowledging, neither
  # tears anything down — so all three states can lose one, and all three have
  # to re-monitor. Dropping the DOWN instead left the Coordinator holding a
  # dead reference that matched no later DOWN, beside a Pipeline it had
  # stopped watching for good.
  #
  # Which state to come back to is the part that differs, and `ready_state`
  # carries it: a pause has to be reapplied to the replacement producer, which
  # starts unpaused, and a halt has to survive a restart the operator did not
  # ask for and has not fixed the cause of.
  def handle_event(
        :info,
        {:DOWN, ref, :process, pid, _reason},
        state,
        %{pipeline_ref: ref} = data
      )
      when state in [:running, :paused, :halted] do
    data =
      if data.workers_of == pid,
        do: %{demonitor_workers(data) | workers_of: pid},
        else: data

    {:next_state, :initializing,
     %{data | pipeline_pid: nil, pipeline_ref: nil, ready_state: state},
     [{:next_event, :internal, :try_monitor}]}
  end

  ## A processor, batcher or batch processor DOWN
  #
  # Broadway replaces the process, but not the events it held: the producer
  # does not know they are gone and will not send them again. Whatever comes
  # after them is held back, and if nothing does, the projection waits for
  # ever. So the whole Pipeline is replaced, which makes the source start over
  # from what it last had acknowledged.
  def handle_event(:cast, {:watch_workers, pipeline, workers, flag}, _state, data) do
    data = demonitor_workers(data)
    refs = Map.new(workers, &{Process.monitor(&1), &1})
    # Only now may a handler run: whatever it does to its process is seen.
    release_workers(flag, :watched)
    {:keep_state, %{data | workers_of: pipeline, worker_refs: refs}}
  end

  def handle_event(:info, {:DOWN, ref, :process, _pid, reason}, state, data)
      when state in [:initializing, :running, :paused] and is_map_key(data.worker_refs, ref) do
    # One restart covers all of them, but the first to go is not always the one
    # that says why: Broadway takes the others down with `:shutdown`.
    lost =
      case data.lost do
        nil ->
          Process.send_after(self(), {:replace_pipeline, data.workers_of}, @worker_down_settle)
          {reason, Delivery.last(data.name, data.version)}

        {first, delivery} when first in [:shutdown, :noproc] ->
          {reason, delivery}

        already_known ->
          already_known
      end

    {:keep_state, %{data | lost: lost, worker_refs: Map.delete(data.worker_refs, ref)}}
  end

  def handle_event(:info, {:replace_pipeline, pid}, state, %{workers_of: pid} = data)
      when state in [:initializing, :running, :paused] and data.lost != nil do
    {reason, delivery} = data.lost
    data = %{demonitor_workers(data) | workers_of: pid}

    # A failure may have ended the delivery first, and the next one may have
    # begun since. That one ends here too: its processes are not watched.
    found_first? = delivery == nil or Delivery.fail(data.name, data.version, delivery) != :already
    Delivery.fail(data.name, data.version)

    case count_loss(reason, data) do
      :halt ->
        halt(
          {:pipeline_process_lost, reason},
          "pipeline process lost repeatedly",
          "A pipeline process died (#{inspect(reason)}) again and again, and no cursor " <>
            "moved in between. An event whose handler kills its own process does this. " <>
            "Fix the cause and restart the projection.",
          data
        )

      :continue ->
        delay = restart_delay(reason, found_first?, data)
        Process.send_after(self(), {:stop_pipeline, pid}, delay)
        {:keep_state, data}
    end
  end

  def handle_event(:info, {:stop_pipeline, pid}, state, %{workers_of: pid})
      when state in [:initializing, :running, :paused] do
    # Stopped, not killed: its processes have to release their names before a
    # replacement can start. Stopped by exit, not through the supervisor, so
    # that it counts against the restart budget. Not waited for; the DOWN of
    # the Pipeline says when it is gone.
    spawn(fn ->
      try do
        Broadway.stop(pid, :shutdown, :infinity)
      catch
        :exit, _already_gone -> :ok
      end
    end)

    :keep_state_and_data
  end

  # The Pipeline went down, or the projection was stopped or halted, meanwhile.
  def handle_event(:info, {:stop_pipeline, _pid}, _state, _data), do: :keep_state_and_data

  def handle_event(:info, {:replace_pipeline, _pid}, _state, _data), do: :keep_state_and_data

  ## A source that does not replay
  #
  # After a failure nothing more from that producer is committed. A source that
  # goes on sending from it would leave the projection standing still for good,
  # so the projection halts and says why.
  def handle_event(:cast, {:expect_replay, producer, delay}, _state, data) do
    # Nothing more from this producer will be committed, so it need not send
    # any more. A source that starts over dies with the pause; one that does not
    # would otherwise send the same events round and round.
    pause_failed_producer(producer, data)
    Process.send_after(self(), {:check_replay, producer}, delay + data.replay_grace)
    :keep_state_and_data
  end

  def handle_event(:info, {:check_replay, producer}, state, data)
      when state in [:running, :paused] do
    if Process.alive?(producer) and Delivery.failed_from?(data.name, data.version, producer) do
      {source_module, _source_opts} = data.source_spec

      halt(
        {:source_did_not_replay, source_module},
        "source did not replay",
        "After a failed batch, #{inspect(source_module)} did not start again from what was " <>
          "last acknowledged, so no later event can be committed safely. Restart the " <>
          "projection to continue; see the duty after a failure in Scriba.Source.",
        data
      )
    else
      :keep_state_and_data
    end
  end

  def handle_event(:info, {:check_replay, _producer}, _state, _data), do: :keep_state_and_data

  # Any other state deliberately has no Pipeline to mourn: `:stopped` and
  # `:draining` took it down themselves, and `:initializing` has not got one
  # yet.
  def handle_event(:info, {:DOWN, _ref, _, _, _}, _state, _data),
    do: :keep_state_and_data

  ## Status query (used by Scriba.info/2)

  def handle_event({:call, from}, :get_status, state, data) do
    status = %{
      state: state,
      name: data.name,
      version: data.version,
      source: data.source_spec,
      target: data.target_spec,
      repo: data.repo,
      halt_reason: data.halt_reason
    }

    {:keep_state_and_data, [{:reply, from, status}]}
  end

  ## Catch-all for invalid command/state combos
  #
  # The thirteen cases this covers:
  #   pause from :initializing | :paused | :stopped | :draining | :halted
  #   resume from :initializing | :running | :stopped | :draining | :halted
  #   stop from :initializing | :stopped | :draining
  #
  # Uniform error shape: {:error, {:invalid_state, state}}. Inner atom
  # tells operators which state caused the rejection — different states
  # call for different remediations (retry once initialized vs already
  # paused vs terminal).

  def handle_event({:call, from}, cmd, state, _data) when cmd in [:pause, :resume, :stop] do
    {:keep_state_and_data, [{:reply, from, {:error, {:invalid_state, state}}}]}
  end

  ## Lag reporting

  # Self-message, not :state_timeout. A state_timeout is reset by every event
  # in that state, so under load — exactly when lag matters — it would be
  # pushed back indefinitely and silently stop firing. §7.5.
  def handle_event(:info, :scriba_lag_tick, _state, data) do
    schedule_lag_tick(data)

    {:keep_state, read_lag(data)}
  end

  defp schedule_lag_tick(%{lag_interval: interval}) when interval in [0, nil], do: :ok

  defp schedule_lag_tick(%{lag_interval: interval}) do
    Process.send_after(self(), :scriba_lag_tick, interval)
    :ok
  end

  # Reading the watermark is a database round-trip on a timer, and may neither
  # take the Coordinator down nor keep it waiting: a process that is lost
  # meanwhile would be attributed to the wrong delivery. So it is read in a
  # process of its own. A tick that finds the previous read still running does
  # nothing.
  #
  # No event is emitted before the projection has committed anything. A lag
  # of zero and "nothing to report yet" are different statements, and a
  # measurement that conflates them would read as caught-up.
  defp read_lag(%{repo: nil} = data), do: data
  defp read_lag(%{lag_reader: reader} = data) when is_reference(reader), do: data

  defp read_lag(%{repo: repo} = data) do
    projection = %{name: data.name, version: data.version}
    {_pid, reader} = Watermark.start_task(fn -> Watermark.get(repo, projection) end)
    %{data | lag_reader: reader}
  end

  defp emit_lag(data, state, result) do
    case result do
      {:ok, watermark} ->
        execute_lag(watermark, %{name: data.name, version: data.version}, state)
        watermark_readable(data)

      {:error, failure} ->
        watermark_unreadable(data, failure)
    end
  end

  defp execute_lag(%{position: position, occurred_at: %DateTime{} = at}, projection, state) do
    lag_ms = DateTime.utc_now() |> DateTime.diff(at, :millisecond) |> max(0)

    :telemetry.execute(
      [:scriba, :projection, :lag],
      %{lag_ms: lag_ms, watermark: position},
      %{projection: projection, status: state}
    )
  end

  defp execute_lag(_no_lag_to_report, _projection, _state), do: :ok

  # Logged when it changes, not on every tick: swallowing a failure would hide
  # a misconfigured repo forever, and repeating it every five seconds would
  # bury the line that says when the trouble started.
  defp watermark_readable(%{watermark_readable: true} = data), do: data

  defp watermark_readable(data) do
    Logger.info(
      "Scriba can read the watermark for lag reporting again for #{data.name} v#{data.version}"
    )

    %{data | watermark_readable: true}
  end

  defp watermark_unreadable(%{watermark_readable: false} = data, _failure), do: data

  defp watermark_unreadable(data, failure) do
    Logger.warning(
      "Scriba could not read the watermark for lag reporting for " <>
        "#{data.name} v#{data.version}: #{Watermark.format_failure(failure)}"
    )

    %{data | watermark_readable: false}
  end

  ## Helpers

  # A halt the Coordinator decides on. The other kind is reported to it: see
  # halt/3.
  defp halt(reason, label, explanation, data) do
    Delivery.halt(data.name, data.version)

    :telemetry.execute(
      [:scriba, :projection, :halted],
      %{system_time: System.system_time()},
      %{projection: %{name: data.name, version: data.version}, reason: reason, failure: label}
    )

    Logger.error("Scriba projection #{data.name} v#{data.version} halted. #{explanation}")
    {:next_state, :halted, %{data | halt_reason: reason}}
  end

  # `:shutdown` alone is Broadway restarting its own processes, which it does
  # when a producer was replaced three times within a second. The producer went
  # with them, so the source has started over and no event is stranded.
  #
  # `:noproc` is a process that was gone before it was monitored. No handler ran
  # before that, so no event was lost with it either. Its replacement is not
  # watched, which is why the Pipeline is replaced all the same.
  defp count_loss(reason, _data) when reason in [:shutdown, :noproc], do: :continue
  defp count_loss(_reason, data), do: Circuit.record_loss(data.name, data.version)

  defp restart_delay(reason, _found_first?, _data) when reason in [:shutdown, :noproc], do: 0

  # A failure ended the delivery before the process was found dead. It has been
  # reported, and its backoff step taken.
  defp restart_delay(_reason, false, data), do: Circuit.current_delay(data.name, data.version)

  defp restart_delay(reason, true, data) do
    delay = Circuit.record_transient(data.name, data.version)

    :telemetry.execute(
      [:scriba, :projection, :pipeline_process_lost],
      %{system_time: System.system_time(), restart_in_ms: delay},
      %{projection: %{name: data.name, version: data.version}, reason: reason}
    )

    Logger.warning(
      "Scriba projection #{data.name} v#{data.version} lost a pipeline process " <>
        "(#{inspect(reason)}). Restarting the pipeline in #{delay} ms."
    )

    delay
  end

  # The source is the user's code, and this runs in the process the projection's
  # state lives in. A source that does not pause costs work, not events: what it
  # goes on sending is held back until the check for a replay settles it.
  defp pause_failed_producer(producer, data) do
    {source_module, _source_opts} = data.source_spec

    try do
      source_module.pause(producer)
    catch
      kind, reason -> {kind, reason}
    end
    |> case do
      :ok ->
        :ok

      other ->
        Logger.warning(
          "Scriba projection #{data.name} v#{data.version}: #{inspect(source_module)}.pause/1 " <>
            "did not return :ok after a failed batch: #{inspect(other)}"
        )
    end
  end

  # Exactly once per Coordinator-process lifetime: a Pipeline that goes DOWN
  # and is re-monitored does not re-fire. See defstruct for the rationale.
  defp emit_started_once(%{started: true} = data), do: data

  defp emit_started_once(data) do
    :telemetry.execute(
      [:scriba, :projection, :started],
      %{system_time: System.system_time()},
      %{projection: %{name: data.name, version: data.version}}
    )

    %{data | started: true}
  end

  defp transition_from_initializing(data) do
    case ensure_monitored(data) do
      {:ok, new_data} ->
        ready(emit_started_once(new_data))

      :pending ->
        {:keep_state, data, [{:state_timeout, @poll_interval, :try_monitor}]}
    end
  end

  # Where a newly monitored Pipeline lands.
  defp ready(%{ready_state: :running} = data), do: {:next_state, :running, data}

  # A halt outlives the Pipeline that reported it. The cause is a schema or a
  # permission, so a replacement Pipeline meets exactly the same wall and
  # would halt again on its first batch; coming back `:running` in the
  # meantime would report progress that is not happening. `halt_reason` is
  # already in data and stays there.
  defp ready(%{ready_state: :halted} = data) do
    {:next_state, :halted, %{data | ready_state: :running}}
  end

  # A pause lives in the producer, and this producer is a new one, so the
  # instruction has to be reapplied before the state can honestly say
  # `:paused`.
  defp ready(%{ready_state: :paused} = data) do
    {source_module, _source_opts} = data.source_spec

    case Pipeline.get_producer_pid(data.name, data.version) do
      nil ->
        # Registered a moment ago in ensure_monitored/1 and gone again. Go
        # round rather than report a pause that was never applied.
        {:keep_state, data, [{:state_timeout, @poll_interval, :try_monitor}]}

      producer_pid ->
        :ok = source_module.pause(producer_pid)

        # No `[:scriba, :projection, :paused]` here: the projection is not
        # entering a pause, it is restoring one that never ended, and an
        # operator counting those events should not see a second.
        {:next_state, :paused, %{data | ready_state: :running}}
    end
  end

  defp ensure_monitored(%{pipeline_ref: ref} = data) when is_reference(ref) do
    {:ok, data}
  end

  defp ensure_monitored(data) do
    # We need BOTH the Pipeline supervisor pid AND the Broadway producer
    # registered. The producer is what pause/resume signals go to; without
    # it, transitioning to :running would be a lie.
    #
    # And its workers have to be watched. Until then no handler runs, and a
    # Pipeline stopped at that point would wait for handlers that wait for us.
    with [{pid, _}] <- Registry.lookup(Scriba.Registry, {:pipeline, data.name, data.version}),
         true <- data.workers_of == pid,
         producer_pid when is_pid(producer_pid) <-
           Pipeline.get_producer_pid(data.name, data.version) do
      _ = producer_pid
      ref = Process.monitor(pid)
      {:ok, %{data | pipeline_pid: pid, pipeline_ref: ref}}
    else
      _ -> :pending
    end
  end

  defp demonitor_pipeline(%{pipeline_ref: nil} = data), do: data

  defp demonitor_pipeline(%{pipeline_ref: ref} = data) do
    Process.demonitor(ref, [:flush])
    %{demonitor_workers(data) | pipeline_ref: nil}
  end

  defp demonitor_workers(data) do
    Enum.each(data.worker_refs, fn {ref, _pid} -> Process.demonitor(ref, [:flush]) end)
    %{data | workers_of: nil, worker_refs: %{}, lost: nil}
  end
end
