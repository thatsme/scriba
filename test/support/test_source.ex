defmodule Scriba.Test.Source do
  @moduledoc """
  In-memory `Scriba.Source` for fast tests and property-test harnesses.

  Behaves like a tiny Commanded subscription:

    * Holds a finite list of `%Scriba.Event{}` values.
    * On `start_link/1`, accepts an optional `:start_from` cursor; only
      events whose `position` is strictly greater than `start_from` are
      ever yielded by this source's instance.
    * Implements `Broadway.Acknowledger`; the source's `acked_cursor` is the
      position up to which every event it sent has been acknowledged.
    * After a failure it does what `Scriba.Source` asks of a source: this
      process ends, and its replacement sends everything unacknowledged again,
      in order. `Scriba.Test.RequeueingSource` is one that does not.
    * Otherwise the cursor dies with the source — mirroring Commanded's
      behaviour where tearing down a subscription forgets its cursor. To
      resume from a previous run, pass the previously-observed
      `acked_cursor/1` value as `:start_from` on the next `start_link/1`.

  ## Why a cursor

  Source-side dedup added a Pipeline-level dedup against the
  projection's per-stream cursors. To exercise it
  meaningfully, the source must be able to *not* replay events that the
  projection has already committed — same shape as Commanded resuming a
  named subscription from its acked position. The fixed `:start_from`
  + ack-driven cursor advance gives test harnesses control of that
  resume point.
  """

  @behaviour Scriba.Source
  @behaviour Broadway.Acknowledger

  use GenStage

  ## Source callbacks

  @impl Scriba.Source
  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      restart: :permanent,
      type: :worker
    }
  end

  @impl Scriba.Source
  def start_link(opts) do
    GenStage.start_link(__MODULE__, opts)
  end

  ## Public inspection API

  @doc """
  Returns the source's current `acked_cursor` — the position up to which
  everything has been acknowledged. Suitable for use as `:start_from` on a
  subsequent `start_link/1`.
  """
  @spec acked_cursor(GenServer.server()) :: non_neg_integer()
  def acked_cursor(source), do: GenStage.call(source, :acked_cursor)

  @doc """
  Returns the number of events still in the source's internal queue —
  events that the source could still yield on a future `handle_demand`.

  Useful for property tests that want to assert `:start_from` filtered
  the queue down to empty, without poking at GenStage internals (the
  Broadway ProducerStage wraps this state, so `:sys.get_state/1` would
  require digging through `.state.module_state.queue`).
  """
  @spec pending_count(GenServer.server()) :: non_neg_integer()
  def pending_count(source), do: GenStage.call(source, :pending_count)

  @doc """
  Whether the source is currently withholding events.

  A pause lives in the producer, so this is the only place that can say
  whether one is in force. The projection's own state is a separate claim,
  and the two disagreeing is precisely the failure worth testing for.
  """
  @spec paused?(GenServer.server()) :: boolean()
  def paused?(source), do: GenStage.call(source, :paused?)

  ## Pause/resume

  @impl Scriba.Source
  def pause(pid) do
    send(pid, :scriba_pause)
    :ok
  end

  @impl Scriba.Source
  def resume(pid) do
    send(pid, :scriba_resume)
    :ok
  end

  ## GenStage producer callbacks

  @impl GenStage
  def init(opts) do
    events = Keyword.get(opts, :events, [])
    start_from = Keyword.get(opts, :start_from, 0)

    # Filter events at init: anything at or below start_from is
    # considered "already acked by a prior incarnation" and never yielded.
    # A producer that ended to replay leaves behind what its successor has to
    # send. The key is the supervisor both run under, so nothing else finds it.
    {acked_cursor, queue} =
      :persistent_term.get(
        handover_key(),
        {start_from, Enum.filter(events, fn e -> e.position > start_from end)}
      )

    :persistent_term.erase(handover_key())

    state = %{
      queue: queue,
      # Sent and not yet covered by `acked_cursor`, oldest first.
      in_flight: :queue.new(),
      # Acknowledged ahead of an event that is still in flight.
      acked: MapSet.new(),
      acked_cursor: acked_cursor,
      # Pause state. While `paused: true`, handle_demand
      # accumulates demand into pending_demand and yields nothing. On
      # resume, the source drains pending_demand from the queue.
      paused: false,
      pending_demand: 0
    }

    {:producer, state}
  end

  @impl GenStage
  def handle_demand(demand, %{paused: true} = state) when demand > 0 do
    # Source is paused — record the demand for later. GenStage will not
    # invoke handle_demand again until we dispatch messages, so on resume
    # we must self-dispatch to drain this accumulated demand.
    {:noreply, [], %{state | pending_demand: state.pending_demand + demand}}
  end

  def handle_demand(demand, %{queue: queue} = state) when demand > 0 do
    {to_send, remaining} = Enum.split(queue, demand)
    emit(to_send, %{state | queue: remaining})
  end

  @impl GenStage
  def handle_call(:acked_cursor, _from, state) do
    {:reply, state.acked_cursor, [], state}
  end

  def handle_call(:paused?, _from, state) do
    {:reply, state.paused, [], state}
  end

  def handle_call(:pending_count, _from, state) do
    {:reply, length(state.queue), [], state}
  end

  @impl GenStage
  def handle_info({:acked, events}, state) do
    {:noreply, [], advance(%{state | acked: MapSet.union(state.acked, MapSet.new(events))})}
  end

  # What the real source does on a failed batch: wait as long as it was told
  # to, end, and let the replacement send again what was not acknowledged.
  def handle_info({:replay, delay}, state) do
    Process.sleep(delay)
    unacknowledged = :queue.to_list(state.in_flight) ++ state.queue
    :persistent_term.put(handover_key(), {state.acked_cursor, unacknowledged})
    {:stop, {:shutdown, :replay}, state}
  end

  def handle_info(:scriba_pause, state) do
    {:noreply, [], %{state | paused: true}}
  end

  def handle_info(:scriba_resume, %{queue: queue, pending_demand: demand} = state) do
    # Drain accumulated demand. If queue has fewer events than demand,
    # we yield what we have and leave the residual demand for GenStage to
    # re-invoke handle_demand later (which it will when more events would
    # be added — for a finite Test queue, that's "never," and the residual
    # demand is harmless).
    {to_send, remaining} = Enum.split(queue, demand)
    left = demand - length(to_send)
    emit(to_send, %{state | paused: false, queue: remaining, pending_demand: left})
  end

  def handle_info(_other, state), do: {:noreply, [], state}

  ## Acknowledger callback

  @impl Broadway.Acknowledger
  def ack(source_pid, successful, failed) do
    # Runs in a Broadway process, so it only sends.
    send(source_pid, {:acked, Enum.map(successful, &sent_event/1)})

    for %{status: status} <- failed do
      case status do
        # Behind an earlier failure, which has asked for the replay already.
        {:failed, {:scriba_held_back, _why}} -> :ok
        # Halted: a replay would only meet the same failure.
        {:failed, {:scriba_halt, _reason}} -> :ok
        {:failed, {:scriba_replay, _reason, delay}} -> send(source_pid, {:replay, delay})
      end
    end

    :ok
  end

  defp sent_event(%Broadway.Message{acknowledger: {_module, _ref, event}}), do: event

  ## Internals

  defp emit(events, state) do
    in_flight = Enum.reduce(events, state.in_flight, &:queue.in/2)
    {:noreply, Enum.map(events, &to_message(&1, self())), %{state | in_flight: in_flight}}
  end

  defp advance(state) do
    with {{:value, event}, rest} <- :queue.out(state.in_flight),
         true <- MapSet.member?(state.acked, event) do
      advance(%{
        state
        | in_flight: rest,
          acked: MapSet.delete(state.acked, event),
          acked_cursor: event.position
      })
    else
      _ -> state
    end
  end

  defp handover_key, do: {__MODULE__, hd(Process.get(:"$ancestors"))}

  defp to_message(%Scriba.Event{} = event, source_pid) do
    %Broadway.Message{
      data: event,
      # `acknowledger: {module, ack_ref, ack_data}`. ack_ref is the source
      # pid so ack/3 can report back to it, ack_data the event itself.
      acknowledger: {__MODULE__, source_pid, event}
    }
  end
end
