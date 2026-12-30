defmodule Scriba.Test.RequeueingSource do
  @moduledoc """
  A source that breaks the duty `Scriba.Source` gives it after a failure.

  It puts failed events back in its queue and sends them again from the same
  producer, instead of starting over from a new one. A projection cannot tell
  what such a source left out, so it has to stand still rather than commit.

  Takes `:events`. With `pause: :refuse`, `pause/1` returns an error, and with
  `pause: :raise` it raises; either way the source goes on sending.
  """

  @behaviour Scriba.Source
  @behaviour Broadway.Acknowledger

  use GenStage

  @impl Scriba.Source
  def child_spec(opts), do: %{id: __MODULE__, start: {__MODULE__, :start_link, [opts]}}

  @impl Scriba.Source
  def start_link(opts), do: GenStage.start_link(__MODULE__, opts)

  # Asked of the process, because that is all this callback is given.
  @impl Scriba.Source
  def pause(pid) do
    case GenStage.call(pid, :pause) do
      :raise -> raise "this source cannot pause"
      answer -> answer
    end
  end

  @impl Scriba.Source
  def resume(pid) do
    send(pid, :resume)
    :ok
  end

  @impl GenStage
  def init(opts) do
    on_pause = Keyword.get(opts, :pause, :ok)
    {:producer, %{queue: opts[:events], demand: 0, paused: false, on_pause: on_pause}}
  end

  @impl GenStage
  def handle_demand(demand, state), do: send_events(%{state | demand: state.demand + demand})

  @impl GenStage
  def handle_call(:pause, _from, %{on_pause: :ok} = state),
    do: {:reply, :ok, [], %{state | paused: true}}

  def handle_call(:pause, _from, %{on_pause: :refuse} = state),
    do: {:reply, {:error, :unsupported}, [], state}

  def handle_call(:pause, _from, %{on_pause: :raise} = state), do: {:reply, :raise, [], state}

  @impl GenStage
  def handle_info({:requeue, events}, state) do
    send_events(%{state | queue: Enum.sort_by(events ++ state.queue, & &1.position)})
  end

  def handle_info(:resume, state), do: send_events(%{state | paused: false})
  def handle_info(_other, state), do: {:noreply, [], state}

  @impl Broadway.Acknowledger
  def ack(producer, _successful, failed) do
    events = for %{acknowledger: {_module, _ref, event}} <- failed, do: event
    # Not at once, so that a source that never stops does not fill the log.
    if events != [], do: Process.send_after(producer, {:requeue, events}, 5)
    :ok
  end

  defp send_events(%{paused: true} = state), do: {:noreply, [], state}

  defp send_events(state) do
    {now, later} = Enum.split(state.queue, state.demand)

    messages =
      for event <- now,
          do: %Broadway.Message{data: event, acknowledger: {__MODULE__, self(), event}}

    {:noreply, messages, %{state | queue: later, demand: state.demand - length(now)}}
  end
end
