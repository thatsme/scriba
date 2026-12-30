defmodule Scriba.Test.BufferedEventStore do
  @moduledoc """
  An in-memory Commanded event store that honours `:buffer_size`.

  `Commanded.EventStore.Adapters.InMemory` has one event in flight per
  subscriber whatever the option says, and `Scriba.Test.Source` does not limit
  what is in flight. Neither can show what a buffer does to the events
  *behind* a failed one. With this adapter
  `Scriba.Source.Commanded` runs unchanged, with several batches in flight,
  against the rules a persistent subscription follows:

    * up to `:buffer_size` events are sent before an acknowledgement is
      needed (default 1);
    * an acknowledgement covers every earlier event, and counts only if it
      comes from the subscriber itself;
    * when the subscriber dies, the next one resumes after the last
      acknowledged event;
    * the subscription is a process of its own. When it dies, the subscriber is
      told nothing: it has to monitor that process.

  Only the `:all` stream can be subscribed to, and only from `:origin`.
  Snapshots, stream reads and transient subscriptions are not implemented.
  """

  @behaviour Commanded.EventStore.Adapter

  use GenServer

  alias Commanded.EventStore.RecordedEvent

  @impl Commanded.EventStore.Adapter
  def child_spec(application, _config) do
    name = Module.concat(application, BufferedEventStore)
    {:ok, [%{id: name, start: {__MODULE__, :start_link, [name]}}], %{name: name}}
  end

  def start_link(name), do: GenServer.start_link(__MODULE__, nil, name: name)

  @impl Commanded.EventStore.Adapter
  def append_to_stream(%{name: store}, stream_id, _expected_version, events, _opts \\ []) do
    GenServer.call(store, {:append, stream_id, events})
  end

  @impl Commanded.EventStore.Adapter
  def subscribe_to(%{name: store}, :all, subscription, subscriber, :origin, opts) do
    GenServer.call(
      store,
      {:subscribe, subscription, subscriber, Keyword.get(opts, :buffer_size, 1)}
    )
  end

  @impl Commanded.EventStore.Adapter
  def ack_event(%{name: store}, subscription, %RecordedEvent{event_number: number}) do
    GenServer.call(store, {:ack, subscription, self(), number})
  end

  @doc "The last acknowledged event number of a subscription."
  @spec checkpoint(module(), String.t()) :: non_neg_integer()
  def checkpoint(application, subscription) do
    application
    |> Module.concat(BufferedEventStore)
    |> GenServer.call({:checkpoint, subscription})
  end

  @doc "The process of a subscription. Killing it is what a dying subscription looks like."
  @spec subscription_process(module(), String.t()) :: pid()
  def subscription_process(application, subscription) do
    application
    |> Module.concat(BufferedEventStore)
    |> GenServer.call({:process, subscription})
  end

  @spec subscribed?(module(), String.t()) :: boolean()
  def subscribed?(application, subscription) do
    application
    |> Module.concat(BufferedEventStore)
    |> GenServer.call({:subscribed?, subscription})
  end

  for {callback, arity} <- [
        stream_forward: 4,
        subscribe: 2,
        unsubscribe: 2,
        delete_subscription: 3,
        read_snapshot: 2,
        record_snapshot: 2,
        delete_snapshot: 2
      ] do
    args = Macro.generate_unique_arguments(arity, __MODULE__)

    @impl Commanded.EventStore.Adapter
    def unquote(callback)(unquote_splicing(args)) do
      _ = unquote(args)
      raise "#{unquote(callback)}/#{unquote(arity)} is not implemented by this test event store"
    end
  end

  # `events` maps event number to event. Each subscription keeps the last
  # number acknowledged and the last number sent; the difference is what is
  # in flight.
  @impl GenServer
  def init(_), do: {:ok, %{events: %{}, subscriptions: %{}}}

  @impl GenServer
  def handle_call({:append, stream_id, events}, _from, state) do
    first = map_size(state.events) + 1

    recorded =
      for {event, number} <- Enum.with_index(events, first), into: %{} do
        {number,
         %RecordedEvent{
           event_id: "event-#{number}",
           event_number: number,
           stream_id: stream_id,
           stream_version: number,
           event_type: event.event_type,
           data: event.data,
           metadata: event.metadata,
           created_at: DateTime.utc_now()
         }}
      end

    {:reply, :ok, deliver_all(%{state | events: Map.merge(state.events, recorded)})}
  end

  def handle_call({:subscribe, name, subscriber, buffer_size}, _from, state) do
    case state.subscriptions[name] do
      %{subscriber: holder} when is_pid(holder) ->
        {:reply, {:error, :subscription_already_exists}, state}

      previous ->
        acked = if previous, do: previous.acked, else: 0

        # A process that does nothing but exist, and end with the store.
        store = self()

        process =
          spawn(fn ->
            monitor = Process.monitor(store)
            receive do: ({:DOWN, ^monitor, _, _, _} -> :ok)
          end)

        subscription = %{
          process: process,
          process_monitor: Process.monitor(process),
          subscriber: subscriber,
          monitor: Process.monitor(subscriber),
          buffer_size: buffer_size,
          acked: acked,
          sent: acked
        }

        if previous, do: Process.exit(previous.process, :kill)
        send(subscriber, {:subscribed, process})
        {:reply, {:ok, process}, deliver_all(put_in(state.subscriptions[name], subscription))}
    end
  end

  def handle_call({:ack, process, caller, number}, _from, state) do
    case Enum.find(state.subscriptions, fn {_, sub} -> sub.process == process end) do
      {name, %{subscriber: ^caller, acked: acked, sent: sent}}
      when number > acked and number <= sent ->
        {:reply, :ok, deliver_all(put_in(state.subscriptions[name].acked, number))}

      _ ->
        {:reply, :ok, state}
    end
  end

  def handle_call({:subscribed?, name}, _from, state) do
    {:reply, match?(%{subscriber: pid} when is_pid(pid), state.subscriptions[name]), state}
  end

  def handle_call({:process, name}, _from, state) do
    {:reply, state.subscriptions[name].process, state}
  end

  def handle_call({:checkpoint, name}, _from, state) do
    {:reply, get_in(state.subscriptions, [name, :acked]) || 0, state}
  end

  @impl GenServer
  def handle_info({:DOWN, monitor, :process, _pid, _reason}, state) do
    subscriptions =
      Map.new(state.subscriptions, fn {name, subscription} ->
        if monitor in [subscription.monitor, subscription.process_monitor],
          do: {name, %{subscription | subscriber: nil}},
          else: {name, subscription}
      end)

    {:noreply, %{state | subscriptions: subscriptions}}
  end

  defp deliver_all(state) do
    Map.update!(state, :subscriptions, fn subscriptions ->
      Map.new(subscriptions, fn {name, sub} -> {name, deliver(sub, state.events)} end)
    end)
  end

  defp deliver(%{subscriber: nil} = subscription, _events), do: subscription

  defp deliver(subscription, events) do
    upto = min(subscription.acked + subscription.buffer_size, map_size(events))

    if upto > subscription.sent do
      due = Enum.map((subscription.sent + 1)..upto, &Map.fetch!(events, &1))
      send(subscription.subscriber, {:events, due})
    end

    %{subscription | sent: max(upto, subscription.sent)}
  end
end
