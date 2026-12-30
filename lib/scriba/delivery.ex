defmodule Scriba.Delivery do
  @moduledoc false

  # What has been resolved of the events the source is currently sending.
  #
  # A delivery is everything one producer process sends. The producer numbers
  # the events it sends to each processor partition; the batch processor
  # commits an event only if the one numbered before it was resolved in the
  # same delivery. An event that failed, or that died with the process holding
  # it, leaves a gap that nothing after it can cross.
  #
  # The first failure also finishes the delivery: nothing more from it is
  # handled or committed, and the source is expected to send everything
  # unacknowledged again from a new producer.
  #
  # Numbering is per partition rather than per stream so that the record does
  # not grow with the number of streams. It is stricter, never laxer: a stream
  # belongs to one partition, so a gap in a stream is a gap in its partition.
  #
  # Rows, in one table shared by all projections:
  #
  #     {{name, version}, delivery, producer, :open | :failed}
  #     {{:resolved, name, version, partition}, delivery, number}
  #     {{:halted, name, version}}
  #
  # A missing or unknown row means "do not commit".

  alias Broadway.Message

  @table __MODULE__.Table

  def create_table do
    if :ets.whereis(@table) == :undefined do
      :ets.new(@table, [:set, :public, :named_table, {:read_concurrency, true}])
    end

    :ok
  end

  @doc "Forgets everything about a projection, a halt included."
  def reset(name, version) do
    if :ets.whereis(@table) != :undefined do
      :ets.delete(@table, {name, version})
      :ets.delete(@table, {:halted, name, version})
      :ets.match_delete(@table, {{:resolved, name, version, :_}, :_, :_})
    end

    :ok
  end

  ## In the producer

  # Broadway's producer `:transformer`: runs in the producer process for every
  # message a source emits. The counters live in that process and die with it.
  def stamp(%Message{data: %Scriba.Event{stream_id: stream_id}} = message, opts) do
    {name, version, parallelism} = Keyword.fetch!(opts, :projection)
    partition = Scriba.Partitioner.partition(stream_id, parallelism)

    {delivery, numbers} = Process.get(__MODULE__) || open(name, version)
    number = Map.get(numbers, partition, 0) + 1
    Process.put(__MODULE__, {delivery, Map.put(numbers, partition, number)})

    metadata = Map.put(message.metadata, :scriba_delivery, {delivery, partition, number})
    %{message | metadata: metadata}
  end

  defp open(name, version) do
    delivery = make_ref()
    :ets.insert(@table, {{name, version}, delivery, self(), :open})
    {delivery, %{}}
  end

  ## In the processors and the batch processor

  @doc "The delivery events may be committed from, `:halted`, or `:none`."
  def current(name, version) do
    if :ets.member(@table, {:halted, name, version}) do
      :halted
    else
      case :ets.lookup(@table, {name, version}) do
        [{_key, delivery, _producer, :open}] -> {:open, delivery}
        _ -> :none
      end
    end
  end

  @doc "Whether a message may still be handled and committed."
  def live?(_message, :halted), do: false

  def live?(message, current) do
    case message.metadata do
      %{scriba_delivery: {delivery, _partition, _number}} -> current == {:open, delivery}
      _ -> false
    end
  end

  @doc """
  Whether the producer numbered this message. `Broadway.push_messages/2`
  bypasses the producer, and with it the numbering.
  """
  def numbered?(%Message{metadata: metadata}), do: is_map_key(metadata, :scriba_delivery)

  @doc "Whether every message directly follows what its partition has resolved."
  def gapless?(messages, name, version) do
    messages
    |> stamps()
    |> Enum.reduce_while(%{}, fn {delivery, partition, number}, last ->
      previous =
        Map.get_lazy(last, partition, fn -> resolved(name, version, partition, delivery) end)

      if number == previous + 1,
        do: {:cont, Map.put(last, partition, number)},
        else: {:halt, :gap}
    end) != :gap
  end

  @doc "Records that these messages were committed, skipped or dead-lettered."
  def resolve(messages, name, version) do
    messages
    |> stamps()
    |> Map.new(fn {delivery, partition, number} -> {partition, {delivery, number}} end)
    |> Enum.each(fn {partition, {delivery, number}} ->
      :ets.insert(@table, {{:resolved, name, version, partition}, delivery, number})
    end)
  end

  @doc """
  Finishes the open delivery. `{:first, producer}` for the caller that did it,
  `:already` for everyone after.
  """
  def fail(name, version, delivery \\ :_) do
    key = {name, version}

    with [{_key, found, producer, :open}] when delivery in [:_, found] <-
           :ets.lookup(@table, key),
         1 <-
           :ets.select_replace(@table, [
             {{key, found, producer, :open}, [], [{{{:const, key}, found, producer, :failed}}]}
           ]) do
      {:first, producer}
    else
      _ -> :already
    end
  end

  @doc "The last delivery begun, whatever became of it; `nil` before the first."
  def last(name, version) do
    case :ets.lookup(@table, {name, version}) do
      [{_key, delivery, _producer, _status}] -> delivery
      [] -> nil
    end
  end

  @doc "Whether `producer` sent a delivery that failed, and is still the last to have sent one."
  def failed_from?(name, version, producer) do
    match?([{_key, _delivery, ^producer, :failed}], :ets.lookup(@table, {name, version}))
  end

  def halt(name, version) do
    :ets.insert(@table, {{:halted, name, version}})
    :ok
  end

  def delivery(%Message{metadata: %{scriba_delivery: {delivery, _, _}}}), do: delivery

  defp resolved(name, version, partition, delivery) do
    case :ets.lookup(@table, {:resolved, name, version, partition}) do
      [{_key, ^delivery, number}] -> number
      _ -> 0
    end
  end

  defp stamps(messages) do
    for %Message{metadata: %{scriba_delivery: stamp}} <- messages, do: stamp
  end
end
