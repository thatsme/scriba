defmodule Scriba.WatermarkUnavailableTest do
  @moduledoc """
  A watermark that cannot be read costs the watermark, and nothing else.

  A repo fails in two ways. Most failures raise, including a pool that is
  already gone. A pool, repo or sandbox owner that dies while a call is waiting
  on it makes the caller exit instead, which `rescue` does not see. Both are
  covered for each caller: `Scriba.info/2`, which still has to report the
  status; the Coordinator's lag timer, which must not take the Coordinator
  down; and the Commanded source, which writes the watermark and must not take
  the producer down.
  """

  # Not async: `capture_log/2` sees every process, and the tests about logging
  # on the transition assert on every line that mentions a watermark.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Commanded.EventStore
  alias Scriba.Projection.Coordinator
  alias Scriba.Source.Commanded, as: CommandedSource
  alias Scriba.Watermark

  defmodule ExitingRepo do
    @moduledoc false
    def one(_query), do: exit({:shutdown, "pool died while waiting"})
    def query!(_sql, _params), do: exit({:shutdown, "pool died while waiting"})
  end

  defmodule RaisingRepo do
    @moduledoc false
    def one(_query), do: raise("query failed")
    def query!(_sql, _params), do: raise("query failed")
  end

  # Fails or answers as the test says. The callbacks under test are called
  # directly, in the test process; the repo is called from another one.
  defmodule SwitchableRepo do
    @moduledoc false
    def one(_query), do: answer(nil)
    def query!(_sql, _params), do: answer(:ok)

    def fail(failing?), do: :persistent_term.put(__MODULE__, failing?)

    defp answer(value) do
      if :persistent_term.get(__MODULE__, false), do: raise("query failed"), else: value
    end
  end

  defmodule App do
    @moduledoc false
    use Commanded.Application,
      otp_app: :scriba,
      event_store: [adapter: Commanded.EventStore.Adapters.InMemory]
  end

  defmodule Ticked do
    @moduledoc false
    defstruct [:n]
  end

  for {repo, failure, message} <- [
        {ExitingRepo, "exits", "pool died while waiting"},
        {RaisingRepo, "raises", "query failed"}
      ] do
    describe "when the repo #{failure}" do
      test "info/2 still reports the status" do
        name = "watermark-#{System.unique_integer([:positive])}"
        start_coordinator(name, {Scriba.Target.Ecto, repo: unquote(repo)}, repo: nil)

        log =
          capture_log(fn ->
            assert {:ok, info} = Scriba.info(name, 1)
            assert info.status == :initializing
            assert info.watermark == nil
            assert info.lag_ms == nil
          end)

        assert log =~ "could not read the watermark for #{name} v1"
        assert log =~ unquote(message)
      end

      test "a lag tick leaves the Coordinator running" do
        data = %Coordinator{
          name: "lag-tick",
          version: 1,
          repo: unquote(repo),
          lag_interval: 0
        }

        log =
          capture_log(fn ->
            assert %Coordinator{} = lag_tick(data)
          end)

        assert log =~ "could not read the watermark for lag reporting"
        assert log =~ unquote(message)
      end

      test "acknowledging an event leaves the source running" do
        subscription = start_event_store(1)
        state = source_state(subscription, unquote(repo))

        log =
          capture_log(fn ->
            assert :queue.is_empty(ack_next_event(state).in_flight)
          end)

        assert log =~ "could not persist the watermark for source-ack v1"
        assert log =~ unquote(message)
      end
    end
  end

  describe "logging on the transition" do
    test "the lag timer warns once, stays quiet, and says when it is back" do
      data = %Coordinator{name: "lag-log", version: 1, repo: SwitchableRepo, lag_interval: 0}

      {data, log} = log_of(true, fn -> lag_tick(data) end)
      assert [warning] = log
      assert warning =~ "[warning]"
      assert warning =~ "lag-log v1"
      assert warning =~ "query failed"

      {data, log} = log_of(true, fn -> data |> lag_tick() |> lag_tick() end)
      assert log == []

      {data, log} = log_of(false, fn -> lag_tick(data) end)
      assert [info] = log
      assert info =~ "[info]"
      assert info =~ "lag-log v1"

      {data, log} = log_of(false, fn -> lag_tick(data) end)
      assert log == []

      {_data, log} = log_of(true, fn -> lag_tick(data) end)
      assert [warning] = log
      assert warning =~ "[warning]"
    end

    test "the source warns once, stays quiet, and says when it is back" do
      state = 6 |> start_event_store() |> source_state(SwitchableRepo)

      {state, log} = log_of(true, fn -> ack_next_event(state) end)
      assert [warning] = log
      assert warning =~ "[warning]"
      assert warning =~ "source-ack v1"
      assert warning =~ "query failed"

      {state, log} = log_of(true, fn -> state |> ack_next_event() |> ack_next_event() end)
      assert log == []

      {state, log} = log_of(false, fn -> ack_next_event(state) end)
      assert [info] = log
      assert info =~ "[info]"
      assert info =~ "source-ack v1"

      {state, log} = log_of(false, fn -> ack_next_event(state) end)
      assert log == []

      {_state, log} = log_of(true, fn -> ack_next_event(state) end)
      assert [warning] = log
      assert warning =~ "[warning]"
    end
  end

  describe "a projection with no repo" do
    test "info/2 says the watermark is not tracked" do
      name = "watermark-#{System.unique_integer([:positive])}"
      start_coordinator(name, {Scriba.Target.Test, []}, [])

      assert {:ok, info} = Scriba.info(name, 1)
      assert %{watermark_status: :not_tracked, watermark: nil, lag_ms: nil} = info
    end
  end

  describe "best_effort/1" do
    test "keeps the result, or the reason it failed" do
      assert Watermark.best_effort(fn -> nil end) == {:ok, nil}

      assert Watermark.best_effort(fn -> raise "query failed" end) ==
               {:error, {:raised, %RuntimeError{message: "query failed"}}}

      assert Watermark.best_effort(fn -> exit(:killed) end) == {:error, {:exited, :killed}}
    end

    test "does not catch a throw" do
      assert catch_throw(Watermark.best_effort(fn -> throw(:ball) end)) == :ball
    end
  end

  describe "a watermark operation in a process of its own" do
    test "ends, whatever becomes of the one that started it" do
      test = self()

      owner =
        spawn(fn ->
          send(test, {:task, Watermark.start_task(fn -> Process.sleep(:infinity) end, 200)})
        end)

      assert_receive {:task, {task, _monitor}}
      owner_monitor = Process.monitor(owner)
      assert_receive {:DOWN, ^owner_monitor, :process, ^owner, _}
      assert Process.alive?(task)

      monitor = Process.monitor(task)
      assert_receive {:DOWN, ^monitor, :process, ^task, reason}, 1_000
      assert Watermark.task_result(reason) == {:error, {:exited, :killed}}
    end

    test "passes on what it returned" do
      {_pid, monitor} = Watermark.start_task(fn -> :read end)
      assert {:DOWN, _, :process, _, reason} = assert_down(monitor)
      assert Watermark.task_result(reason) == {:ok, :read}
    end
  end

  # Runs `fun` with the repo failing or answering, and returns its result with
  # the watermark lines it logged.
  defp log_of(failing?, fun) do
    SwitchableRepo.fail(failing?)

    {result, log} =
      with_log([format: "[$level] $message\n", colors: [enabled: false]], fun)

    {result, log |> String.split("\n") |> Enum.filter(&(&1 =~ "watermark"))}
  end

  defp lag_tick(data) do
    assert {:keep_state, new_data} =
             Coordinator.handle_event(:info, :scriba_lag_tick, :running, data)

    # A second tick starts no second read.
    assert {:keep_state, ^new_data} =
             Coordinator.handle_event(:info, :scriba_lag_tick, :running, new_data)

    down = assert_down(new_data.lag_reader)
    assert {:keep_state, new_data} = Coordinator.handle_event(:info, down, :running, new_data)
    new_data
  end

  defp assert_down(monitor) do
    assert_receive {:DOWN, ^monitor, :process, _pid, _reason} = down, 1_000
    down
  end

  # The source acknowledges to the event store before it writes the watermark, so
  # the events and their subscription have to be real ones.
  defp start_event_store(count) do
    start_supervised!(App)
    {:ok, subscription} = EventStore.subscribe_to(App, :all, "watermark", self(), :origin)
    assert_receive {:subscribed, ^subscription}, 1_000

    events =
      for n <- 1..count do
        %EventStore.EventData{
          event_type: to_string(Ticked),
          data: struct!(Ticked, n: n),
          metadata: %{}
        }
      end

    :ok = EventStore.append_to_stream(App, "stream-1", 0, events)
    subscription
  end

  defp source_state(subscription, repo) do
    %CommandedSource.State{
      application: App,
      subscription_name: "watermark",
      subscription: subscription,
      start_from: :origin,
      subscribe_opts: [],
      producer: self(),
      watermark: %{repo: repo, projection: %{name: "source-ack", version: 1}}
    }
  end

  defp ack_next_event(state) do
    assert_receive {:events, [event]}, 1_000
    state = %{state | in_flight: :queue.from_list([{event.event_number, event}])}

    assert {:noreply, [], new_state} = CommandedSource.handle_info({:scriba_ack, [event]}, state)

    down = assert_down(new_state.watermark_writer)
    assert {:noreply, [], new_state} = CommandedSource.handle_info(down, new_state)
    new_state
  end

  # The Coordinator alone, with no Pipeline, so it stays in :initializing.
  # `repo: nil` keeps startup away from the database; info/2 then falls back to
  # the repo in the target.
  defp start_coordinator(name, target, opts) do
    start_supervised!(
      {Coordinator,
       [
         name: name,
         version: 1,
         source: {Scriba.Test.Source, []},
         target: target,
         parallelism: 1,
         handler: Scriba.Test.Projection,
         supervisor_pid: self()
       ] ++ opts}
    )
  end
end
