defmodule Scriba.WatermarkUnavailableTest do
  @moduledoc """
  A watermark that cannot be read costs the watermark, and nothing else.

  A repo fails in two ways. Most failures raise, including a pool that is
  already gone. A pool, repo or sandbox owner that dies while a call is waiting
  on it makes the caller exit instead, which `rescue` does not see. Both are
  covered for each caller: `Scriba.info/2`, which still has to report the
  status; and the process that writes the watermark and reads it for the lag
  event, which must go on.
  """

  # Not async: `capture_log/2` sees every process, and the tests about logging
  # on the transition assert on every line that mentions a watermark.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Scriba.Projection.Coordinator
  alias Scriba.Projection.WatermarkKeeper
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

  # Fails or answers as the test says.
  defmodule SwitchableRepo do
    @moduledoc false
    def one(_query), do: answer(nil)
    def query!(_sql, _params), do: answer(:ok)

    def fail(failing?), do: :persistent_term.put(__MODULE__, failing?)

    defp answer(value) do
      if :persistent_term.get(__MODULE__, false), do: raise("query failed"), else: value
    end
  end

  # Tells the test about each write, and waits to be let go.
  defmodule BlockingRepo do
    @moduledoc false
    def query!(_sql, [name, _version, position | _]) do
      send(String.to_existing_atom(name), {:writing, self(), position})

      receive do
        :go -> :ok
      end
    end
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

      test "the process of the watermark goes on" do
        {keeper, projection} = start_keeper(unquote(repo))

        log =
          capture_log(fn ->
            report(projection, 1)
            tick(keeper)
            report(projection, 2)
            tick(keeper)
          end)

        assert GenServer.whereis(WatermarkKeeper.via_tuple(projection.name, 1)) == keeper
        assert log =~ "could not persist the watermark for #{projection.name} v1"
        assert log =~ "could not read the watermark for lag reporting for #{projection.name} v1"
        assert log =~ unquote(message)
      end
    end
  end

  describe "logging on the transition" do
    for {what, line} <- [
          {:report, "persist the watermark"},
          {:tick, "read the watermark for lag reporting"}
        ] do
      test "one warning, then silence, and a line when it is back (#{line})" do
        {keeper, projection} = start_keeper(SwitchableRepo)

        # Each step reports a position further on, so that there is one to write.
        step = fn n ->
          case unquote(what) do
            :report -> report(projection, n)
            :tick -> tick(keeper)
          end
        end

        assert [warning] = log_of(true, fn -> step.(1) end)
        assert warning =~ "[warning]"
        assert warning =~ "could not #{unquote(line)} for #{projection.name} v1"
        assert warning =~ "query failed"
        assert log_of(true, fn -> Enum.each(2..3, step) end) == []

        assert [info] = log_of(false, fn -> step.(4) end)
        assert info =~ "[info]"
        assert info =~ "can #{unquote(line)} again for #{projection.name} v1"
        assert log_of(false, fn -> step.(5) end) == []

        assert [warning] = log_of(true, fn -> step.(6) end)
        assert warning =~ "[warning]"
      end
    end
  end

  describe "while a write runs" do
    test "only the furthest position is kept, and written next" do
      {keeper, projection} = start_keeper(BlockingRepo)
      WatermarkKeeper.report(projection, 1, nil, true)
      assert_receive {:writing, ^keeper, 1}

      # The last two come from a producer that started again.
      for n <- [2, 3, 7, 4, 5], do: WatermarkKeeper.report(projection, n, nil, true)
      send(keeper, :go)
      assert_receive {:writing, ^keeper, 7}
      send(keeper, :go)

      WatermarkKeeper.report(projection, 7, nil, true)
      WatermarkKeeper.report(projection, 8, nil, true)
      assert_receive {:writing, ^keeper, 8}
      send(keeper, :go)
      assert :ok = WatermarkKeeper.settle(projection)
      refute_received {:writing, _, _}
    end

    test "a reset waits for it, and for what was reported before the reset" do
      {keeper, projection} = start_keeper(BlockingRepo)
      WatermarkKeeper.report(projection, 1, nil, true)
      assert_receive {:writing, ^keeper, 1}
      WatermarkKeeper.report(projection, 2, nil, true)

      settling = Task.async(fn -> WatermarkKeeper.settle(projection) end)
      assert Task.yield(settling, 100) == nil
      send(keeper, :go)
      assert_receive {:writing, ^keeper, 2}
      assert Task.yield(settling, 100) == nil
      send(keeper, :go)

      assert Task.await(settling) == :ok
      refute_receive {:writing, _, _}, 100
    end
  end

  test "writes are a second apart while events are in flight" do
    {keeper, projection} = start_keeper(BlockingRepo)
    WatermarkKeeper.report(projection, 1, nil, false)
    assert_receive {:writing, ^keeper, 1}
    send(keeper, :go)

    WatermarkKeeper.report(projection, 2, nil, false)
    refute_receive {:writing, _, _}, 900
    Process.sleep(150)
    WatermarkKeeper.report(projection, 3, nil, false)
    assert_receive {:writing, ^keeper, 3}
    send(keeper, :go)
  end

  test "a position for a process that is not there is lost, and nothing else" do
    projection = %{name: "watermark-gone", version: 1}
    assert :ok = WatermarkKeeper.report(projection, 1, nil, true)
    assert :ok = WatermarkKeeper.settle(projection)
  end

  describe "a projection with no repo" do
    test "info/2 says the watermark is not tracked" do
      name = "watermark-#{System.unique_integer([:positive])}"
      start_coordinator(name, {Scriba.Target.Test, []}, [])

      assert {:ok, info} = Scriba.info(name, 1)
      assert %{watermark_status: :not_tracked, watermark: nil, lag_ms: nil} = info
    end

    test "has no process for one" do
      opts = [name: "watermark-none", version: 1, target: {Scriba.Target.Test, []}]
      assert :ignore = WatermarkKeeper.start_link(opts)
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

  # Runs `fun` with the repo failing or answering, and returns the watermark
  # lines that were logged.
  defp log_of(failing?, fun) do
    SwitchableRepo.fail(failing?)

    [format: "[$level] $message\n", colors: [enabled: false]]
    |> capture_log(fun)
    |> String.split("\n")
    |> Enum.filter(&(&1 =~ "watermark"))
  end

  # The name is this process's too, so that a repo can find it.
  defp start_keeper(repo) do
    name = "watermark-#{System.unique_integer([:positive])}"
    Process.register(self(), String.to_atom(name))
    opts = [name: name, version: 1, target: {Scriba.Target.Ecto, repo: repo}, lag_interval: 0]
    {start_supervised!({WatermarkKeeper, opts}), %{name: name, version: 1}}
  end

  # Both return once it is done.
  defp report(projection, position) do
    :ok = WatermarkKeeper.report(projection, position, DateTime.utc_now(), true)
    projection.name |> WatermarkKeeper.via_tuple(1) |> :sys.get_state()
  end

  defp tick(keeper) do
    send(keeper, :lag_tick)
    :sys.get_state(keeper)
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
