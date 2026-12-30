defmodule Scriba.WatermarkStatusTest do
  @moduledoc """
  `Scriba.info/2` says why there is no watermark to report.

  A `nil` watermark used to mean any of several things. `:watermark_status`
  tells them apart: the watermark was read (`:ok`), nothing is recorded yet
  (`:none`), the read failed (`:unavailable`), or the projection has no repo
  to read one from (`:not_tracked`).

  Covered here, without a database: `:unavailable` for a read that exits and
  for one that raises, and `:none`. `:ok` needs a real row and is in
  `test/property_db/info_watermark_test.exs`; `:not_tracked` is in
  `watermark_unavailable_test.exs`.

  The harness is a Coordinator alone, with a stand-in repo.
  """

  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Scriba.Projection.Coordinator

  defmodule ExitingRepo do
    @moduledoc false
    def one(_query), do: exit({:shutdown, "pool died while waiting"})
  end

  defmodule RaisingRepo do
    @moduledoc false
    def one(_query), do: raise("query failed")
  end

  defmodule EmptyRepo do
    @moduledoc false
    def one(_query), do: nil
  end

  describe "when the watermark read exits" do
    test "info/2 reports the status and says the watermark is unavailable" do
      name = start_coordinator(ExitingRepo)

      capture_log(fn ->
        assert {:ok, info} = Scriba.info(name, 1)
        assert info.status == :initializing
        assert info.watermark_status == :unavailable
        assert info.watermark == nil
        assert info.lag_ms == nil
      end)
    end
  end

  describe "when the watermark read raises" do
    test "info/2 reports the status and says the watermark is unavailable" do
      name = start_coordinator(RaisingRepo)

      capture_log(fn ->
        assert {:ok, info} = Scriba.info(name, 1)
        assert info.status == :initializing
        assert info.watermark_status == :unavailable
        assert info.watermark == nil
        assert info.lag_ms == nil
      end)
    end
  end

  describe "when the read succeeds and nothing is recorded" do
    test "info/2 says there is no watermark, which is not the same thing" do
      name = start_coordinator(EmptyRepo)

      log =
        capture_log(fn ->
          assert {:ok, info} = Scriba.info(name, 1)
          assert info.status == :initializing
          assert info.watermark_status == :none
          assert info.watermark == nil
          assert info.lag_ms == nil
        end)

      refute log =~ "watermark for #{name}"
    end
  end

  describe "logging from info/2" do
    # The return value carries the fact. A caller that polls info/2 during
    # an outage must not get a warning per call on top of it.
    #
    # The assertion names this test's own projection, because the capture
    # sees every process and other tests log about theirs.
    test "an unavailable watermark is not logged at info or above" do
      name = start_coordinator(ExitingRepo)

      log =
        capture_log([level: :info], fn ->
          assert {:ok, %{watermark_status: :unavailable}} = Scriba.info(name, 1)
        end)

      refute log =~ "watermark for #{name}"
    end
  end

  # The Coordinator alone, with no Pipeline, so it stays in :initializing.
  # `repo: nil` keeps startup away from the database; info/2 then falls back
  # to the repo in the target.
  defp start_coordinator(repo) do
    name = "wm-status-#{System.unique_integer([:positive])}"

    start_supervised!(
      {Coordinator,
       name: name,
       version: 1,
       source: {Scriba.Test.Source, []},
       target: {Scriba.Target.Ecto, repo: repo},
       repo: nil,
       parallelism: 1,
       handler: Scriba.Test.Projection,
       supervisor_pid: self()}
    )

    name
  end
end
