defmodule Scriba.PropertyDb.InfoWatermarkTest do
  @moduledoc """
  What `Scriba.info/2` says about a watermark that is there to be read.

  The other values of `:watermark_status` need no database and are covered in
  `test/scriba/`. `:ok` needs a real `scriba_watermarks` row.
  """

  use ExUnit.Case, async: false

  @moduletag :property_db

  alias Scriba.Projection.Coordinator
  alias Scriba.Test.PropertyDbHelpers
  alias Scriba.Test.Repo
  alias Scriba.Watermark

  setup :setup_sandbox

  defp setup_sandbox(ctx), do: PropertyDbHelpers.setup_sandbox(ctx)

  setup do
    name = "info-watermark-#{System.unique_integer([:positive])}"
    :ok = Watermark.put(Repo, %{name: name, version: 1}, 71, DateTime.utc_now())
    %{name: name}
  end

  test "a recorded watermark is reported as :ok", %{name: name} do
    start_coordinator(name, target: {Scriba.Target.Ecto, repo: Repo})

    assert {:ok, info} = Scriba.info(name, 1)
    assert %{watermark_status: :ok, watermark: 71} = info
    assert is_integer(info.lag_ms)
  end

  # The lag timer reads through the projection's own `:repo`, so info/2 has to
  # look in the same place or the two disagree about the same projection.
  test "a repo given to the projection rather than its target is read too", %{name: name} do
    start_coordinator(name, target: {Scriba.Target.Test, []}, repo: Repo)

    assert {:ok, info} = Scriba.info(name, 1)
    assert %{watermark_status: :ok, watermark: 71} = info
  end

  defp start_coordinator(name, opts) do
    start_supervised!(
      {Coordinator,
       [
         name: name,
         version: 1,
         source: {Scriba.Test.Source, []},
         parallelism: 1,
         handler: Scriba.Test.Projection,
         supervisor_pid: self()
       ] ++ opts}
    )
  end
end
