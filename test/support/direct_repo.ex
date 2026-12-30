defmodule Scriba.Test.DirectRepo do
  @moduledoc """
  A repo on the test database with an ordinary connection pool.

  `Scriba.Test.Repo` uses the SQL sandbox, where every process shares one
  connection inside one transaction that is never committed. Two writers
  competing for a row, or a commit whose reply is lost, cannot happen there.
  Tests about those start this repo instead.

  Its commits are real, so a test using it removes its own rows — see
  `Scriba.Test.PropertyDbHelpers.delete_committed_rows/1`.
  """

  use Ecto.Repo,
    otp_app: :scriba,
    adapter: Ecto.Adapters.Postgres

  @doc """
  Connection options for the test database, taken from the configuration of
  `Scriba.Test.Repo`. `overrides` win.
  """
  @spec options(keyword()) :: keyword()
  def options(overrides \\ []) do
    :scriba
    |> Application.fetch_env!(Scriba.Test.Repo)
    |> Keyword.delete(:pool)
    |> Keyword.merge(overrides)
  end
end
