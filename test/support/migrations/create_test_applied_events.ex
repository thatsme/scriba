defmodule Scriba.Test.Migrations.CreateTestAppliedEvents do
  @moduledoc """
  Test-suite migration for a read model with no uniqueness on the event.
  Schema and handler are in `Scriba.Test.AppliedEvent`.
  """

  use Ecto.Migration

  def up do
    create table(:test_applied_events) do
      add :event_id, :string, size: 255, null: false
      add :stream_id, :string, size: 255, null: false
      add :position, :bigint, null: false
    end

    create index(:test_applied_events, [:event_id])
  end

  def down do
    drop table(:test_applied_events)
  end
end
