defmodule Scriba.Test.AppliedEvent do
  @moduledoc """
  A read model that records every application of an event, duplicates
  included.

  `Scriba.Test.ReadModel` has a primary key on the event, so applying an
  event twice there fails the insert and surfaces as an integrity error. A
  counter or a running balance has no such key: the second application simply
  succeeds and the total is wrong. This table stands for that kind of read
  model, with one row per application, so a double apply is two rows.
  """

  use Ecto.Schema

  schema "test_applied_events" do
    field :event_id, :string
    field :stream_id, :string
    field :position, :integer
  end

  defmodule Handler do
    @moduledoc "Inserts one `Scriba.Test.AppliedEvent` row per event."

    alias Scriba.Test.AppliedEvent

    def handle(_event_data, meta), do: {:insert, row(meta)}

    def row(%{id: id, stream_id: stream_id, position: position}) do
      %AppliedEvent{event_id: id, stream_id: stream_id, position: position}
    end
  end
end
