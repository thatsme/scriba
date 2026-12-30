defmodule Scriba.PropertyDb.DeadLetterKindTest do
  @moduledoc """
  The label of a dead letter always fits its column.

  It contains the name of a constraint or of an exception, and those are as long
  as the user's schema and code make them. A label the column refuses fails the
  insert that was to record the event, and that halts the projection.
  """

  use ExUnit.Case, async: false

  @moduletag :property_db
  @moduletag :capture_log

  alias Ecto.Adapters.SQL
  alias Scriba.DeadLetter
  alias Scriba.Test.PropertyDbHelpers
  alias Scriba.Test.ReadModel
  alias Scriba.Test.Repo

  defmodule AnApplicationWithAnOrdinaryButLongNamespace.Payments.InvalidAmountError do
    defexception message: "amount is negative"
  end

  alias AnApplicationWithAnOrdinaryButLongNamespace.Payments.InvalidAmountError

  defmodule Raises do
    @moduledoc false
    def handle(_event, %{position: 2}), do: raise(InvalidAmountError)
    def handle(_event, meta), do: {:insert, row(meta, meta.stream_id, meta.position)}

    def row(meta, stream_id, position),
      do: %ReadModel{event_id: meta.id, stream_id: stream_id, position: position}
  end

  defmodule Duplicates do
    @moduledoc false
    def handle(_event, %{position: 2} = meta), do: {:insert, Raises.row(meta, "taken", 1)}
    def handle(event, meta), do: Raises.handle(event, meta)
  end

  setup :setup_sandbox

  defp setup_sandbox(ctx), do: PropertyDbHelpers.setup_sandbox(ctx)

  describe "an event that fails for good is dead-lettered" do
    test "whatever the name of the exception" do
      whole = Atom.to_string(InvalidAmountError)
      assert String.length(whole) > 64

      assert_dead_lettered(Raises, whole)
    end

    test "whatever the name of the constraint" do
      index = "test_read_models_stream_id_position_index"
      with_unique_index(index)

      assert_dead_lettered(Duplicates, "commit:Ecto.ConstraintError (unique: #{index})")
    end

    test "with the label as it is when that fits" do
      with_unique_index("rm_u")
      label = "commit:Ecto.ConstraintError (unique: rm_u)"

      assert %{error_kind: ^label, error_message: message} = dead_letter_of(Duplicates)
      refute message =~ label
    end
  end

  describe "a label" do
    test "of 64 characters is stored unchanged, one of 65 is not" do
      assert label_of(64) =~ ~r/\Acommit:Ecto.ConstraintError \(unique: x+\)\z/
      assert String.length(label_of(64)) == 64
      assert String.length(label_of(65)) == 64
      assert label_of(65) =~ ~r/x\.\.\.[0-9a-f]{8}\z/
    end

    test "that is shortened is always shortened to the same" do
      assert label_of(90) == label_of(90)
    end

    test "that differs only at the end stays different" do
      assert label_of(90, "a") != label_of(90, "b")
    end

    # Postgres counts code points; an accent can be one of its own.
    test "is measured as Postgres measures it" do
      label = kind(String.duplicate("e\u0301", 40))
      assert length(String.codepoints(label)) == 64
      assert %{rows: [[^label]]} = SQL.query!(Repo, "SELECT $1::text::varchar(64)", [label])
    end
  end

  # The label of a constraint error whose whole label is `length` characters long.
  defp label_of(length, ending \\ "") do
    around = String.length("commit:Ecto.ConstraintError (unique: )" <> ending)
    constraint = String.duplicate("x", length - around) <> ending
    kind(constraint)
  end

  defp kind(constraint),
    do:
      DeadLetter.kind(
        {:commit_error, %Ecto.ConstraintError{type: :unique, constraint: constraint}}
      )

  defp assert_dead_lettered(handler, whole) do
    row = dead_letter_of(handler)
    assert String.length(row.error_kind) <= 64
    assert String.starts_with?(whole, row.error_kind |> String.split("...") |> hd())
    assert row.error_message =~ whole
  end

  defp dead_letter_of(handler) do
    name = "kind-#{System.unique_integer([:positive])}"
    test = self()
    id = {__MODULE__, make_ref()}

    :telemetry.attach(
      id,
      [:scriba, :projection, :dead_letter],
      &__MODULE__.forward/4,
      {test, name}
    )

    on_exit(fn -> :telemetry.detach(id) end)

    start_supervised!(
      {Scriba.Projection.Supervisor,
       name: name,
       version: 1,
       source: {Scriba.Test.Source, events: Scriba.Test.Events.list(3, streams: 1)},
       target: {Scriba.Target.Ecto, repo: Repo},
       parallelism: 1,
       handler: handler,
       batch_size: 10,
       batch_timeout: 50,
       retry: false}
    )

    assert_receive {:dead_letter, kind}, 5_000
    assert {:ok, %{status: :running}} = Scriba.info(name, 1)

    projection = %{name: name, version: 1}
    assert [%{position: 2, error_kind: ^kind} = row] = DeadLetter.list(Repo, projection)
    assert %{by_error_kind: %{^kind => 1}} = DeadLetter.stats(Repo, projection)
    assert [_] = DeadLetter.list(Repo, projection, error_kind: kind)
    row
  end

  @doc false
  def forward(
        _event,
        _measurements,
        %{projection: %{name: name}, error_kind: kind},
        {test, name}
      ),
      do: send(test, {:dead_letter, kind})

  def forward(_event, _measurements, _metadata, _config), do: :ok

  defp with_unique_index(index) do
    SQL.query!(Repo, "CREATE UNIQUE INDEX #{index} ON test_read_models (stream_id, position)", [])

    SQL.query!(
      Repo,
      "INSERT INTO test_read_models (event_id, stream_id, position) VALUES ('x', 'taken', 1)",
      []
    )
  end
end
