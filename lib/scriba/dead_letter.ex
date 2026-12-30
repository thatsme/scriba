defmodule Scriba.DeadLetter do
  @moduledoc """
  Helpers for the `scriba_dead_letters` table — failed events recorded for
  later inspection or replay.

  An event arrives here in five ways (§9). Two are handler failures, after
  retry exhaustion:

    1. The handler returned `{:error, reason}`.
    2. The handler raised — the engine catches it and tags it
       `{:exception, exception, stacktrace}`.

  Three more bypass the retry layer entirely, because retrying them changes
  nothing:

    3. The commit failed with an integrity-class error, isolated by the
       per-event fallback pass (`{:commit_error, reason}`).
    4. The handler returned a `{:multi, _}` whose operation names collide
       with another event's in the same batch (`{:multi_key_collision, keys}`).
    5. The handler returned a shape the target cannot apply.

  All of them end up routed to a row in `scriba_dead_letters` with a serialized
  copy of the event and an error description. Per §9.2, the projection's
  position **advances past the dead-lettered event** — the projection does not
  block. There is no replay function: a row records what failed, not a value
  that can be dispatched again. Replaying means reading the event from the
  source by its `:position`.

  Transient and structural commit failures are *not* dead-letter paths: a
  transient one replays the whole batch, a structural one halts the
  projection. See `Scriba.Target`.

  This module exposes raw helpers; the routing decision (when to insert) lives
  in the Pipeline, which partitions failure-shape handler results out of the
  batch and passes them to the target as `dead_letters`.
  """

  alias Ecto.Adapters.SQL
  alias Scriba.Event

  import Ecto.Query

  @type projection :: %{name: String.t(), version: pos_integer()}
  @type error :: %{
          kind: String.t(),
          message: String.t() | nil,
          stacktrace: String.t() | nil
        }

  @doc """
  Lists dead letters for a projection, newest first.

  Returns maps with `:id`, `:position`, `:stream_id`, `:event_type`,
  `:error_kind`, `:error_message`, `:occurred_at` and `:event_data`.

  ## Options

    * `:limit` (default `50`) — how many rows.
    * `:offset` (default `0`) — for paging.
    * `:stream_id` — only this stream.
    * `:error_kind` — only this kind, e.g. `"commit:23505 (unique_violation)"`
      or `"Elixir.ArgumentError"`. Matches exactly.
    * `:since` — only rows at or after this `DateTime`.
    * `:order` — `:desc` (default, newest first) or `:asc` (oldest first,
      which is the order you would replay in).

  `:event_data` comes back as the map that was stored, not the original
  struct: `build_row/3` serializes `__struct__` to a string, so a row
  records what failed rather than a value you can re-dispatch. Replay reads
  the event from the source by `:position`.
  """
  @spec list(module(), projection(), keyword()) :: [map()]
  def list(repo, %{name: name, version: version}, opts \\ []) do
    order = if Keyword.get(opts, :order, :desc) == :asc, do: :asc, else: :desc

    base(name, version, opts)
    |> order_by([d], [{^order, d.occurred_at}, {^order, d.id}])
    |> limit(^Keyword.get(opts, :limit, 50))
    |> offset(^Keyword.get(opts, :offset, 0))
    |> select([d], %{
      id: d.id,
      position: d.position,
      stream_id: d.stream_id,
      event_type: d.event_type,
      error_kind: d.error_kind,
      error_message: d.error_message,
      occurred_at: d.occurred_at,
      event_data: d.event_data
    })
    |> repo.all()
    |> Enum.map(fn row -> %{row | occurred_at: as_utc(row.occurred_at)} end)
  end

  @doc """
  Counts dead letters for a projection. Takes the same filters as `list/3`.
  """
  @spec count(module(), projection(), keyword()) :: non_neg_integer()
  def count(repo, %{name: name, version: version}, opts \\ []) do
    base(name, version, opts)
    |> select([d], count(d.id))
    |> repo.one()
  end

  @doc """
  A summary an operator can page on: how many, of what kind, over what span.

      %{
        total: 143,
        by_error_kind: %{"commit:23505 (unique_violation)" => 140, "Elixir.ArgumentError" => 3},
        oldest: ~U[...],
        newest: ~U[...]
      }

  The shape of `by_error_kind` is the diagnosis. One kind dominating a single
  stream is a poison event; one kind spread across every stream is a schema
  or handler problem that dead-lettering is papering over — the case
  `Scriba.Circuit` halts on when it catches a whole batch at once.
  """
  @spec stats(module(), projection(), keyword()) :: map()
  def stats(repo, %{name: name, version: version}, opts \\ []) do
    by_kind =
      base(name, version, opts)
      |> group_by([d], d.error_kind)
      |> select([d], {d.error_kind, count(d.id)})
      |> repo.all()
      |> Map.new()

    span =
      base(name, version, opts)
      |> select([d], %{oldest: min(d.occurred_at), newest: max(d.occurred_at)})
      |> repo.one()

    %{
      total: by_kind |> Map.values() |> Enum.sum(),
      by_error_kind: by_kind,
      oldest: as_utc(span[:oldest]),
      newest: as_utc(span[:newest])
    }
  end

  # `:utc_datetime_usec` is `timestamp` without a time zone in Postgres, and
  # a schemaless query carries no field type to cast by, so Postgrex hands
  # back a NaiveDateTime. Every timestamp this module returns is documented
  # as a DateTime, and callers compare them with DateTime functions, which
  # raise on the naive one. Same conversion as `Scriba.Watermark`, for the
  # same reason.
  defp as_utc(nil), do: nil
  defp as_utc(%DateTime{} = datetime), do: datetime
  defp as_utc(%NaiveDateTime{} = naive), do: DateTime.from_naive!(naive, "Etc/UTC")

  defp base(name, version, opts) do
    query =
      from(d in "scriba_dead_letters",
        where: d.projection_name == ^name and d.projection_version == ^version
      )

    query
    |> filter(:stream_id, Keyword.get(opts, :stream_id))
    |> filter(:error_kind, Keyword.get(opts, :error_kind))
    |> filter_since(Keyword.get(opts, :since))
  end

  defp filter(query, _field, nil), do: query
  defp filter(query, :stream_id, value), do: where(query, [d], d.stream_id == ^value)
  defp filter(query, :error_kind, value), do: where(query, [d], d.error_kind == ^value)

  defp filter_since(query, nil), do: query
  defp filter_since(query, %DateTime{} = since), do: where(query, [d], d.occurred_at >= ^since)

  @doc """
  Builds a row map for the `scriba_dead_letters` table from a failing event
  and an error tuple/exception.

  Accepts:
    * `{:error, reason}` — `kind = "error"`, `message = inspect(reason)`
    * `{:exception, exception, stacktrace}` — `kind` is the exception module
      as a string, message + formatted stacktrace
    * `{:commit_error, reason}` — `kind = "commit:<SQLSTATE label>"`
    * `{:multi_key_collision, keys}` — `kind = "multi_key_collision"`
    * anything else — `kind = "invalid_return"`

  A `kind` longer than 64 characters, which is what the column holds, is
  shortened: its beginning, then `...`, then a hash of the whole. The same kind
  is always shortened to the same value, and `message` then begins with the
  whole kind. Telemetry and `stats/3` carry the shortened value too.
  """
  @spec build_row(projection(), Event.t(), term()) :: map()
  def build_row(%{name: name, version: version}, %Event{} = event, error) do
    err = normalize_error(error)
    kind = fit(err.kind)
    message = if kind == err.kind, do: err.message, else: "#{err.kind}\n\n#{err.message}"

    %{
      projection_name: name,
      projection_version: version,
      position: event.position,
      stream_id: event.stream_id,
      event_type: event.type,
      event_data: serialize_event_data(event.data),
      error_kind: kind,
      error_message: message,
      error_stacktrace: err.stacktrace,
      occurred_at: DateTime.utc_now() |> DateTime.truncate(:microsecond)
    }
  end

  @doc """
  Inserts a single dead-letter row directly via `repo`. Used by callers that
  manage their own transaction (e.g. retry-then-dead-letter flows).
  """
  @spec insert(module(), projection(), Event.t(), term()) :: {:ok, term()} | {:error, term()}
  def insert(repo, projection, %Event{} = event, error) do
    row = build_row(projection, event, error)

    SQL.query(
      repo,
      """
      INSERT INTO scriba_dead_letters
        (projection_name, projection_version, position, stream_id,
         event_type, event_data, error_kind, error_message, error_stacktrace,
         occurred_at)
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
      """,
      [
        row.projection_name,
        row.projection_version,
        row.position,
        row.stream_id,
        row.event_type,
        row.event_data,
        row.error_kind,
        row.error_message,
        row.error_stacktrace,
        row.occurred_at
      ]
    )
  end

  @doc """
  Appends a dead-letter insert to an `Ecto.Multi`. Useful for the Pipeline's
  "dead-letter and advance position" transaction after a target apply_batch
  has already failed and rolled back.
  """
  @spec multi(Ecto.Multi.t(), projection(), Event.t(), term()) :: Ecto.Multi.t()
  def multi(multi, projection, %Event{} = event, error) do
    Ecto.Multi.run(multi, {:scriba_dead_letter, event.id}, fn repo, _changes ->
      insert(repo, projection, event, error)
    end)
  end

  # What `build_row/3` stores as `:error_kind`, for telemetry.
  @doc false
  @spec kind(term()) :: String.t()
  def kind(error), do: fit(normalize_error(error).kind)

  ## Internals

  # The size of the `error_kind` column. A name that comes from the user's schema
  # or code can be longer, and the insert would then fail and halt the projection
  # over the one event it was meant to record.
  @kind_size 64
  @hash_size 8

  # Counted in code points, as Postgres does.
  defp fit(kind) do
    codepoints = String.codepoints(kind)

    if length(codepoints) <= @kind_size do
      kind
    else
      hash = kind |> :erlang.md5() |> Base.encode16(case: :lower)
      beginning = Enum.take(codepoints, @kind_size - @hash_size - 3)
      Enum.join(beginning) <> "..." <> binary_part(hash, 0, @hash_size)
    end
  end

  defp normalize_error({:error, reason}) do
    %{kind: "error", message: inspect(reason), stacktrace: nil}
  end

  defp normalize_error({:exception, exception, stacktrace}) when is_exception(exception) do
    %{
      kind: exception.__struct__ |> Atom.to_string(),
      message: Exception.message(exception),
      stacktrace: Exception.format_stacktrace(stacktrace)
    }
  end

  # An integrity violation (constraint, invalid data) that the per-event
  # fallback isolated to this event. The batch failed, the fallback re-applied
  # it alone, and it failed alone — so the event's data is bad against the
  # current schema and no amount of replaying will change that.
  defp normalize_error({:commit_error, reason}) do
    %{
      kind: "commit:" <> Scriba.Failure.label(reason),
      message: Exception.format_banner(:error, reason),
      stacktrace: nil
    }
  end

  defp normalize_error({:multi_key_collision, keys}) do
    %{
      kind: "multi_key_collision",
      message: """
      Ecto.Multi operation name(s) #{inspect(keys)} were already claimed by an \
      earlier event in the same batch, or are reserved by Scriba.

      Scriba merges every event's {:multi, _} into one batch transaction, so \
      operation names must be unique across the batch — not just within one \
      event's Multi. commanded_ecto_projections ran one transaction per event, \
      where a static name was safe; that is the usual source of this.

      Key the operation by something event-unique, e.g. {:my_op, meta.id}.\
      """,
      stacktrace: nil
    }
  end

  # A handler return outside §4.2's six shapes. The Pipeline's target-backed
  # validity check routes these here rather than letting them raise inside the
  # Target, where the failure would be a batch-level crash-loop instead of a
  # per-event dead letter. The inspected value is the diagnostic — it is what
  # the handler actually returned.
  defp normalize_error(other) do
    %{kind: "invalid_return", message: inspect(other), stacktrace: nil}
  end

  defp serialize_event_data(data) when is_map(data) and not is_struct(data), do: data

  defp serialize_event_data(data) when is_struct(data) do
    data
    |> Map.from_struct()
    |> Map.put(:__struct__, data.__struct__ |> Atom.to_string())
  end

  defp serialize_event_data(data), do: %{value: inspect(data)}
end
