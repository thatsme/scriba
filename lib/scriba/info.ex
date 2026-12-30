defmodule Scriba.Info do
  @moduledoc """
  Snapshot of a projection's runtime state, returned by `Scriba.info/2`.

  ## Population

  `Scriba.info/2` populates every field it can when it finds a registered
  Coordinator: `:safe_position` and `:stream_positions` come from the
  position cache;
  `:status`, `:source` and `:target` come from the Coordinator's status
  call; `:watermark` and `:lag_ms` are read from `scriba_watermarks`, and
  `:watermark_status` says how that read went.

  Three fields are legitimately `nil`: `:halt_reason` until a halt occurs,
  and `:watermark`/`:lag_ms` whenever there is no watermark to report —
  `:watermark_status` says why.

  When no Coordinator is registered, `Scriba.info/2` returns
  `{:error, :not_found}` rather than a partially-populated struct.

  `:status` is one of `:initializing | :running | :paused | :draining |
  :halted | :stopped`. `:source` and `:target` are the `{module, opts}` specs
  the projection was started with.

  ## `:halted` is the one to alert on

  A halted projection hit a commit failure that neither replaying nor
  dead-lettering can resolve — a missing column, a missing privilege, or a
  batch in which every attempted write failed on integrity grounds. It has
  stopped acknowledging events and will not move again until the cause is
  fixed and the projection restarted. Nothing is lost: nothing in the failing
  batch is acknowledged. Events that were committed one by one before the halt
  stay committed.

  Less often it is not the schema: a pipeline process died five times in a row
  without progress, a custom source did not send its events again after a
  failure (`Scriba.Source`), or a message did not come from the source.

  `:halt_reason` carries the underlying error — usually a `Postgrex.Error`
  whose SQLSTATE names the cause, `{:integrity_wipeout, n}` when a whole
  batch failed on integrity grounds, or one of
  `{:pipeline_process_lost, reason}`, `{:source_did_not_replay, module}` and
  `{:unnumbered_message, details}` — and is retained once set, including
  after `Scriba.stop/2` moves a halted projection to `:stopped`. Polling
  `status` is enough to detect it — you do not have to have been subscribed to
  `[:scriba, :projection, :halted]` at the instant it fired.

  ## `:safe_position` is introspection, not a replay point

  It is the minimum across the streams currently in the position cache — a
  rough "how far behind is the laggard" figure. It reads **too high** in two
  ways: the cache preloads at most 10,000 streams, and streams this
  projection has never written to contribute nothing at all. Do not resume a
  replica from it; `:watermark` is the number for that.

  ## `:watermark` and `:lag_ms` — how far along, and how far behind

  `:watermark` is the contiguous global position: every event up to it has
  been committed, skipped or dead-lettered, with no gap below. Unlike
  `:safe_position` it is a number a replica could resume from, and unlike
  `:stream_positions` it answers for the projection rather than per stream.
  `:lag_ms` is how long ago the event at that position happened.

  They are read from `scriba_watermarks`, written outside the commit
  transaction and throttled, so they trail reality slightly even when
  everything is healthy. See `Scriba.Watermark`.

  ## `:watermark_status` — why there is no watermark

  | Value | Meaning | `:watermark` | `:lag_ms` |
  |---|---|---|---|
  | `:ok` | The read succeeded and a watermark is recorded. It says nothing about how current it is | the position | the lag, or `nil` if the source gave the event no timestamp |
  | `:none` | The read succeeded and nothing is recorded | `nil` | `nil` |
  | `:unavailable` | The read failed | `nil` | `nil` |
  | `:not_tracked` | The projection has no repo to read a watermark from | `nil` | `nil` |

  `:none` is where every projection starts, until it has committed something.
  It is permanent for a source that does not report a watermark:
  `Scriba.Source.Commanded` does, `Scriba.Test.Source` does not.

  `:unavailable` describes the watermark read, not the projection. The other
  fields do not depend on that read and are still accurate. The reason is
  logged at `debug`.

  `:not_tracked` is a projection whose target is not `Scriba.Target.Ecto` and
  that was given no `:repo` of its own.

  ## Truncation

  When a projection has more than 1000 distinct streams, `:stream_positions`
  becomes `:truncated` rather than a giant map. There is no option to scope
  the lookup to specific streams; callers needing per-stream positions past
  that threshold read `scriba_positions` directly. `:safe_position` is always
  populated regardless of truncation.
  """

  @enforce_keys [:name, :version, :safe_position]
  defstruct [
    :name,
    :version,
    :status,
    :source,
    :target,
    :safe_position,
    :stream_positions,
    :halt_reason,
    :watermark,
    :lag_ms,
    :watermark_status
  ]

  @typedoc "Whether the watermark was read, and if not, why there is none."
  @type watermark_status :: :ok | :none | :unavailable | :not_tracked

  @type t :: %__MODULE__{
          name: String.t(),
          version: pos_integer(),
          status: atom() | nil,
          source: tuple() | nil,
          target: tuple() | nil,
          safe_position: non_neg_integer(),
          stream_positions: %{String.t() => non_neg_integer()} | :truncated | nil,
          halt_reason: term() | nil,
          watermark: non_neg_integer() | nil,
          lag_ms: non_neg_integer() | nil,
          watermark_status: watermark_status()
        }
end
