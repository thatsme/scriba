defmodule Scriba.Source do
  @moduledoc """
  Behaviour for event sources.

  A source pulls events from somewhere — a Commanded event store, an external
  queue, an HTTP feed — and yields them as `Broadway.Message` values whose
  `:data` is a `Scriba.Event`. The engine plugs the source into a Broadway
  pipeline as the producer.

  Implementations must:

    * Implement this behaviour's `child_spec/1` and `start_link/1` so the
      source can be placed under a supervisor.
    * Implement `Broadway.Producer` so events can be consumed by the
      pipeline.
    * Implement `pause/1` and `resume/1` for the Coordinator's
      pause/resume lifecycle commands.

  ## The duty after a failure

  When an event fails, those sent after it must not be committed first: the
  cursor would pass the failed event, and its redelivery would be skipped as a
  duplicate. So Scriba commits nothing more from a producer once one of its
  events has failed. The source has to start over:

    * end the producer process, which Broadway then replaces, and
    * from the new one, send everything that was not acknowledged again, in
      the original order. Events that were acknowledged may be repeated too.

  The failed messages reach the source through its `c:Broadway.Acknowledger.ack/3`,
  and the reason in their `{:failed, reason}` status says what is asked:

  | Reason | What the source does |
  | --- | --- |
  | `{:scriba_replay, reason, delay_ms}` | waits `delay_ms`, then starts over; the delay grows with repeated failures |
  | `{:scriba_held_back, _}` | nothing; an earlier failure has already asked for the replay |
  | `{:scriba_halt, _}` | nothing; the projection is halted, and a replay would not help |

  None of these messages may be treated as acknowledged.

  **A source that does not start over cannot make a projection lose events,
  but it brings it to a halt.** After a failure Scriba calls `c:pause/1` on
  the producer and waits for the replacement. If it has not come thirty seconds
  after the delay, the projection halts, with
  `{:source_did_not_replay, module}` as the reason in `Scriba.info/2`.

  Every event has to be sent by the producer. A message brought into the
  pipeline in another way, such as `Broadway.push_messages/2`, has no place in
  the order; it is not committed, and halts the projection.

  ## Pause semantics

  `pause/1` means **stop yielding new events to the Pipeline.** What
  happens to the source's own buffering DURING pause is adapter-specific:

    * `Scriba.Test.Source` has a finite, bounded queue supplied at
      `start_link/1`. No growth during pause — the source simply stops
      consuming from its own queue.

    * `Scriba.Source.Commanded`'s EventStore subscription keeps pushing
      events into the source's `pending :queue`. Memory grows during
      pause, bounded by however many events the upstream produces in the
      pause window. This is a documented sharp edge. The
      cleaner alternative — unsubscribe on pause, re-subscribe on resume
      from the current cursor — is v0.5 hardening territory.

  A pause lives in the producer, not in the Coordinator, so a Pipeline that
  dies while the projection is paused would otherwise come back emitting: its
  replacement producer starts unpaused. The Coordinator reapplies the pause to
  the new producer before returning to `:paused`, so the pause survives a
  Pipeline restart. It does not survive a Coordinator restart, which is the
  process holding the instruction — that is a restart of the projection as a
  whole, and it comes back `:running`.

  `Scriba.pause/2` returns `:ok` once the pause signal is
  sent to the producer (asynchronous `send/2`). It does NOT wait for
  the source's `handle_info` to run. In-flight events already in
  Pipeline processors or batchers continue through their commit
  lifecycle per architecture §7. Operators should not assume "no
  commits possible" the instant `Scriba.pause/1` returns.
  """

  @callback child_spec(opts :: keyword()) :: Supervisor.child_spec()
  @callback start_link(opts :: keyword()) :: GenServer.on_start()

  @doc """
  Signals the source to stop yielding new events. Implementation MUST be
  non-blocking — Coordinator calls this synchronously from its state
  machine and cannot afford to wait on the source.

  Convention: `send(pid, :scriba_pause)` handled in the source's
  GenStage `handle_info/2`.

  Also called for a producer that has to be replaced after a failure; see
  "The duty after a failure". There, anything but `:ok` is logged and otherwise
  ignored.
  """
  @callback pause(producer_pid :: pid()) :: :ok

  @doc """
  Signals the source to resume yielding new events. After resume, the
  source should drain any accumulated pending demand from its queue.

  Convention: `send(pid, :scriba_resume)` handled in the source's
  GenStage `handle_info/2`.
  """
  @callback resume(producer_pid :: pid()) :: :ok

  # Injected option, not a callback: the Pipeline adds `:scriba_watermark`
  # to every source's opts, carrying `repo:` and `projection:`. A source that
  # can compute a contiguous global position persists it there (see
  # `Scriba.Watermark`); one that cannot ignores the option.
end
