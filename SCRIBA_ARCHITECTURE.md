# Scriba Architecture

> This document is the architectural contract for Scriba. It is
> prescriptive about structure, invariants, and dependencies. It is
> deliberately silent on implementation details that should follow from
> the constraints.

---

## 1. Purpose

**Scriba is a projection engine for Elixir event-sourced systems.** It
keeps read models continuously synchronized with an event stream by
pulling events from a source, routing them to user-defined `handle/2`
callbacks in per-stream order, applying results atomically with
position tracking, and emitting telemetry for operational visibility.

It is **not** an event store, a CQRS framework, a stream processing
engine, a message queue consumer, or a job queue. It composes with
Commanded; it does not replace it.

The user's mental model must remain tiny: *"I write a module with
`handle/2` clauses; Scriba calls them at the right time, in the right
order, exactly the right number of times, and tells me if anything
goes wrong."*

---

## 2. Scope

**In scope**, as shipped:

- `Scriba.Projection` behaviour with `__using__` macro
- `Scriba.Source.Commanded` adapter, including standby subscribe (§13.1)
- `Scriba.Target.Ecto` adapter with atomic position tracking
- Partitioned worker pool with per-stream ordering (modular hash on `stream_id`)
- Seventeen telemetry events (§6.3), including lag on a timer
- Three tables and a versioned migrator (§8, `Scriba.Migrations`)
- The contiguous watermark, and the lag derived from it (§8.5)
- Dead-letter handling, and reading it back with `Scriba.dead_letters/2`
  and `dead_letter_stats/2` (§9)
- `Scriba.reset/2` and the rebuild procedure (`REBUILDING.md`)
- `Scriba.Testing` — running handlers in a test without a pipeline
- Supervision tree
- Property-based tests for the core invariants (see §10)

**Out of scope** (do not build, do not stub, do not "leave room for"):

- LiveView dashboard. Not built, and not planned.
  `broadway_dashboard` discovers Scriba's pipelines through
  `Broadway.all_running/0` and accepts their `{:via, Registry, ...}` names,
  so the page exists already; the ecosystem ships operational UIs as
  companion packages (`oban_web`, `broadway_dashboard`) rather than inside
  the library.
- Lag/throughput metrics beyond raw telemetry events. Note: lag
  shipped after v0.1 as `[:scriba, :projection, :lag]` (§8.5), on the
  `send_after` cadence §7.5 describes. Throughput did not and will not have
  an event of its own — Broadway's batch telemetry and the per-event `:stop`
  events already carry the rate, and a second number could disagree with
  them.
- Online rebuild, shadow targets, swap. Planned, not built. What exists is the
  procedure in `REBUILDING.md`. A `rebuild` or a `swap!` function is not part of
  the plan and will not exist (§4).
- Sources whose position is not a global, monotonic integer. Dedup, cursor
  monotonicity, the watermark and `:start_from` all rest on `:position`
  ordering (`Scriba.Event`); a store with commit/prepare pairs or a vector
  clock is a design question rather than an adapter detail, and is left
  open rather than guessed at.
- Adapters other than Commanded source + Ecto target. Not scheduled, and
  deliberately not prepared for: the target is the transaction boundary
  (§13.2), and an interface with one implementation behind it encodes that
  implementation's assumptions — which is how the acknowledgement defect
  fixed in 0.1.3 survived a green suite. Another adapter gets built when
  someone needs one, with them.
- Multi-target fan-out. Planned, not built.
- Backpressure tuning knobs beyond Broadway defaults. Planned, not built. Since
  0.1.2 the source forwards `:buffer_size`, `:concurrency_limit` and
  `:partition_by` to the event store subscription. That is pass-through to
  the adapter, not a knob Scriba implements, and it was added because the
  adapter default bounds catch-up at roughly 10 events/sec. A buffer above
  1 puts later events in flight behind one that may fail; §9.4 is what
  keeps them from overtaking it.

---

## 3. Non-negotiable design rules

These override any other consideration. If an implementation choice
violates one of these, the choice is wrong.

1. **Correctness over throughput.** Position update is atomic with
   read-model write inside a single `Ecto.Multi`. No exceptions.
2. **Per-stream ordering is preserved.** All events for a given
   `stream_id` route to the same worker via modular hashing, with the
   partition count fixed at projection start.
   Within a worker, events are processed serially. An event that fails is
   not overtaken: nothing sent after it is committed until it has been
   delivered again (§9.4).
3. **No clever metaprogramming.** The `__using__` macro generates a
   thin module. No DSL. No AST manipulation beyond what `defmacro`
   gives you naturally.
4. **Boring, supervised OTP.** A projection is a module. A worker is a
   process under a known supervisor. The supervision tree is
   inspectable in `:observer` and tells the truth about runtime
   structure.
5. **No magic dependencies.** Deps are listed in §11. Adding
   one requires justification. Removing one is fine.
6. **The five-line API is the contract.** See §4. If a feature
   requires breaking that API, the feature is wrong, not the API.

---

## 4. Public API surface

### 4.1 The user-facing projection module

```elixir
defmodule MyApp.Projections.Orders do
  use Scriba.Projection,
    name: "orders",
    source: {Scriba.Source.Commanded, application: MyApp.CommandedApp},
    target: {Scriba.Target.Ecto, repo: MyApp.Repo},
    parallelism: 16

  def handle(%OrderPlaced{} = event, _meta) do
    {:insert, %OrderReadModel{
      id: event.order_id,
      customer_id: event.customer_id,
      status: "pending"
    }}
  end

  def handle(%OrderShipped{order_id: id}, _meta) do
    {:update, OrderReadModel, [id: id], set: [status: "shipped"]}
  end

  def handle(_event, _meta), do: :skip
end
```

`:version` defaults to `1` and is usually omitted; `:partition_by`
defaults to `:stream_id` (the only value supported).
`use Scriba.Projection` enforces required options at compile time and
emits a warning if `:name` matches the legacy `"_v<integer>"` suffix
pattern (per §5, version belongs in its own option, not in the name).

### 4.2 Handler return contract

A handler must return one of:

- `{:insert, schema_struct}` — insert one row
- `{:update, schema_module, filter_keyword, [set: keyword]}` — update by filter
- `{:delete, schema_module, filter_keyword}` — delete by filter
- `{:multi, ecto_multi}` — user-supplied `Ecto.Multi` for arbitrary work
- `:skip` — event acknowledged, no side effect
- `{:error, reason}` — explicit failure (routes to dead-letter, see §9)

**Raising an exception is also valid** and is treated as `{:error, exception}`.

The engine wraps the returned operation in an `Ecto.Multi` together
with the position update, then calls `Repo.transaction/1`. If the
transaction fails, the failure is classified rather than dead-lettered on
the spot: a transient one replays the whole batch, an integrity one is
isolated to the offending event, and a structural one halts the projection
(§9).

#### The `meta` map

The second argument to `handle/2` is a map with these keys:

| Key | Type | Provenance | Purpose |
|---|---|---|---|
| `:id` | `String.t()` | Source-adapter-supplied | Stable event identifier (Commanded UUID, ExESDB id, etc.). Use for idempotency keys, dead-letter correlation, audit trails. **Globally unique** in well-formed event streams. |
| `:stream_id` | `String.t()` | Source-adapter-supplied | Aggregate / partition identifier. Events with the same `stream_id` route to the same processor and are handled in source order (§3 rule 2). |
| `:position` | `non_neg_integer()` | Source-adapter-supplied | Event ordering. Scriba uses this internally for ordered consumption — for cursor tracking, source-side dedup, and `safe_position`. **Not** a stable identifier; do not use for idempotency keys. |
| `:type` | `String.t()` | Source-adapter-supplied | Event type name (e.g. `"OrderPlaced"`). Useful for telemetry filtering or routing within a single `handle/2` clause. |
| `:metadata` | `map()` | Source-adapter-supplied (may be `%{}`) | Arbitrary per-event metadata from the source — correlation IDs, causation IDs, user info, etc. Pass-through; Scriba does not interpret it. |
| `:occurred_at` | `DateTime.t()` | Source-adapter-supplied | Event-time timestamp from the source. Use for time-windowed projections; do not assume monotonicity across the source. |

`:id` and `:position` answer different questions. `:id` answers "is this the
same event I saw before?" (idempotency). `:position` answers "where is this
event in the stream?" (ordering). They are independent: replays and crash
recovery may re-deliver the same `:id` at the same `:position`; partitioning
or out-of-order delivery can never re-deliver the same `:id` at a different
`:position` because in well-formed event streams `:id` is globally unique
and `:position` is determined by the source.

### 4.3 Top-level functions

```elixir
Scriba.start_projection(MyApp.Projections.Orders)
Scriba.start_projection(MyApp.Projections.Orders, parallelism: 32)   # runtime override
Scriba.pause(MyApp.Projections.Orders)
Scriba.resume(MyApp.Projections.Orders)
Scriba.stop(MyApp.Projections.Orders)
{:ok, info} = Scriba.info(MyApp.Projections.Orders)
projections = Scriba.list()

Scriba.dead_letters(MyApp.Projections.Orders, limit: 10)
Scriba.dead_letter_stats(MyApp.Projections.Orders)
{:ok, counts} = Scriba.reset(MyApp.Projections.Orders)   # stopped projections only
```

Every lifecycle function accepts either a projection module (reads
identity from the module's compile-time `__scriba_config__/0`) or a
string name with implicit version 1 (`Scriba.pause("orders")`) or
explicit `(name, version)` (`Scriba.pause("orders", 2)`). The module
form is refactor-safe; the string form is for operator workflows that
only know the projection's name.

`Scriba.start_projection/2`'s overrides keyword **rejects `:name` and
`:version`** with `ArgumentError` — identity is compile-time. To run a
new projection with a different version, declare a separate module
with `version: 2`. Identity-overriding at runtime would silently
create a different projection, almost always a bug.

`Scriba.info/1` returns a `Scriba.Info` struct with `:name`, `:version`,
`:status`, `:source`, `:target`, `:safe_position`, `:stream_positions`,
`:halt_reason` (the cause when `:status` is `:halted`, `nil` otherwise),
`:watermark` and `:lag_ms` (§8.5; both `nil` when there is no watermark to
report), and `:watermark_status`, which says why: `:ok`, `:none` (nothing
recorded), `:unavailable` (the read failed) or `:not_tracked` (no repo).
`:stream_positions` becomes `:truncated` above 1,000 streams. Throughput is
not reported: Broadway's batch telemetry and the per-event `:stop` events
already carry the rate.

`Scriba.list/0` returns `[%{name, version, state}]` for projections
currently registered in `Scriba.Registry`, including those in
`:stopped` state.

`Scriba.Testing` is public but not part of the frozen surface above: it is
test-time only, additive, and free to grow. It runs handlers and commits
through the configured target without a pipeline, and deliberately does not
reimplement the pipeline's retry, dead-letter or dedup decisions.

There is no `rebuild` or `swap!` function, and there will not be, also not when
the online rebuild that §2 lists as planned is built.
Rebuilding is a procedure over the `(name, version)` mechanism (§5),
documented in `REBUILDING.md`: a new version runs side by side, and cutting
over is the application's choice of which read model to query — it is the
only party that knows when that is safe.

`Scriba.reset/2` is the one piece that needed code. It clears a version's
cursors and watermark so it can start over, refuses while the projection is
running (clearing cursors under a live pipeline lets it commit against a
cache that no longer matches the table), and leaves the read model alone
because Scriba does not know which tables a handler writes.

---

## 5. Naming: name vs version

This is a deliberate departure from the `"orders_v1"` string-suffix
pattern used by `commanded_ecto_projections`.

- `name` is the **logical projection identity**. String. e.g. `"orders"`.
- `version` is an **integer**, default `1`. Bumping it creates a
  separate projection that runs side-by-side with the old one until
  the user cuts over.

Position is tracked per `(name, version)` pair. Telemetry metadata carries
both.

---

## 6. Supervision tree

```
Scriba.Application
└── Scriba.Supervisor (one_for_one)
    ├── Scriba.Registry (Registry, keys: :unique — public addresses)
    ├── Scriba.Internals.Registry (Registry, keys: :unique — Broadway internals)
    └── Scriba.Projections.Supervisor (DynamicSupervisor)
        └── per projection (added via Scriba.start_projection/1):
            └── Scriba.Projection.Supervisor (rest_for_one)
                ├── Scriba.Projection.Coordinator (gen_statem)
                ├── Scriba.Projection.Pipeline (Broadway)
                └── Scriba.Projection.WatermarkKeeper (GenServer; none
                    for a projection without a repo)
```

The top-level supervisor also creates three shared ETS tables before
starting any child: the position cache (§8.3); `Scriba.Circuit`'s
per-projection failure state, which must outlive a producer that dies
deliberately on commit failure (§9); and `Scriba.Delivery`'s record of what
has been resolved since the source last started over (§9.4). All are owned by
the supervisor process and live for the application's lifetime.

### 6.1 Why these choices

- **`Registry` with unique keys.** Lookup of coordinator pid by
  projection name. Standard.
- **`DynamicSupervisor` at the projections layer.** Projections are
  added at runtime via `start_projection/1`. They are not declared at
  compile time in the application's supervision tree.
- **`rest_for_one` for the per-projection subtree.** If the
  Coordinator dies (state corruption), the pipeline must restart
  with it. If the pipeline dies, the Coordinator survives — its
  internal lifecycle state is intact. The watermark process is last because
  nothing depends on it: when it dies it is restarted alone. Its crashes count
  against the same budget as every other restart in the subtree, 30 in 60
  seconds, and a database that fails, blocks or is gone does not make it crash.
- **`gen_statem` for the Coordinator** with `:handle_event_function`
  callback mode and `:state_enter`. Pipeline start and stop live in the
  command handlers, not in entry hooks; the only `:enter` clause that does
  anything drops the position cache on `:stopped`. Lifecycle is genuinely a
  state machine:
  `:initializing → :running → :paused → :draining → :stopped`, plus the
  terminal `:halted`. State-entry hooks via `enter` events keep pipeline
  start/stop logic clean. See §7.
- **No singleton `Scriba.PositionStore` GenServer.** Position lives in
  Postgres (authoritative) with one shared ETS cache keyed by
  `{name, version, stream_id}`. See §8. A mediating process would be a
  bottleneck on the commit path.

### 6.2 Process registration

Coordinators register as `{:via, Registry, {Scriba.Registry, {:coordinator, name, version}}}`.
Broadway pipelines register as `{:via, Registry, {Scriba.Registry, {:pipeline, name, version}}}`.
Watermark processes register as `{:via, Registry, {Scriba.Registry, {:watermark, name, version}}}`.
Per-projection supervisors register as
`{:via, Registry, {Scriba.Registry, {:projection_supervisor, name, version}}}`.
Broadway's own internal processes use `Scriba.Internals.Registry` instead,
so the public registry stays readable.

### 6.3 Telemetry event surface

Seventeen events fire. `Scriba.Telemetry`'s moduledoc is the catalog users
read; this table is the same surface, and changing one without the other is
a release-gate failure (§14). Throughput has no event of its own — Broadway
already emits the rate — and adding one here means amending §2 first.

| Event | Emitter | Measurements | Metadata |
| --- | --- | --- | --- |
| `[:scriba, :projection, :event, :start]` | `handle_message/3` via `:telemetry.span/3` | `monotonic_time`, `system_time` | `projection`, `event_type`, `stream_id`, `position`, `telemetry_span_context` |
| `[:scriba, :projection, :event, :stop]` | same | `duration`, `monotonic_time` | same as `:start` |
| `[:scriba, :projection, :event, :exception]` | same | `duration`, `monotonic_time` | start metadata + `kind`, `reason`, `stacktrace` |
| `[:scriba, :projection, :batch, :stop]` | `handle_batch/4` — two sites: the whole-batch commit, and the per-event fallback pass once it resolves everything | `duration`, `batch_size` | `projection` |
| `[:scriba, :projection, :dead_letter]` | `handle_batch/4`, one per dead-lettered event after the Multi commits — both from the batch path and from the per-event fallback, which is the usual route for commit failures | `system_time` | `projection`, `position`, `stream_id`, `event_type`, `error_kind` |
| `[:scriba, :projection, :started]` | `Scriba.Projection.Coordinator` (first `:initializing → :running`, fires once per Coordinator-process lifetime; Pipeline DOWN→re-running does NOT re-fire) | `system_time` | `projection` |
| `[:scriba, :projection, :paused]` | `Scriba.Projection.Coordinator` (on `:running → :paused`, after source pause signal sent) | `system_time` | `projection` |
| `[:scriba, :projection, :resumed]` | `Scriba.Projection.Coordinator` (on `:paused → :running`, after source resume signal sent) | `system_time` | `projection` |
| `[:scriba, :projection, :event, :skipped]` | `handle_message/3`; for `:dedup` also `handle_batch/4`, right before the commit (§9.4), in which case the handler had run | `system_time` | `projection`, `reason` (`:dedup` or `:handler`), `event_type`, `stream_id`, `position` |
| `[:scriba, :projection, :cache_initialized]` | `Scriba.Position.init_cache/3` | `wiped_count`, `preloaded_count` | `name`, `version`, `source` |
| `[:scriba, :source, :standby]` | the source, on each failed subscribe attempt; `reason` is `:subscription_already_exists` when another subscriber holds the name, and whatever the event store or the call failed with otherwise | `attempt`, `retry_in_ms` | `subscription`, `reason` |
  | `[:scriba, :source, :subscribed]` | the source, on acquiring the subscription | `attempts` | `subscription` |
  | `[:scriba, :source, :batch, :failed]` | the source's acknowledger (a batch did not commit; nothing was acknowledged) | `count` | `subscription`, `reason` |
| `[:scriba, :projection, :lag]` | `Scriba.Projection.WatermarkKeeper`, on a `send_after` timer (`:lag_interval`, default 5s, `0` disables) | `lag_ms`, `watermark` | `projection`, `status` |
  | `[:scriba, :projection, :halted]` | `handle_batch/4` — a structural failure, a batch in which every attempted write failed on integrity grounds, or a message that did not come from the source; `Scriba.Projection.Coordinator` — a pipeline process lost five times in a row, or a source that did not replay (§9.4) | `system_time` | `projection`, `reason`, `failure` (a SQLSTATE label, or a description of the cause) |
| `[:scriba, :projection, :batch, :held_back]` | `handle_batch/4`, once per batch that holds events sent after a failure or arriving after a halt | `count` | `projection`, `reason` (`:replay` or `:halted`) |
| `[:scriba, :projection, :pipeline_process_lost]` | `Scriba.Projection.Coordinator`, when a processor, the batcher or the batch processor died and no failure had been reported for that delivery | `system_time`, `restart_in_ms` | `projection`, `reason` (the exit reason) |

Conventions:

- `projection` is `%{name: String.t(), version: pos_integer()}`.
- `event_type` is `event.type` (source-adapter-supplied; e.g. `"OrderPlaced"`).
- The exception event uses Erlang's span shape — `kind` / `reason` /
  `stacktrace` in **metadata**, not measurements. `:telemetry.span/3`
  re-raises after emission, so Broadway still observes the failure and
  marks the message. Retry and dead-letter routing wrap **outside** this
  span, intercepting before Broadway's default failure path.
- An event that dedup stops before its handler emits no per-event span —
  there was no handler call to measure. Dedup and a `:skip` handler return emit
  `[:scriba, :projection, :event, :skipped]` instead, distinguished by
  `reason` (`:dedup` or `:handler`). Skip is the only outcome that leaves
  no other trace, so without this event the conservation identity
  `delivered == rows + dead letters + skipped` cannot be closed.
- Batch `:stop` is emitted only on the success branch (Multi committed).
  There is no batch-failure counterpart: failure is observable through
  `[:scriba, :source, :batch, :failed]` and `[:scriba, :projection, :halted]`,
  which say different things (§9). Events held back behind a failure are
  not failures themselves: they emit `:held_back` and nothing else.
  `batch_size` counts messages Broadway
  saw, including those whose handler returned `:skip` — they consumed
  pipeline capacity.
- Two events come from outside the Pipeline and Coordinator:
  `[:scriba, :projection, :cache_initialized]` fires from
  `Scriba.Position.init_cache/3` (`source` is `:postgres` or `:empty`), and
  `[:scriba, :source, :batch, :failed]` fires from the source's
  acknowledger, because that is where the consequence lands.

---

## 7. The Coordinator state machine

`Scriba.Projection.Coordinator` is a `gen_statem` with callback mode
`[:handle_event_function, :state_enter]`.

### 7.1 States

- `:initializing` — coordinator started; polling for Pipeline producer
  registration. Brief transient state. Once the producer is up it
  transitions automatically to whichever of `:running`, `:paused` or
  `:halted` the previous Pipeline was lost from — `:running` on a first
  start (§7.2).
- `:running` — Pipeline is live, producer is monitored, events flow
  source → processors → batchers → target.
- `:paused` — source has been signaled to stop yielding new events.
  Pipeline tree stays alive (processors, batchers, target state all
  intact); in-flight events finish their commit lifecycle. Coordinator
  alive; position frozen modulo in-flight settle.
- `:draining` — pipeline received stop signal, finishing in-flight batch
- `:stopped` — terminal; supervisor will not restart
- `:halted` — terminal. Either a batch failed with a structural error, or
  every attempted write in a batch failed on integrity grounds and
  `Scriba.Circuit` read that as a schema the handler no longer matches (§9).
  Neither replay nor dead-lettering resolves either. The Pipeline tree stays
  alive but nothing in the halting batch is acknowledged and nothing after it
  is committed, not even by a replacement Pipeline, so nothing is lost;
  work the per-event pass had already committed before reaching the offending
  event stands, and dedup filters it on redelivery. The state carries the
  cause, which `Scriba.info/2` exposes as `:halt_reason`. Three further causes
  lie outside the schema: a pipeline process lost five times in a row, a
  source that did not replay, and a message that did not come from the source
  (§9.4).

### 7.2 Transitions

```
:initializing -- producer registered --> :running
:running      -- pause                --> :paused
:paused       -- resume               --> :running
:running      -- stop                 --> :draining --> :stopped
:paused       -- stop                 --> :stopped     (direct terminate)
:running      -- Pipeline DOWN        --> :initializing --> :running
:paused       -- Pipeline DOWN        --> :initializing --> :paused
:halted       -- Pipeline DOWN        --> :initializing --> :halted
any           -- structural failure   --> :halted       (terminal; the
                                         halt cast is accepted from every
                                         state except :halted itself)
:running      -- process lost x5      --> :halted       (also from :paused)
:running      -- source did not replay --> :halted      (also from :paused)
:halted       -- stop                 --> :stopped
any           -- crash                --> (supervisor restarts to :initializing, then auto-:running)
```

`pause` and `resume` are rejected from `:halted` with
`{:error, {:invalid_state, :halted}}`. `stop` is the way out, once the
schema or permission that caused the halt has been fixed.

A Pipeline can die from any of the three states that keep one alive, and each
returns to the state it was lost from rather than to `:running`. The
distinction matters for `:paused`: a pause lives in the producer and the
replacement producer starts unpaused, so the Coordinator reapplies it before
returning to `:paused`. A halt needs nothing reapplied — its cause is a schema
or a permission, which the replacement Pipeline meets in the same way — but it
must not be cleared by a restart nobody asked for. In all three cases the
replacement is monitored: keeping the dead reference would leave the
Coordinator beside a Pipeline it had stopped watching.

None of this survives a *Coordinator* restart. The Coordinator is the process
holding the instruction, so a projection whose Coordinator crashes comes back
`:initializing` and then `:running` — the last row of the table above, a
restart of the projection as a whole.

`:running → :paused` is a **held-demand** transition, not
stop-and-restart. The Coordinator calls `Source.pause/1` on the
Broadway producer pid — the source flips a `paused: true` flag in its
GenStage state and accumulates demand without dispatching. The Pipeline
tree (processors, batchers, target state) stays alive. Resume reverses
the signal; accumulated demand drains from the source's queue.

Illegal command/state combos return `{:error, {:invalid_state, state}}`
with no idempotency — `pause` on `:paused` and `resume` on `:running`
are errors, not no-ops. Callers wanting idempotent semantics check
`Scriba.info/2` first or pattern-match the matching-state error case
as success.

### 7.3 State data

Keep the Coordinator's state struct **small**:

```elixir
%{
  name: String.t(),
  version: pos_integer(),
  source_spec: tuple(),
  target_spec: tuple(),
  handler: module(),
  parallelism: pos_integer(),
  repo: module(),
  supervisor_pid: pid() | nil,
  pipeline_pid: pid() | nil,
  pipeline_ref: reference() | nil,
  started: boolean(),          # gates once-per-lifetime :started telemetry
  halt_reason: term() | nil,   # surfaced by Scriba.info/2 as :halt_reason
  replay_grace: non_neg_integer(),
                               # how long a source may take to replay (§9.4)
  workers_of: pid() | nil,     # the Pipeline whose processes are watched
  worker_refs: map(),          # their monitors (§7.4)
  lost: {term(), reference() | nil} | nil,
                               # why one died, and in which delivery
  ready_state: :running | :paused | :halted
                               # state a re-monitored Pipeline returns to;
                               # reset to :running once honoured (§7.2)
}
```

Position lives in Postgres + ETS and does not belong in the Coordinator.
Metrics are not kept at all: telemetry events carry them out.

### 7.4 Pipeline supervision

The Coordinator does NOT supervise the Broadway pipeline directly. The
pipeline is a sibling under the projection's `rest_for_one`
supervisor. The Coordinator monitors the pipeline pid via
`Process.monitor/1` for observation only — restart is the supervisor's
job, not the Coordinator's.

It also monitors the processes that hold events between the producer and the
commit: the processors, the batcher and the batch processor. Broadway replaces
one that dies, but not the events it held, and the producer does not know they
are gone. The Coordinator therefore stops the Pipeline, after a backoff, and
its supervisor starts a new one, which makes the source send them again. The
processes are found through `Broadway.topology/1`. A Pipeline in which their
number is not `parallelism + 2` refuses to start, and no handler runs before
all of them are monitored. The producer is not watched this way: it ends on
purpose, and its end is a replay.

### 7.5 Periodic timers — `state_timeout` is the wrong primitive

The Coordinator has no periodic timer. The one the projection needs, for the
lag event, belongs to the watermark process (§8.5). This note says why adding
one here would go wrong.

`gen_statem`'s `state_timeout` action **resets on every event in that
state**. The Coordinator already uses `state_timeout` for the
pipeline-pid lookup poll (one-shot, re-armed only when the lookup returns
`:pending`, or when the producer disappears between being monitored and
having a pause reapplied) — that pattern is correct because the timer is
event-driven, not periodic.

A **periodic** timer (e.g. "emit lag every 1s") cannot use
`state_timeout`: under any non-trivial event load in `:running`, the
timer is reset before it fires and the emission silently stops. This
fails open in tests (low event volume → timer fires) and fails closed
in production (high event volume → timer never fires). The kind of
subtle bug that hides for months.

For periodic timers in the Coordinator, use either:

  - `Process.send_after(self(), :tick, interval_ms)` self-message,
    re-armed in the `:info` handler, OR
  - `:erlang.start_timer/3` with explicit reference tracking.

Both are independent of state-event flow. The send_after pattern is
shorter.

---

## 8. Position tracking

### 8.1 Authoritative storage: Postgres

```sql
CREATE TABLE scriba_positions (
  projection_name varchar(255) NOT NULL,
  projection_version int NOT NULL,
  stream_id varchar(255) NOT NULL,
  position bigint NOT NULL,
  updated_at timestamp(6) NOT NULL,   -- Ecto :utc_datetime_usec
  PRIMARY KEY (projection_name, projection_version, stream_id)
);
```

The cursor is **per stream**, not per projection: per-stream ordering is
the guarantee (§3), so each stream carries its own position and a slow
stream never holds back a fast one. A secondary index on
`(projection_name, projection_version)` serves the whole-projection reads.

```sql
CREATE TABLE scriba_watermarks (
  projection_name varchar(255) NOT NULL,
  projection_version int NOT NULL,
  position bigint NOT NULL,
  occurred_at timestamp(6),          -- Ecto :utc_datetime_usec, nullable
  updated_at timestamp(6) NOT NULL,
  PRIMARY KEY (projection_name, projection_version)
);
```

Migrations are versioned: version 1 is `scriba_positions` and
`scriba_dead_letters`, version 2 adds `scriba_watermarks`. A fresh install
calls `Scriba.Migrations.up/1` with no arguments; an existing one adds a
migration calling `up(from: 1)`. Every step is idempotent, because an app's
original migration called `up()` — which means "latest" — and would
otherwise create version 2 on a fresh database and then collide with the
upgrade migration. Users invoke all of it from their own migration files;
Scriba keeps no migration state of its own.

### 8.2 Atomic update with read-model write

Every event commit looks like:

```elixir
Multi.new()
|> apply_handler_results(handler_returns)          # user's intent, one step per event
|> Scriba.Position.multi(...)                      # one {:scriba_position, stream_id} step per stream
|> Repo.transaction()
```

Each cursor step is an upsert, not an update, and the new value is
`GREATEST(existing, incoming)`:

```sql
INSERT INTO scriba_positions
  (projection_name, projection_version, stream_id, position, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (projection_name, projection_version, stream_id)
DO UPDATE SET position = GREATEST(scriba_positions.position, EXCLUDED.position),
              updated_at = EXCLUDED.updated_at
```

Monotonicity is enforced by the storage layer rather than by the pipeline, so
a redelivered older event cannot move a cursor backwards no matter what order
batches commit in: `GREATEST` guards the durable cursor, and
`Scriba.Position.cache_put/4` guards the ETS copy that dedup reads.

If the transaction fails, neither the read-model write nor the
position update is applied. What happens next is decided by the failure's
class, not by a retry counter: the per-event retry policy wraps only the
handler call, never the commit. A transient failure replays the whole batch
after a `Scriba.Circuit` backoff, an integrity failure is isolated to the
offending event and dead-lettered, and a structural failure halts the
projection (§9).

### 8.3 ETS cache layer

**One shared table for the whole BEAM**, named `Scriba.Position.Cache` and
created by the top-level supervisor, which owns it for the application's
lifetime. Shared rather than per-projection because a per-projection table
needs a per-projection atom, and atoms are never garbage-collected — a
system that starts and stops projections dynamically would leak them.
Rows are keyed by `{name, version, stream_id}`, so projections do not see
each other's entries.

```elixir
:ets.new(Scriba.Position.Cache, [
  :set, :public, :named_table,
  {:write_concurrency, true},
  {:read_concurrency, true},
  {:decentralized_counters, true}
])
```

Workers update the cache after a successful commit, and only ever forwards —
`cache_put/4` refuses a position below the one already cached. The cache is
**not authoritative** — it is a hot-read optimization for `Scriba.info/2` and
for dedup against redelivered events. `Scriba.Position.init_cache/3` wipes and preloads one
projection's entries once per Coordinator-process lifetime, from the
Coordinator's `init/1`, so that pause → resume preserves the cache that
dedup depends on while a Coordinator crash rebuilds it from Postgres.
The preload is capped at 10,000 rows; streams beyond the cap fall back to
a lazy read on first use.

### 8.4 No PositionStore process

There is no GenServer mediating position reads or writes. Workers
write directly to Postgres (inside their Multi) and to the ETS cache.
Dedup reads from ETS first and falls back to Postgres on a miss.
`Scriba.info/2` reads its positions from ETS alone, so streams beyond the
preload cap are absent from it until they are touched.

### 8.5 The contiguous watermark

Per-stream cursors cannot say where a *projection* is. A minimum across them
counts only streams that have been written to; a maximum counts work sitting
above an event still in flight. `scriba_watermarks` holds one row per
`(name, version)` with the highest position `P` such that every event at or
below `P` is accounted for — committed, skipped or dead-lettered — with no
gap beneath it.

The source computes it: `Scriba.Source.Commanded` already derives exactly
this number to acknowledge safely (§13.1), so persisting it is a write, not a
second calculation. The projection's watermark process writes it, **outside**
the commit transaction and throttled — roughly one per second while events are
in flight, flushed immediately once the queue drains, so an idle projection does
not sit on a stale number.

Consequently the stored watermark can trail what was applied and can never
run ahead of it. That asymmetry is the whole point: resuming from a stale
watermark redelivers events that dedup absorbs, while resuming from one that
ran ahead skips events that never committed. Only one of those is
recoverable.

**Nothing that decides waits for the watermark.** A write or a read can block
for as long as the database makes it wait. The producer decides when to start
over, and the Coordinator which delivery a lost process belongs to, whether a
source replayed and when to halt; a late decision can be a wrong one. So one
supervised process per projection, `Scriba.Projection.WatermarkKeeper`, does
all of this work and nothing else (§6):

- The producer sends it the acknowledged position and goes on. Positions that
  arrive while a write runs wait, and only the furthest of them is written
  next. The throttle and the record of what was written are kept there, not in
  the producer.
- It reads the watermark on a timer for `[:scriba, :projection, :lag]`, and asks
  the Coordinator for the `status` in that event. A Coordinator that does not
  answer within a second costs that one event.
- A failure is logged when it starts and when it ends.

A position is lost when its write fails, or when the process is being restarted
as it is sent. Nothing repeats it: the stored watermark stays behind until the
next event is acknowledged. `watermark_status: :ok` in `Scriba.info/2` therefore
means that the read succeeded, not that the number is current. A late write is
harmless, because `GREATEST` refuses to move the row backwards.

`Scriba.reset/2` asks the process of a stopped projection to finish first, since
a write that ended after the row was deleted would put it back. When the
projection's processes are gone there is nobody to ask: a write that was running
died with them, and Postgrex (0.22.1) asks the database to cancel the statement.

The row also carries the `occurred_at` of the event at that position, which
makes `now() - occurred_at` the projection's lag in time. Event-count lag is
not obtainable at all: Commanded's event store adapter behaviour exposes no
head position to read a projection's distance from.

---

## 9. Error handling and dead-letter

A commit can fail three ways, and they do **not** share a response:

1. The handler returns `{:error, reason}` — explicit. Retried per §9.1,
   then dead-lettered.
2. The handler raises — caught, converted to `{:error, exception}`, and
   treated as case 1.
3. The Multi transaction fails — a database-level error affecting the whole
   batch. Never dead-lettered on the strength of the batch failure alone:
   `Scriba.Failure` classifies the SQLSTATE and the engine picks a response
   that terminates —

   - `:transient` (classes 08, 53, 57, serialization failures, deadlocks) —
     nothing is acknowledged, the producer dies, the subscription rewinds and
     the batch is replayed with backoff.
   - `:integrity` (classes 22 and 23, constraint errors, invalid changesets)
     — deterministic and specific to one event, so the batch is retried
     per-event and the offending events are dead-lettered while the rest
     commit. Two outcomes qualify that: if any event is left unresolved the
     batch is *replayed* rather than partially acknowledged (committed work
     stands, dedup filters it on redelivery), and if **every** attempted
     write failed on integrity grounds, `Scriba.Circuit` weighs the blast
     radius rather than dead-lettering blindly: more than one write attempted
     and all of them failing is a schema the handler no longer matches, so it
     halts at once; a single-event batch is ambiguous, so it dead-letters and
     halts only if three such batches run with nothing committing. Either way
     the stream is not drained into `scriba_dead_letters` over an empty read
     model.
   - `:structural` (class 42 and anything unrecognised) — schema or
     permissions do not match the code, which no replay can fix. The
     projection halts (§7.1) and stays loud.

Guessing from "did some events succeed?" is what this replaces: partial
success measures uniformity, not determinism, and it is wrong in both
directions.

Dead-lettered events are written to:

```sql
CREATE TABLE scriba_dead_letters (
  id bigserial PRIMARY KEY,
  projection_name varchar(255) NOT NULL,
  projection_version int NOT NULL,
  position bigint NOT NULL,
  stream_id varchar(255),
  event_type varchar(255),
  event_data jsonb NOT NULL,
  error_kind varchar(64) NOT NULL,
  error_message text,
  error_stacktrace text,
  occurred_at timestamp(6) NOT NULL DEFAULT now()   -- Ecto :utc_datetime_usec
);
```

`error_kind` can contain the name of a constraint or of an exception. One longer
than 64 characters is shortened: its first 53 characters, `...`, and eight digits
of a hash of the whole. The same kind always gives the same value, in the table,
in telemetry and in `Scriba.dead_letter_stats/2`, and `error_message` then begins
with the whole one.

### 9.1 Retry policy

Default: 3 attempts with exponential backoff (100ms, 1s, 10s) before
dead-lettering. Configurable per projection via
`retry: [max_attempts: N, backoff: [...]]`. `retry: false` opts out —
one attempt, immediate dead-letter on failure.

**What retries:** `{:error, _}` handler returns AND raised exceptions
(per §4.2 "Raising is treated as `{:error, exception}`"). Same backoff
schedule for both.

**What doesn't retry:** Multi-transaction failures (case 3 in §9 above)
leave the batch unacked; the source re-delivers later. From the retry
policy's perspective this is "batch never started" — the per-event
retry counter doesn't increment for case-3 failures.

**Implementation:** in-handler retry loop with `Process.sleep/1`
between attempts. Sleeping inside `handle_message` blocks ONE processor
(per-partition); other processors continue independently, and the
batcher keeps shipping batches via `batch_timeout`. Per-stream ordering
is preserved within the stuck processor's partition. Pipeline restart
during sleep resets the retry counter to 0 via source re-delivery from
the durable cursor — no per-message retry state to persist. This is the
right primitive (vs `Process.send_after/3`, which doesn't fit
Broadway's processor model).

**Backoff list semantics:** entries are the sleeps BETWEEN attempts.
N attempts need N-1 sleeps, so `length(backoff) >= max_attempts - 1`
is validated at projection start. Default `[100, 1000, 10000]`
over-provisions one entry — the third is unused at default
`max_attempts: 3` but available if `max_attempts` is bumped to 4
without overriding backoff.

**Telemetry:** each retry attempt re-invokes `:telemetry.span/3`,
producing its own `:event :start` / `:event :stop` / `:event :exception`
triple. Operators counting `:event :start` events per
`{stream_id, position}` can detect retry activity; the metadata carries no
event id. There is no dedicated `:event :retry` event.

**Dead-letter after exhaustion:** the final failure result (original
`{:error, _}` or `{:exception, _, _}`) is what routes to dead-letter,
unchanged. No "retry_exhausted" wrapper — `error_kind` reflects the
actual failure cause. The retry layer is transparent to dead-letter
routing (§9 case 1 and case 2 paths).

### 9.2a Reading the table

`Scriba.dead_letters/2` and `Scriba.dead_letter_stats/2` query
`scriba_dead_letters` directly rather than asking a process, because dead
letters outlive the projection that produced them and are most often read
after it has halted or stopped.

Replay is deliberately absent. `event_data` is serialized for storage —
`DeadLetter.build_row/3` turns `__struct__` into a string — so a row is a
record of what failed, not a value that can be re-dispatched. A replay would
have to read the event from the source by position, which needs a Source
callback that does not exist, and an ordering policy: re-applying event 5
after its stream has committed 9 breaks the per-stream ordering guarantee
(§3 rule 2) unless the projection is rebuilt instead.

### 9.2 The crucial choice: skip and continue

When an event is dead-lettered, the position **advances past it**.
This is deliberate. The alternative — blocking the projection until
the bad event is resolved — stops every subsequent event for one bad one,
and does it silently. Dead letters can be read back with
`Scriba.dead_letters/2` and `Scriba.dead_letter_stats/2`; there is no replay
function, and §9.2a says why.

Document this clearly in the README. It's a sharp edge but the right
default.

### 9.3 Telemetry on dead-letter

Emit `[:scriba, :projection, :dead_letter]` with metadata
`projection` (name and version), `position`, `stream_id`, `event_type` and
`error_kind`, so operators can alert on it.

---

### 9.4 What follows a failed event

With more than one event in flight, later events of a stream can be on their
way to the commit when an earlier one fails. If they commit, the cursor passes
the failed event and dedup discards its redelivery, so it is lost without a
trace. Two rules prevent that. Both rest on numbering: the producer stamps
each event with the *delivery* it belongs to, which is everything one producer
process sends, and with a number that counts the events of its partition.

1. **Nothing may be missing.** The batch processor commits an event only if
   the one numbered before it, in the same partition and delivery, was
   resolved: committed, skipped or dead-lettered. An event that died with its
   process leaves a gap nothing can cross.
2. **A delivery that failed is finished.** After the first failure no event of
   that delivery is handled or committed, of any stream. The next producer
   opens a new delivery and starts from the last acknowledgement.

Counting per partition rather than per stream keeps `Scriba.Delivery`'s record
at one row per partition. It is stricter, never laxer, because a stream belongs
to one partition. Both rules need batches to commit one at a time, so the
batcher's concurrency is fixed at 1.

Consequences:

- One failure is one `[:scriba, :source, :batch, :failed]` event and one
  backoff step, however many batches were in flight.
- Only a batch that moved a cursor resets the backoff. After a replay the
  first batches can be duplicates, which prove nothing.
- Handlers are not called for events behind a failure, except for those a
  processor received together with one that failed in its handler; Broadway
  hands over up to ten at a time.
- A halt is recorded beside the delivery and lasts until a new Coordinator
  starts, so a replacement Pipeline commits nothing either.
- A process lost with no failure before it takes a backoff step. The fifth loss
  in a row, with no cursor moved in between, halts the projection with
  `{:pipeline_process_lost, reason}`: an event whose handler kills its process
  does so at every replay.
- A source that does not start a new delivery (§13.1) leaves the projection
  standing. Thirty seconds after the backoff it halts with
  `{:source_did_not_replay, module}`. For `Scriba.Source.Commanded` the thirty
  seconds begin five seconds later: one acknowledgement can be waiting for the
  event store when the failure is reported, and that call takes up to five.
  After a failure the source makes no further one.
- A message without a number was not sent by the producer, for example one from
  `Broadway.push_messages/2`. It is not committed, and the projection halts with
  `{:unnumbered_message, details}`.

A delivery can also end while one of its commits is still running, when the
subscription or the producer dies (§13.1). The same events then arrive again
and pass the check before the handler, because the cursor has not moved yet.

**Whether an event was already committed is therefore decided in the batch
processor, immediately before its batch commits.** Commits are serialised
there, so by then the running one has ended. The check before the handler asks
the same question with the same function, and is an optimisation: it spares the
handler its work. Events found committed are left out and the rest of the batch
commits. An event left out counts as resolved, so it leaves no gap, and is
reported as `[:scriba, :projection, :event, :skipped]` with reason `:dedup`.

The decision is exact for one node and for commits whose outcome is known. It
does not cover a commit whose answer was lost, or whose process was gone before
it ended, and not a second node: the commit itself does not compare positions
with the stored cursor. In those cases an event can be applied **twice**.

## 10. Property tests

P1, PD2, PD3 and the two properties of §10.5 are `StreamData` properties; the
§10.4 tests are plain ExUnit cases. P1 needs no database; everything in `test/property_db/` does,
and is excluded when `SCRIBA_TEST_DB_*` is unset. `mix test.fast` excludes
all of them.

### 10.1 P1 — Per-stream ordering

`test/property/ordering_test.exs`, 1,000 runs, no database.

For any stream S, the events that reach the target do so in source order.
Generator: events with monotonic per-stream sequence numbers, multiple
streams interleaved. Assertion: the positions the target committed, grouped
by stream, are sorted — read from the test target's commit log rather than
from `handle/2`, so it measures what was durably applied.

### 10.2 PD2 — Position consistency

`test/property_db/pd2_position_consistency_test.exs`, 200 runs, real Postgres.

Every read-model row has a `scriba_positions` row whose cursor is ≥ that
event's position — the read model can never drift ahead of the cursor. This
is what the Multi atomicity of §8.2 buys, asserted against a real database
rather than a double.

### 10.3 PD3 — Cursor resume

`test/property_db/pd3_cursor_resume_test.exs`, 100 runs, real Postgres.

Two phases per iteration: run a projection to completion, then start a new
one with the same `(name, version)` and `:start_from` set to the committed
cursor. Source-side filtering must drop every event at or below it, so the
read model and `scriba_positions` are untouched by the second start. This is
the resume-after-restart guarantee.

### 10.4 Supporting real-Postgres tests

- `e3_fault_injection_test.exs` — induces real Postgres failures (constraint
  violation, missing column) and asserts the whole path: error → classifier →
  pipeline response → dead-letter row or halt, with the conservation identity
  `events in == read-model rows + dead letters + skipped` held throughout.
- `multi_key_collision_test.exs` — a batch merged into one `Ecto.Multi`
  collides on duplicate step keys where the per-event transactions of
  `commanded_ecto_projections` did not.
- `sandbox_harness_test.exs` — foundation test for the shared-mode Ecto
  sandbox the others depend on.
- `position_repo_test.exs` — the repo-backed half of `Scriba.Position`: the
  preload `Coordinator.init/1` runs, the per-stream lazy load the Pipeline
  falls back to on a cache miss, and the direction each fails in. Its
  counterpart `test/scriba/position_test.exs` passes no repo, so without this
  the paths that make the cache trustworthy after a restart were unexercised.
- `watermark_test.exs`, `lag_telemetry_test.exs`, `reset_test.exs`,
  `dead_letter_inspection_test.exs`, `test_helpers_test.exs` — the same
  treatment for the watermark, lag telemetry, `Scriba.reset/2`, dead-letter
  queries and `Scriba.Testing`. All against real Postgres, because every one
  of them is ultimately SQL.

`bench/test/` holds what needs a real *event store* rather than a real
database: acknowledgement loss under a straggler, one failed commit with
hundreds of events in flight, a subscription process that dies, standby
takeover, the watermark end to end,
subscription contention, and the `broadway_dashboard` integration.

### 10.5 Failures with events in flight

`test/property_db/commit_order_after_failure_test.exs` and
`test/property_db/recovery_after_failure_test.exs`, 100 runs per property, real
Postgres with commits that are not rolled back.

`Scriba.Source.Commanded` runs against an in-memory event store that honours
`:buffer_size` and resumes from the last acknowledgement. Up to three events
fail once each, at random positions, over random buffer sizes, parallelism and
batch sizes. In the first property the failures are transient. In the second
they are of any kind: transient, integrity, structural, an exit in the handler
or the commit, or a killed processor, batcher or batch processor. Assertion:
every event is applied exactly once, or dead-lettered exactly once if its
failure was an integrity failure. The database and the event store do not fail
here, and the Coordinator is not killed.

Effectively-once under crash schedules that also hit the Coordinator and the
source is **not** covered by a property test. The design for one is deferred
(`docs/post-v0.1.md`).

---

## 11. Dependencies

```elixir
defp deps do
  [
    {:broadway, "~> 1.1"},
    {:ecto_sql, "~> 3.11"},
    {:postgrex, "~> 0.17"},
    {:telemetry, "~> 1.2"},
    {:jason, "~> 1.4"},

    # Optional at runtime, all environments — only Scriba.Source.Commanded
    # needs it, and that module guards with Code.ensure_loaded?/1.
    {:commanded, "~> 1.4", optional: true},

    # dev/test only
    {:stream_data, "~> 1.0", only: [:dev, :test]},
    {:ex_doc, "~> 0.31", only: :dev, runtime: false},
    {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
    {:dialyxir, "~> 1.4", only: [:dev], runtime: false}
  ]
end
```

Notes:
- `:commanded` is `optional: true` — Scriba should compile and run
  without it. Only `Scriba.Source.Commanded` requires it; that
  module guards with `Code.ensure_loaded?/1`.
- No `:gen_state_machine`. Use Erlang's built-in `:gen_statem`
  directly. One less dep.
- No metrics library. Telemetry events only — attaching them to
  `telemetry_metrics` or anything else is the consumer's choice, not a
  dependency Scriba imposes.

---

## 12. File layout

```
scriba/
├── .credo.exs
├── .env.local.example
├── .formatter.exs
├── .gitattributes
├── .gitignore
├── CHANGELOG.md
├── LICENSE                       # Apache-2.0
├── MIGRATION.md                  # ships in the package
├── REBUILDING.md                 # ships in the package
├── README.md
├── SCRIBA_ARCHITECTURE.md        # this file; ships in the package
├── docker-compose.yml            # dev Postgres on 5433
├── docker/
├── bench/                        # separate Mix project: throughput harness,
│                                 #   plus tests needing a real event store
├── examples/
│   └── bank/                     # separate Mix project: runnable example
├── docs/
│   ├── post-v0.1.md              # deferred design notes (repo only)
│   └── internal/                 # gitignored working documents
├── config/
│   ├── config.exs
│   └── test.exs                  # SCRIBA_TEST_DB_* gating
├── dev/                          # release tooling; compiled in dev and test
│   └── mix/tasks/scriba.gate.ex  # mix scriba.gate (§14); not shipped
├── mix.exs
├── mix.lock
├── lib/
│   ├── scriba.ex                 # public API: lifecycle, info, list,
│   │                             #   dead_letters, dead_letter_stats, reset
│   ├── scriba/
│   │   ├── application.ex
│   │   ├── supervisor.ex
│   │   ├── registry.ex
│   │   ├── event.ex              # %Scriba.Event{} — the engine's event shape
│   │   ├── projection.ex         # the __using__ macro + behaviour
│   │   ├── projections/
│   │   │   └── supervisor.ex     # DynamicSupervisor
│   │   ├── projection/
│   │   │   ├── supervisor.ex     # rest_for_one per projection
│   │   │   ├── coordinator.ex    # gen_statem
│   │   │   ├── pipeline.ex       # Broadway module
│   │   │   └── watermark_keeper.ex  # writes the watermark, emits the lag (§8.5)
│   │   ├── source.ex             # behaviour
│   │   ├── source/
│   │   │   └── commanded.ex
│   │   ├── target.ex             # behaviour
│   │   ├── target/
│   │   │   ├── ecto.ex
│   │   │   └── test.ex           # in-memory, for property tests
│   │   ├── position.ex           # functions over Postgres + ETS, no process
│   │   ├── watermark.ex          # contiguous global position per projection
│   │   ├── dead_letter.ex
│   │   ├── failure.ex            # SQLSTATE → :transient | :integrity | :structural
│   │   ├── circuit.ex            # per-projection failure state, outlives the producer
│   │   ├── delivery.ex           # what is resolved of the current delivery (§9.4)
│   │   ├── info.ex               # %Scriba.Info{} — what Scriba.info/2 returns
│   │   ├── reset.ex              # clears cursors, watermark, optional dead letters
│   │   ├── partitioner.ex        # modular hash over stream_id
│   │   ├── telemetry.ex          # event-catalog moduledoc; no runtime code
│   │   ├── testing.ex            # Scriba.Testing — user-facing test helpers
│   │   ├── migrations.ex         # up/0, down/0 for users to call
│   │   └── errors.ex             # Scriba.BatchCommitError
└── test/
    ├── test_helper.exs
    ├── scriba_test.exs
    ├── support/                    # repo, migrations, generators, test doubles
    ├── scriba/                     # unit tests, mirroring lib/
    ├── property/
    │   └── ordering_test.exs       # P1 — DB-free, StreamData
    └── property_db/                # real-Postgres suite, tagged :property_db
        ├── pd2_position_consistency_test.exs
        ├── pd3_cursor_resume_test.exs
        ├── e3_fault_injection_test.exs
        ├── commit_order_after_failure_test.exs
        ├── recovery_after_failure_test.exs
        ├── multi_key_collision_test.exs
        ├── sandbox_harness_test.exs
        ├── watermark_test.exs
        ├── info_watermark_test.exs
        ├── lag_telemetry_test.exs
        ├── reset_test.exs
        ├── dead_letter_inspection_test.exs
        ├── dead_letter_kind_test.exs
        ├── position_repo_test.exs
        └── test_helpers_test.exs
```

Two test trees, deliberately: `test/property/` is DB-free, while
`test/property_db/` needs a live Postgres and is excluded when
`SCRIBA_TEST_DB_*` is unset (see README). Both are excluded from
`mix test.fast`, which is the DB-free development loop; `mix test.all`
runs everything the environment allows. `bench/` and `examples/` are
separate Mix projects and are not part of the published package.

Do not add files outside this layout without justification. Do not
create empty placeholder files for future versions.

---

## 13. Behaviours

### 13.1 `Scriba.Source`

```elixir
@callback child_spec(opts :: keyword()) :: Supervisor.child_spec()
@callback start_link(opts :: keyword()) :: GenServer.on_start()

# Held-demand pause: the producer stops dispatching and accumulates
# demand. The Pipeline tree stays alive (§7.2).
@callback pause(producer_pid :: pid()) :: :ok
@callback resume(producer_pid :: pid()) :: :ok

# Source modules are GenStage producers that Broadway starts, and they
# implement Broadway.Acknowledger. They yield events as
# %Broadway.Message{data: %Scriba.Event{}, acknowledger: ...}
```

`Scriba.Event` struct:

```elixir
%Scriba.Event{
  id: String.t(),            # globally unique event id
  stream_id: String.t(),     # used for partitioning
  type: String.t(),          # event type name
  data: term(),              # decoded event struct
  metadata: map(),
  position: non_neg_integer(),  # global stream position
  occurred_at: DateTime.t()
}
```

#### The duty after a failure

When messages reach the source's acknowledger as failed, the source ends its
producer. The producer that replaces it sends everything unacknowledged again,
in order. Nothing the old one sends is committed any more (§9.4). The reason in
the message's status says what is asked:

- `{:scriba_replay, reason, delay_ms}` — wait that long, then start over.
- `{:scriba_held_back, _}` — an event behind a failure. Nothing to do: the
  replay has been asked for already.
- `{:scriba_halt, _}` — the projection is halted. Do not start over.

A source that breaks this duty stalls the projection, which then halts and
names the source. It cannot make it lose events.

A source also ends its producer when it can no longer receive events. The
event store may run a subscription in a process of its own and not tell the
subscriber that it died. `Scriba.Source.Commanded` monitors that process. When
it dies, the delivery ends, so that nothing more of it is committed except by a
commit already running, and the producer ends no sooner than one second after it
had subscribed. Broadway gives up on a producer that dies three times within a
second: it supervises producers with two restarts a second for each of them,
which is not configurable (Broadway 1.3.0).

An attempt to subscribe that fails does not end the producer, whatever the
reason. There is one schedule for repeating it, the one a standby follows (see
below): five attempts within about 1.5 seconds, thirty a second apart, then about
one a minute. An event store that comes back later than that is therefore
noticed up to about a minute later. An attempt can also succeed after the
producer gave up waiting for the answer; the event store's `{:subscribed, _}`
message is then taken for the answer.

#### Resume semantics on Pipeline restart

When the Pipeline is restarted — `rest_for_one` recovery from a
Pipeline-or-source crash, or a `stop` followed by a fresh start — Broadway's
tree is torn down and rebuilt, and a fresh source process is spawned via the
source's `start_link/1`. Pause and resume do **not** restart anything: they
signal the existing producer and leave the Broadway tree and the source
process intact (§7.2).

**The new source starts with whatever resume point its adapter
computes on init.** For the in-process Test source
(`test/support/test_source.ex`), the resume point is the `:start_from`
opt, which defaults to `0` — i.e. replay-from-zero on every Pipeline
restart unless the caller explicitly passes a cursor. When only its producer
is replaced, after a failure, it continues from what was acknowledged.

For production sources, the resume point should come from the source's
own server-side subscription state, not from Scriba:

* `Scriba.Source.Commanded` subscribes with a stable subscription `name`
  and a configurable `:start_from` (default `:origin`). A persistent
  subscription admits one subscriber, so a producer refused the name does
  not fail: it stands by, retries on the curve in its moduledoc, and
  acquires the subscription when the holder releases it. A standby's
  projection reports `:running` — its pipeline is healthy, it simply has no
  subscription — so `[:scriba, :source, :standby]` and `:subscribed`, not
  the state, are what identify the node doing the work. Commanded's event
  store persists that subscription's acked position; on Pipeline restart,
  the re-subscription resumes from the persisted position.

  Two rules govern how that position advances, and both are load-bearing:

  1. **The producer acknowledges, not the batch processor.** An event store
     may resolve the acking subscriber from `self()` and discard an ack from
     any other process, without an error.
  2. **Only a gapless prefix is acknowledged.** Acks are prefix acks and
     batches commit out of order under `:parallelism > 1`, so an event still
     inside its handler holds the watermark back regardless of how many
     later events have committed. Acknowledging per committed batch instead
     checkpoints past an uncommitted event, and a crash there loses it
     silently — verified against a real event store, not reasoned about.
* Future adapters (e.g. ExESDB) follow the same pattern — server-side
  subscription state is the source of truth for "where this projection
  has consumed up to."

Pipeline-side source dedup is the
correctness safety net independent of the source adapter's resume
behaviour: even when a source redelivers events whose position is at
or below the projection's committed cursor (e.g. because the source
restarted before its own ack reached the server), the Pipeline's
`handle_message/3` checks `Scriba.Position.cache_get/4` and returns
`:skip` for any already-committed event. The handler is not invoked,
the read model is untouched, the cursor does not advance.

The two layers compose deliberately:

1. **Adapter-level resume** minimizes redelivery cost — server-side
   subscriptions mean only events past the cursor are sent over the
   wire.
2. **Pipeline-side dedup** absorbs what is delivered again — an adapter
   that replays from zero on every restart does not duplicate events whose
   commit had finished and been seen. One still running at that moment is
   not covered (§9.4).

PD3 (real-Postgres property test, 100 iterations) verifies adapter-level
resume end-to-end against the Test source's `:start_from` filter.
The fast-suite integration test in
`test/scriba/projection/pipeline_test.exs` verifies Pipeline-side dedup
by terminating and restarting the Pipeline child through its supervisor
(which takes the source with it) and observing that the new source's
replay-from-zero produces no duplicate read-model rows.

### 13.2 `Scriba.Target`

```elixir
@callback init(opts :: keyword()) :: {:ok, state :: term()}
@callback apply_batch(
            events :: [Scriba.Event.t()],
            handler_results :: [handler_result],
            projection :: %{name: String.t(), version: pos_integer()},
            stream_advances :: %{String.t() => non_neg_integer()},
            dead_letters :: [dead_letter],
            state :: term()
          ) :: {:ok, state} | {:error, reason :: term(), state}

# Optional. Lets a target declare which handler returns it can apply;
# anything it rejects is dead-lettered rather than reaching apply_batch/6.
@callback valid_result?(result :: handler_result) :: boolean()
```

`stream_advances` is one cursor per stream touched by the batch, not a
single position — the cursor is per stream (§8.1). `dead_letters` are
written in the same transaction as the read-model rows, which is what makes
"committed or dead-lettered, never neither" hold.

The target is responsible for the atomic write. The Ecto target
builds the Multi; the Test target appends to an Agent. The engine
treats them uniformly via this callback.

---

## 14. Release gate

Every release clears the same bar:

- The file layout matches §12.
- **Every document is audited against the code** — not only the ones the
  release touched. A claim about a *third-party* library names the version it
  was verified against, and that version is the one `mix.lock` resolves: a
  comparison written from a vendored copy two releases old is worse than no
  comparison, because it is the first thing a reader checks. README.md, this file, MIGRATION.md, every `@moduledoc`
  and public `@doc` in `lib/`, `examples/bank/README.md`, `bench/README.md`
  and `docs/post-v0.1.md`. Each checkable claim — function names and
  arities, option names and defaults, return shapes, table and column
  names, telemetry events, test coverage, counts, measured numbers — needs
  a line of code that proves it. A document is never evidence for another
  document. Auditing only what changed is how a false claim survives a
  release: the documents drift against code they never mention.
- `mix compile --warnings-as-errors` and `mix dialyzer` are clean.
  `mix credo --strict` reports nothing beyond the findings that
  `mix scriba.gate` lists by name.
- `mix test.all` passes with `SCRIBA_TEST_DB_*` configured, so the
  real-Postgres suite (§10) actually runs rather than skipping.
- `mix docs` generates **no warnings**, and `mix hex.build` succeeds. This
  document names internal modules deliberately, and those carry
  `@moduledoc false`, so each mention would warn; `:skip_code_autolink_to`
  in `mix.exs` lists them instead. A new warning therefore means a genuinely
  broken reference, or a name that belongs on that list.
- **The CHANGELOG entry accounts for everything in the release.** Not that
  an entry exists — that `git log <previous tag>..HEAD` holds nothing a
  reader of the entry would be surprised by. An entry that understates its
  own release is the same drift as a stale document, and it is easy to
  produce: 0.1.4's entry listed a tooling fix and omitted the 39 corrected
  documentation claims that were the substance of the release. Behaviour
  changes, corrections, and anything a user would act on all belong in it;
  a refactor with no observable effect does not.
- The version tag exists before publishing — the package links point at
  `blob/v<version>/`, so publishing first yields 404s from HexDocs. Once a
  version is published the tag stays where it is: it names what was
  released, and a later correction rides to the next version rather than
  moving it.
- `examples/bank` runs end-to-end: a projection catching up to a
  Commanded event store with telemetry firing.
- **After publishing**, `mix scriba.gate --published` passes: hex.pm serves
  this version, the tag exists, and the install snippet rendered on HexDocs
  matches the current minor. The documentation users read is the published
  copy, not the one in git — 0.2.0 was right in the repository and wrong on
  HexDocs, and nothing in the pre-release gate could have noticed.

**The example app is not sufficient as an acceptance test.** It runs
Commanded's InMemory adapter, and InMemory diverges from a persistent
event store in subscription delivery and acknowledgement semantics — a
divergence that hid a defect making projections stall permanently against
`commanded_eventstore_adapter` while every test passed (fixed in 0.1.2).
Anything touching the source, the acknowledger or the commit path is also
exercised against a real event store via `bench/`.

---

## 15. Anti-goals (things to actively resist)

These are real failure modes for this kind of project. The following
are non-negotiable architectural commitments:

- A configuration DSL beyond keyword lists.
- A "plugin system" beyond the Source/Target behaviours.
- Any abstraction that requires reading more than two modules to
  understand a single event's flow from source to target.
- "Helpful" defaults that hide important failure modes (e.g. silent
  retry forever, swallowed exceptions, magic position recovery).
- Premature performance optimization. Correctness first.
- Compile-time projection registration. Projections are added at
  runtime via `start_projection/1`. The application supervisor knows
  nothing about user projections.

---

## 16. References

- Broadway: https://hexdocs.pm/broadway
- gen_statem: https://www.erlang.org/doc/man/gen_statem.html
- Commanded: https://hexdocs.pm/commanded
