# Go context cancellation demo: technical design

| | |
|---|---|
| Status | Draft, for review before implementation |
| Location | `go-cancellation/` |
| Go version | 1.27 (uses `WithCancelCause`, `WithTimeoutCause`, `WithoutCancel`, `AfterFunc`) |

## 1. Goal

A small, runnable application that shows how `context.Context` cancellation travels through a real
three-tier system, **UI → app → DB**, and what each layer sees when it happens. A presenter can trigger every
kind of cancellation on demand from either a **browser UI** or a **CLI**, and watch a live timeline of which
layer noticed the cancellation, when, and why.

The demo should make these points visible, not just claim them:

1. Cancellation flows **down** the call tree, never up. Cancelling a child never cancels its parent.
2. Each kind of cancellation (explicit cancel, deadline, cause, shutdown, sibling failure) arrives through the
   same `ctx.Done()` channel; `ctx.Err()` and `context.Cause(ctx)` tell them apart.
3. Cancellation reaches the **database server**: the running query is actually killed, not just abandoned by
   the client.
4. Cancellation does **not** cross process boundaries by itself. HTTP client disconnects do; client deadlines
   don't unless you propagate them.
5. When the context is **not propagated**, or the work **cannot be cancelled**, the caller gives up but the
   work does not. That has visible, compounding costs: queries that keep running, leaked goroutines, an
   exhausted connection pool that slows down healthy requests. Section 6 covers this failure family in depth
   and shows the fix for each case side by side.
6. Some work must deliberately outlive cancellation (`context.WithoutCancel`), and some cleanup must run
   because of it (`context.AfterFunc`).

### Non-goals

- Production hardening (auth, multi-tenant, metrics pipelines). The admin endpoints are local-only demo aids.
- A front-end framework or build step. The UI is static HTML and vanilla JS embedded in the binary.
- Covering gRPC or message queues. HTTP and Postgres are enough to show every cancellation type.

## 2. Architecture

One binary, `canceldemo`, with subcommands for the server and the CLI client, plus Postgres in Docker.

```mermaid
flowchart LR
    subgraph Clients
        UI["Browser UI<br/>fetch + AbortController"]
        CLI["canceldemo run<br/>signal.NotifyContext"]
    end

    subgraph Server["canceldemo serve"]
        HTTP["HTTP layer<br/>internal/web"]
        APP["App layer<br/>internal/report"]
        STORE["DB layer<br/>internal/store"]
        TL["Timeline hub<br/>internal/timeline"]
    end

    PG[("Postgres<br/>pg_sleep, pg_stat_activity")]

    UI -- "POST /api/runs (NDJSON stream)" --> HTTP
    CLI -- "POST /api/runs (NDJSON stream)" --> HTTP
    HTTP --> APP --> STORE --> PG
    HTTP -. emit .-> TL
    APP -. emit .-> TL
    STORE -. emit .-> TL
    TL -. "events streamed back on the same response" .-> UI
    TL -. events .-> CLI
    UI -- "GET /api/db/activity (poll)" --> HTTP
```

### Layers

| Layer | Package | Role in the demo |
|---|---|---|
| UI | `internal/web/ui` (embedded) | Starts runs, aborts them with `AbortController`, renders the timeline and live DB activity. |
| CLI | `cmd/canceldemo` (`run`, `scenarios`, `watch-db`) | Same runs from a terminal; Ctrl-C, `--cancel-after`, `--timeout`. |
| HTTP | `internal/web` | Request context, server-side request timeout, deadline header propagation, graceful shutdown. |
| App | `internal/report` | The domain operation: sequential steps, an `errgroup` fan-out, a detached audit write. |
| DB | `internal/store` | Postgres via `database/sql`; every call uses `QueryContext` / `ExecContext` / `BeginTx`. |
| Timeline | `internal/timeline` | Collects per-run events from every layer and streams them to the caller. |
| Scenarios | `internal/scenario` | Named presets of knobs; the single source of truth for both UI and CLI. |

### The domain operation: "generate a customer report"

The app layer does something realistic enough that each step can host one kind of cancellation:

```mermaid
flowchart TD
    A["1. Load customer<br/>(single query)"] --> B
    subgraph B["2. Gather data (errgroup fan-out)"]
        B1[orders query]
        B2[payments query]
        B3[recommendations query]
    end
    B --> S["3. Score customer<br/>(CPU-bound 'legacy library' with no ctx parameter)"]
    S --> C["4. Save report<br/>(transaction: insert header + lines)"]
    C --> D["5. Audit log<br/>(detached: WithoutCancel + own timeout)"]
    C -. "go" .-> N["6. Notify customer<br/>(background goroutine, owned and waited on by the Service)"]
```

Step 3 is deliberately **not** a DB call. It stands in for work that has no context in its API (a third-party
library, a CPU-bound computation, a blocking call), so the demo can show what you can and cannot do when
cancellation has nothing to hook into.

Each DB call embeds `pg_sleep($delay)` in its SQL, so latency is real server-side work that Postgres must
actually stop. This is what lets the demo prove cancellation reached the database, using `pg_stat_activity`.

## 3. Context tree

Every run builds this tree. The labels show where each cancellation source attaches.

```mermaid
flowchart TD
    ROOT["root ctx<br/>signal.NotifyContext(SIGINT, SIGTERM) in main"]
    BASE["server base ctx<br/>(http.Server.BaseContext)<br/>hard-cancelled after shutdown grace period"]
    REQ["request ctx (r.Context())<br/>cancelled on client disconnect"]
    DL["run ctx<br/>WithTimeoutCause(requestTimeout, ErrRequestTimeout)<br/>WithDeadline from X-Request-Deadline header"]
    S1["step: load customer<br/>WithTimeoutCause(queryTimeout, ErrQueryTimeout)"]
    G["errgroup ctx<br/>cancelled with cause when a sibling fails"]
    G1[orders] 
    G2[payments]
    G3[recommendations]
    SC["score customer<br/>no ctx parameter: nothing to cancel<br/>(see section 6)"]
    TX["tx ctx<br/>database/sql rolls back on cancel"]
    AUD["audit ctx<br/>WithoutCancel(run ctx) + WithTimeout(auditTimeout)"]

    ROOT --> BASE --> REQ --> DL
    DL --> S1
    DL --> G
    G --> G1
    G --> G2
    G --> G3
    DL -. "ctx stops here" .-> SC
    DL --> TX
    DL -. "WithoutCancel: values kept, cancellation cut" .-> AUD
```

## 4. Cancellation types and where they appear

Each row is one kind of cancellation. Each becomes at least one named scenario (section 5, and section 6 for type 11).

| # | Type | API | Triggered by | Originates at | Observed by | What the demo shows |
|---|---|---|---|---|---|---|
| 1 | Explicit cancel (client abort) | `WithCancel`, HTTP request ctx | UI Cancel button, CLI Ctrl-C or `--cancel-after` | UI / CLI | HTTP, app, DB | Closing the connection cancels `r.Context()`; the Postgres query disappears from `pg_stat_activity`. |
| 2 | Request deadline | `WithTimeoutCause` | Server `requestTimeout` knob | HTTP | app, DB | `ctx.Err()` is `DeadlineExceeded`; `context.Cause` is `ErrRequestTimeout`. |
| 3 | Per-step deadline | `WithTimeoutCause` | `queryTimeout` knob shorter than the request | App / DB | DB, then app | A child deadline fires without cancelling the parent; the app can fall back and continue. |
| 4 | Deadline propagation across processes | `WithDeadlineCause` from the `X-Request-Deadline` header | `clientTimeout` knob or CLI `--timeout`, with `propagateDeadline` / `--propagate-deadline` | CLI / UI | HTTP and below | Without the header, the server never learns the client's deadline: it stops only if the hang-up reaches it, and only knows the client went away. With it, the server stops on its own at the deadline, records `ErrClientDeadline` as the cause at every layer, and reports back to the client. A deadline already passed is refused with 504 before any work starts. |
| 5 | Sibling failure (fail fast) | `errgroup.WithContext` | `failStep` knob on one fan-out query | App | other fan-out queries | One query errors; the other two are cancelled mid-flight. |
| 6 | Cancel with cause | `WithCancelCause`, `context.Cause` | Any of the above | Any | All | Every timeline event records both `Err` and `Cause`, so the audience sees *why*, not just *that*. |
| 7 | Transaction rollback | `BeginTx(ctx)` | Cancel during step 4 | Any | DB | `database/sql` rolls the transaction back; no partial report rows exist afterwards. |
| 8 | Detached work | `WithoutCancel` | Cancel during or before step 5 | Any | (not observed: that is the point) | The audit row is written even though the request was cancelled. Has its own timeout so it cannot hang. |
| 9 | Cleanup on cancel | `AfterFunc` | Any cancellation | Any | App | A registered cleanup (release a reservation, log "abandoned") runs exactly once on cancel, and not at all on success. |
| 10 | Graceful shutdown | `signal.NotifyContext`, `Server.Shutdown`, `BaseContext` | SIGTERM / Ctrl-C on the server, or the admin endpoint | Process | Every in-flight run | New requests are refused; in-flight runs get a grace period, then are cancelled with cause `ErrServerShutdown`. |
| 11 | Non-propagation and uncancellable work (anti-patterns) | `context.Background()`, non-`Context` APIs, no-ctx functions | `Propagation` and `ScoreMode` knobs | Any | Nobody, which is the problem | The caller stops waiting but the work carries on. A family of cases with its own section: see section 6. |

Two subtleties the demo calls out explicitly, because they surprise people:

- **`http.Server.Shutdown` does not cancel in-flight request contexts.** It only stops accepting connections
  and waits. Cancelling in-flight work needs a `BaseContext` that we cancel ourselves once the grace period
  ends. Scenario `graceful-shutdown` shows both phases.
- **How the driver cancels matters, and pgx gets it right.** A context reaching the store is not enough by
  itself: the driver must also tell the *server* to stop. Verified against pgx v5.13: by default it interrupts
  the socket, then sends a Postgres cancel request while closing the connection. So the server does stop, but
  the connection is thrown away. The store configures `CancelRequestContextWatcherHandler` instead: the server
  is asked to cancel straight away and the connection goes back to the pool. Either way, a correctly
  propagated cancel stops the query on the server, and `pg_stat_activity` proves it.

## 5. Scenarios

A scenario is a named preset of **knobs**. UI and CLI both send knobs as JSON, so anything a preset does can
also be tweaked by hand.

```go
// internal/scenario
type Knobs struct {
    RequestTimeout time.Duration          // 0 = none; server-side WithTimeoutCause
    QueryTimeout   time.Duration          // 0 = none; per DB call
    AuditTimeout   time.Duration          // bound on the detached audit write
    Delays         map[Step]time.Duration // pg_sleep per step
    FailStep       Step                   // "" = none; that step's query raises an error
    Propagation    map[Boundary]Mode      // how ctx crosses each boundary; default "propagate" (section 6)
    ScoreMode      ScoreMode              // how the no-ctx scoring step is called (section 6)
    ClientCancelAfter time.Duration       // client-side; used by CLI and UI, never sent to the server
    ClientTimeout     time.Duration       // client-side; the client gives up and hangs up after this long
    PropagateDeadline bool                // client sends its deadline (less a margin) in X-Request-Deadline
}

type Scenario struct {
    Name        string
    Type        string // the cancellation type from section 4
    Description string
    Knobs       Knobs
    Expect      Expectation // what the run must show; drives the acceptance tests
    Code        CodeExcerpt // the few lines that matter, shown in the UI and CLI (bad and fixed, for section 6)
    PairedWith  string      // the anti-pattern's fix, or the fix's anti-pattern, for side-by-side runs
}

type CodeExcerpt struct {
    File  string // relative to the module root
    Lines string // quoted from File; "// ..." marks lines left out
}
```

The excerpts quote the demo's own code rather than paraphrase it, and a test keeps them honest: every line of
an excerpt must still appear, in order, in the file it names. A refactor that changes a quoted line fails the
test until the excerpt is updated. Every scenario with a `PairedWith` has an excerpt, so both sides of a
comparison show their code. (`Type` is not implemented: the descriptions say which cancellation type a
scenario shows.)

| Scenario | Cancellation type(s) | Setup | Expected outcome |
|---|---|---|---|
| `happy-path` | none | short delays everywhere | Report saved, audit written, no cancellations. Baseline for comparison. |
| `client-abort` | 1, 6, 9 | 10s fan-out delays; client cancels at 1.5s | All three fan-out queries cancelled with `Canceled`; queries gone from `pg_stat_activity` within ~100ms; `AfterFunc` cleanup ran. |
| `request-timeout` | 2, 6 | `RequestTimeout=2s`, fan-out delay 5s | Cause `ErrRequestTimeout` at every layer; the stream's result line carries the error and cause. (No 504: the streamed response's 200 status is sent before the deadline fires.) |
| `query-timeout-fallback` | 3 | `QueryTimeout=500ms`, recommendations delay 3s | Only recommendations is cancelled (`ErrQueryTimeout`); app returns the report without recommendations, listed in `skipped`; request succeeds. A required step timing out instead fails the run with `ErrQueryTimeout` as its cause. |
| `deadline-not-propagated` | 4 | `clientTimeout=1s`, fan-out delay 5s | Client gives up at 1s **and closes the connection**, so the server is cancelled by disconnect (type 1), not by deadline: plain `context canceled`, no cause, no answer for the client. Over a direct connection that still stops the work; through a proxy that keeps the upstream connection open, it would not (described, not demoed). |
| `deadline-propagated` | 4, 2 | same, `propagateDeadline=true` | The client sends its deadline less a 500ms margin, so the answer can travel back: it must cover the server's own stopping time, about 100ms for a Postgres cancel request. The server's ctx carries it; at 500ms every layer is cancelled with cause `ErrClientDeadline`, and the client receives the failed result line before its own 1s limit, without hanging up. |
| `fan-out-fail-fast` | 5, 6 | payments query raises an error at 1s, others delay 10s | Orders and recommendations cancelled; cause is the payments error. |
| `rollback-on-cancel` | 7 | save-report delay 5s, slept on the server between the header insert and the line inserts; client cancels at 1.5s, about 0.9s into the save | Transaction rolled back; the run's report has zero rows (`reports` and `report_lines` are keyed by run ID, so the acceptance suite counts them). The success scenarios expect their rows saved. |
| `detached-audit` | 8, 9 | 10s fan-out delays, audit delay 1s, `AuditTimeout=3s`; client cancels at 1.5s | `AfterFunc` cleanup runs at the moment of cancel, before the queries notice. The audit starts after the queries are cancelled and finishes a second after the client left; the audit row records the run as cancelled. The server waits for it before `finished`. Every scenario is audited exactly once, so the acceptance suite checks this for all of them. |
| `graceful-shutdown` | 10 | 10s fan-out delays; the client calls `POST /api/admin/shutdown` at 1s (`shutdownServerAfter`; server started with `--allow-shutdown`) | Phase 1 "draining": an http event on the run's timeline, new connections refused, the run carries on for `--drain-timeout`. Phase 2: every layer cancelled with `ErrServerShutdown`; the client, still connected, gets the result line with that cause (the handler tells a server-side cancel apart from a hang-up by its cause). The audit is still written. |

The anti-pattern scenarios for type 11 have their own catalog in section 6.

## 6. When cancellation can't reach the work

Cancellation in Go is **cooperative**. A context is only a signal: the work stops only if the code doing it
*receives* the context and *checks* it. That fails in two distinct ways, and the demo gives each its own set of
scenarios:

- **Not propagated.** The callee could honour a context, but the caller never hands over the right one.
- **Cannot be cancelled.** The callee has no way to receive a context (no `ctx` parameter), or never checks it.

In both cases the caller can stop **waiting**, but it cannot stop the **work**. The demo's central message for
this section: *abandoning work is not cancelling it.* Abandoned work still holds connections, CPU, memory and
goroutines, and it keeps writing results nobody will read.

### Propagation modes

The `Propagation` knob sets how the context crosses each boundary. Each mode is real code, not a simulated
flag check, so the audience sees the actual mistake.

| Boundary | Where |
|---|---|
| `http-app` | handler calling `report.Service.Generate` |
| `app-store` | service calling a store method |
| `store-driver` | store calling `database/sql` |
| `app-background` | service starting a background goroutine (notification after the report is saved) |

| Mode | The code at that boundary | How it happens in real code |
|---|---|---|
| `propagate` | passes `ctx` through | Correct. The default. |
| `drop` | `context.Background()` or `context.TODO()` | The function had no ctx when written; ctx was added to the API later but not threaded through. |
| `new-root` | `context.WithTimeout(context.Background(), 5*time.Second)` | Someone "adds a timeout" and severs the chain: the deadline works, the caller's cancel never arrives. Only valid on `http-app`. |
| `derived-timeout` | `context.WithTimeout(ctx, 5*time.Second)` | The fix for `new-root`, as a mode so the pair differ in one knob: a derived timeout can only shorten the caller's. Only valid on `http-app`. |
| `no-ctx-api` | `db.Query` / `db.Exec` instead of `QueryContext` / `ExecContext` | Older APIs that still compile and look fine. `go vet` does not flag them. |
| `request-ctx` | passes `r.Context()` into a goroutine that outlives the request | The reverse mistake: propagating a context that *should* be cut. Only valid on `app-background`. |

Each boundary accepts only the modes it can show (`drop` on `app-store`, `no-ctx-api` on `store-driver`,
`new-root` and `derived-timeout` on `http-app`, `request-ctx` on `app-background`); anything else is rejected
when the knobs are validated. The deliberately wrong code lives only in `unpropagated.go` files.

### Calling work that has no context

The scoring step (step 3) is `scoring.Scorer.Score(in scoring.Input) int`: no context, CPU-bound for a
configurable duration (the step's delay knob), spinning rather than sleeping so the CPU really is busy. The
`ScoreMode` knob picks how the app calls it, and defaults to `cooperative`:

| ScoreMode | Code | Caller responsive? | Work stops? | Leaks? |
|---|---|---|---|---|
| `blocking` | `s := Score(data)` | No: blocked until scoring ends | No | No |
| `abandon` | goroutine + `select` on `ctx.Done()` and a **buffered** result channel | Yes | No: runs to completion | No: exits when done |
| `abandon-leaky` | same, with an **unbuffered** channel | Yes | No | **Yes**: the goroutine blocks forever on send |
| `cooperative` | `ScoreContext(ctx, data)`: same algorithm, checks `ctx.Err()` every chunk | Yes | Yes, within one chunk (~10ms) | No |

`cooperative` is the fix when you own the code. `abandon` is the best you can do when you don't, and the demo
shows its cost honestly: the CPU stays busy and the goroutine count stays up until the work ends.

### Anti-pattern scenarios

Each anti-pattern is paired with the scenario that fixes it (`PairedWith`), and the UI can pin one timeline next
to the other.

| Scenario | Setup | What the audience sees | Paired fix |
|---|---|---|---|
| `dropped-context` | `Propagation[app-store]=drop`; orders delay 5s; client cancels at 1s | Client is told "cancelled" at 1s. The orders query stays in `pg_stat_activity` until 5s, holding a pool connection. Nothing failed, so the app then saves the report for nobody. Timeline flags all of it as orphaned work. The audit records the run as `ok`: with the context dropped, the server cannot tell its client left. | `client-abort` |
| `non-context-api` | `Propagation[store-driver]=no-ctx-api`; same timing | Identical outcome to `dropped-context`, from code that *looks* correct: the store still calls `QueryContext(ctx, ...)`, but on a wrapper that calls `db.Query` (and `db.Begin` for the save). The excerpt shows the one-word diff. Mentions the `noctx` and `contextcheck` linters. | `client-abort` |
| `severed-chain` | `Propagation[http-app]=new-root`; `RequestTimeout=2s`; fan-out delay 10s; client cancels at 1s | Neither the client cancel (1s) nor the request timeout (2s) reaches the app. The fan-out queries are still in `pg_stat_activity` after the hang-up, and stop only when the inner 5s timeout fires. The inner timeout is shorter than the queries so the run ends in seconds rather than tens of seconds. | `severed-chain-fixed`: `Propagation[http-app]=derived-timeout`, `WithTimeout(ctx, 5s)`; the hang-up at 1s reaches every query |
| `uncancellable-step` | `ScoreMode=blocking`; scoring 3s, starting at about 350ms; client cancels at 1s | Cancellation is **late, not lost**: the handler sits in `Score` until about 3.4s, then step 4 sees the cancelled ctx and stops at once. One no-ctx call delays cancellation for the whole chain. | `cooperative-step` |
| `abandon-uncancellable` | `ScoreMode=abandon`; same timing | The caller returns at 1s. The "busy scorers" and "scoring goroutines" gauges stay up until about 3.4s, when scoring finishes for nobody (an orphaned `done`), then drop. Responsive, but not free. | `cooperative-step` |
| `abandon-leak` | `ScoreMode=abandon-leaky`; same timing | Caller returns at 1s. At about 3.4s scoring finishes and "busy scorers" drops, but the goroutine blocks on send, and "scoring goroutines" **never comes back down**. Each run adds one more. | `abandon-uncancellable` (buffered channel) |
| `cooperative-step` | `ScoreMode=cooperative`; same timing | Scoring stops within ~10ms of the cancel; nothing outlives the request. | (the fix) |
| `request-ctx-in-background` | `Propagation[app-background]=request-ctx`; notify delay 1s; no client cancel | The opposite failure: the request *succeeds*, then the background notification is cancelled the moment the handler returns, because `r.Context()` ends with the request. It never sends. The CLI and UI keep reading the timeline after the response and show the notification cancelled about 100ms later. | `happy-path`, whose notification uses the `detached-audit` pattern: `WithoutCancel(ctx)` + its own timeout + an owner that waits for it |
| `pool-exhaustion` | `canceldemo load`: one burst of 20 `dropped-context` runs started at once, all hanging up at 500ms, on a pool capped at 5 connections; a healthy probe (`happy-path` with every delay set to zero) once before the burst, then every second | The "why it matters in production" moment. Orphaned queries hold every connection, so the probe waits for one: measured live, its latency went from 20ms to 12–22s, and the pool recorded about 760s of waiting. Pool stats show `WaitCount` and `WaitDuration` climbing. | Same burst of `client-abort`: the pool frees within milliseconds and the probe stays at 13–29ms |

### Example: dropped context, end to end

```mermaid
sequenceDiagram
    participant C as Client
    participant H as HTTP layer
    participant A as App
    participant D as Store
    participant PG as Postgres

    C->>H: POST /api/runs {scenario: dropped-context}
    H->>A: Generate(r.Context(), knobs)
    A->>D: Orders(context.Background(), ...)
    D->>PG: SELECT ..., pg_sleep(8)
    Note over C: cancels at 1s
    C--xH: connection closed
    H->>H: r.Context() cancelled
    Note over A: blocked in Orders: nothing it holds is listening
    Note over D,PG: query keeps running, holding a pool connection
    PG-->>D: rows (at 5s)
    D-->>A: result (at 5s), event flagged orphaned
    A->>D: SaveReport(context.Background(), ...)
    Note over A,D: nothing failed, so the report is saved for nobody
    Note over C: never sees the result
```

### Background work and the end of a run

A run has two `finished` events. The `http` layer's ends the request: all the work the request waits for has
stopped. Once a report is saved, the service starts the customer notification in a goroutine it owns, under
`WithTimeout(WithoutCancel(ctx), 5s)`, and answers without waiting for it. That work records its start before
`Generate` returns, so the response stream always shows it under way, then reports after the response and
ends with an `app` layer `finished` event ("background work finished"). `Service.Wait` waits for it: `serve`
calls it after `Serve` returns, before the database pool closes, and the acceptance suite calls it before
checking a run.

### Making orphaned work visible

- Each run records when it **ended for the caller** (handler returned or client disconnected). Any later
  event that is work carrying on (`start`, `done`, `error`, `info`) is flagged `Orphaned: true`. Late
  `cancelled` and `finished` events are not: they are the cancellation landing, which is exactly what should
  happen after the caller leaves. Nor is **detached** work: the audit and the `AfterFunc` cleanup run under a
  context marked with `timeline.WithDetached`, a request-scoped value that survives `WithoutCancel`. Their
  events are flagged `Detached` instead, because they outlive the caller on purpose, are bounded by their own
  timeout, and are waited for by their owner. With correct propagation a cancelled run has no orphaned events
  at all. The UI shades orphaned and detached events in different colours,
  and the run summary reads, for example, *"orphaned work: 7.0s across 1 query; 1 goroutine still running."*
- The deliberately wrong code hands work `context.Background()`, which would also lose the run ID the
  timeline files events under. It uses `timeline.WithTagsOf(context.Background(), ctx)` instead: only the
  timeline's tags cross over, never cancellation, so the orphaned work stays visible. Real code loses those
  tags too, along with trace IDs and request-scoped loggers.
- Every query carries an SQL comment naming its step (`/* canceldemo:orders */ SELECT ...`), so a row in
  `pg_stat_activity` says which step it belongs to. The acceptance suite uses that to check which steps'
  queries are still running 300ms after the client hangs up (`OutliveClient`), the audit excepted.
- `GET /api/runtime` reports goroutine count, busy scorers, scoring goroutines (started by the abandon modes
  and not yet exited), and `sql.DBStats` for each pool (`OpenConnections`,
  `InUse`, `WaitCount`, `WaitDuration`). The UI shows them as live gauges.
- `canceldemo load` drives the concurrent runs for `pool-exhaustion` and prints healthy-run latency, with the
  pool's state, in time order. The burst is a single one, not a steady stream: under a steady stream of runs
  even correctly cancelled work keeps every connection busy, and the probe slows down either way. A single
  burst separates the two cases cleanly: cancelled work frees the pool within milliseconds, orphaned work
  holds it until its queries finish. It is not in the scenario catalog, because it is many runs rather than
  one; the acceptance suite checks it in its own test.

### Keeping deliberately wrong code honest

The anti-patterns break the project's own Go rules (`context.Background()` in library code, non-`Context`
database calls). To keep that contained and obvious:

- All deliberately wrong code at a boundary lives in one file per package, `unpropagated.go`, and nowhere
  else. Each function there has a comment naming the mistake and the scenario that shows it.
- The correct path stays the default everywhere; a wrong mode is only reachable through an explicit knob.
- If a linter that flags these patterns is added, it is configured to exclude only `unpropagated.go`.

## 7. Observability: the timeline

Seeing *where* cancellation landed is the whole demo, so it gets first-class support.

```go
// internal/timeline
type Event struct {
    RunID   string
    Elapsed time.Duration // since run start
    Layer   Layer         // client, http, app, db
    Step    Step          // load-customer, orders, payments, ...
    Kind    Kind          // start, done, cancelled, error, info, finished (see below)
    Err     string        // ctx.Err() or the step error
    Cause   string        // context.Cause(ctx), when different from Err
    Orphaned bool         // emitted after the run ended for the caller (section 6)
    Detached bool         // work cut off from cancellation on purpose (audit, AfterFunc cleanup)
}
```

- The run ID is request-scoped data, so it travels in the context under an unexported key. The `Hub` that
  records events is a dependency, passed to each layer's constructor (no globals).
- `POST /api/runs` responds with `application/x-ndjson`: one JSON event per line, flushed as it happens, then a
  final `result` line. One request carries both the work and its events, so aborting the stream **is** the
  client cancellation. No second channel is needed.
- Events emitted *after* the client disconnects (the section 6 anti-patterns and `detached-audit`) cannot go
  back on that stream. The hub keeps the last N runs in memory; `GET /api/runs/{id}/events` returns the full
  timeline, and the UI fetches it after an abort to show the "afterlife" of the run.
- `GET /api/db/activity` returns the demo's rows from `pg_stat_activity` (filtered by `application_name`).
  The UI polls it every 250ms; `canceldemo watch-db` prints it.
- `GET /api/runtime` returns goroutine count, busy scorers and per-pool `sql.DBStats` for the section 6
  demos. Events after a run ended for the caller are flagged `Orphaned` (section 6).

### Example: client abort, end to end

```mermaid
sequenceDiagram
    participant UI as Browser UI
    participant H as HTTP layer
    participant A as App (errgroup)
    participant D as Store
    participant PG as Postgres

    UI->>H: POST /api/runs {scenario: client-abort}
    H->>A: Generate(r.Context(), knobs)
    A->>D: Orders / Payments / Recommendations (parallel)
    D->>PG: SELECT ..., pg_sleep(10) x3
    H-->>UI: NDJSON: start events
    Note over UI: presenter clicks Cancel (1.5s)
    UI->>UI: abortController.abort()
    UI--xH: connection closed
    H->>H: r.Context() cancelled (context.Canceled)
    A->>D: ctx.Done() observed by each query
    D->>PG: cancel request x3
    PG-->>D: ERROR: canceling statement due to user request
    D-->>A: errors wrap context.Canceled
    Note over A: AfterFunc cleanup runs once
    A-->>H: return ctx.Err()
    UI->>H: GET /api/runs/{id}/events
    H-->>UI: full timeline incl. post-disconnect events
```

### Graceful shutdown sequence

The lifecycle lives in `web.Server.Serve`, so it is tested like the rest of the HTTP layer; `main` only
supplies the root context and the listener.

```mermaid
sequenceDiagram
    participant OS as SIGTERM / Ctrl-C / POST /api/admin/shutdown
    participant V as Serve (internal/web)
    participant S as http.Server
    participant R as in-flight run

    OS->>V: ctx Done
    V->>R: timeline: "draining, N s to finish"
    V->>S: Shutdown(ctx with drainTimeout)
    Note over S: stops accepting, new runs refused
    Note over R: keeps running (Shutdown does not cancel it)
    alt run finishes within drainTimeout
        R-->>S: response complete
    else drainTimeout expires
        V->>V: cancelBase(ErrServerShutdown)
        V-->>R: request ctx cancelled with cause ErrServerShutdown
        R-->>S: result line with the cause (the client is still connected)
        V->>S: Shutdown again, bounded: wait for the cancelled runs to return
    end
    V-->>OS: return; main closes the DB pool and exits
```

The admin endpoint `POST /api/admin/shutdown` triggers the same path as SIGTERM so it can be driven from the
UI or `canceldemo run --shutdown-server-after`. `Serve` only adds it with `--allow-shutdown`, and it only
accepts requests from a loopback address.

## 8. Interfaces

### HTTP API

| Method and path | Purpose |
|---|---|
| `GET /` | Embedded UI. |
| `GET /api/scenarios` | Scenario catalog (names, descriptions, knobs, expectations). |
| `POST /api/runs` | Start a run. Body: `{"scenario": "...", "knobs": {...overrides}}`. Optional header `X-Request-Deadline` (RFC 3339 with ms). Streams NDJSON events. |
| `GET /api/runs/{id}/events` | Full timeline for a recent run, including events after the client left. |
| `GET /api/db/activity` | Current demo queries from `pg_stat_activity`. |
| `GET /api/runtime` | Goroutine count, busy scorers, scoring goroutines, connection pool stats. |
| `POST /api/admin/shutdown` | Trigger graceful shutdown (only with `--allow-shutdown`). |

### CLI

```text
canceldemo serve      [--addr localhost:8080] [--db-url ...] [--drain-timeout 5s] [--max-open-conns 5]
                      [--allow-shutdown]
canceldemo scenarios  [NAME]                  # list the catalog, or show one scenario with its code
                                              # next to its pair's
canceldemo run        --scenario client-abort [--cancel-after 1.5s] [--timeout 1s] [--propagate-deadline]
                      [--shutdown-server-after 1s]
                      [--knob request-timeout=2s ...] [--server http://localhost:8080]
canceldemo watch-db   [--server ...]          # live pg_stat_activity view
canceldemo load       [--scenario dropped-context] [--concurrency 20] [--cancel-after 500ms]
                      [--healthy happy-path] [--healthy-every 1s] [--duration 30s] [--server ...]
                      # one burst of runs plus a healthy probe; prints probe latency and pool stats
```

`run` builds its root context with `signal.NotifyContext`, so Ctrl-C is a real client cancellation. It prints
the timeline as a live table, coloured by layer, then the final cause. If the stream showed detached work
still under way when the run answered (the notification), `run` polls `GET /api/runs/{id}/events` until the
background work finishes and prints what it did after the response. The UI does the same.

### UI

A single page:

- **Scenario picker** with description and expected outcome, plus editable knobs.
- **Start** and **Cancel** buttons. Cancel calls `abort()` on the `AbortController` passed to `fetch`.
- **Timeline swimlanes**, one lane per layer (client, http, app, db), with events placed on a shared time axis
  and cancellation events marked with their cause. As built, the timeline is a table, one row per event in
  time order, with its layer, step and cause; swimlanes are not built.
- **DB activity panel** and **runtime gauges** (goroutines, busy scorers, pool in-use and wait count), polled,
  so the audience watches queries and goroutines vanish, or not.
- **Orphaned work** shaded in the timeline, with a one-line summary per run.
- **Code excerpt** for the selected scenario: the few lines that matter, bad and fixed side by side. Shown
  above the timeline, with the paired scenario's excerpt next to it.
- **Pin and compare**: pin a finished timeline, run its `PairedWith` scenario, and see both side by side.
  Pinning copies the timeline into a second table beside the live one, with a button that selects and starts
  the pair. Each table counts milliseconds from its own run's start, so rows read across at the same times.

## 9. Package layout

```text
go-cancellation/
  Makefile
  README.md                  # how to run the demo; links here
  compose.yaml               # Postgres
  go.mod
  cmd/canceldemo/main.go     # flags, wiring, run(ctx, args, stdout, stderr) error
  internal/
    scenario/                # Knobs, Scenario, catalog, Expectation
    timeline/                # Event, Hub, run ID in ctx
    report/                  # Service.Generate: the app layer
      unpropagated.go        # deliberately wrong propagation modes (section 6), nothing else
    scoring/                 # Score (no ctx, the "legacy library") and ScoreContext (cooperative)
    store/                   # Postgres store, schema, activity query
      schema.sql
      unpropagated.go        # non-Context database/sql calls (section 6), nothing else
    web/                     # handlers, NDJSON streaming, deadline header, shutdown
      ui/                    # index.html, app.js, style.css (go:embed)
    client/                  # HTTP client used by `canceldemo run`, `watch-db` and `load`
    acceptance/              # tests only: every scenario through the real server and Postgres, checked
                             # against its Expect
  docs/design.md
```

The app layer defines the small interface it needs from the store, in the consuming package:

```go
// internal/report
type Store interface {
    LoadCustomer(ctx context.Context, id int64, q Query) (Customer, error)
    Orders(ctx context.Context, id int64, q Query) ([]Order, error)
    Payments(ctx context.Context, id int64, q Query) ([]Payment, error)
    Recommendations(ctx context.Context, id int64, q Query) ([]Product, error)
    SaveReport(ctx context.Context, runID string, r Report, q Query) error
    WriteAudit(ctx context.Context, e AuditEntry, q Query) error
}
```

`Query` carries the injected delay and failure for that call. Keeping fault injection in an explicit argument,
rather than in context values, follows the rule that contexts carry only request-scoped data.

## 10. Dependencies

Standard library first. Two additions, each justified:

| Module | Why |
|---|---|
| `github.com/jackc/pgx/v5` (via `pgx/v5/stdlib`) | The standard library has no Postgres driver. Used through `database/sql`, so the demo code shows the idiomatic `QueryContext` API. pgx also controls *how* a cancel reaches the server. |
| `golang.org/x/sync/errgroup` | Fan-out with fail-fast cancellation. It is the idiom the audience will use in real code. |

Postgres runs from `compose.yaml` (Docker). Postgres was chosen over SQLite because it is a separate server
process: the demo can prove the query was stopped *on the server*, which is the most convincing part.

## 11. Testing strategy

Core logic is test-driven (red, green, refactor), black-box where practical, table-driven by default, run with
`-race`.

| Layer | Test approach | Needs Postgres |
|---|---|---|
| `scenario` | Table tests: catalog is valid, knob JSON round-trips, overrides merge onto presets, pairs are as intended, and every code excerpt still matches the source it quotes. | no |
| `timeline` | Hub records and replays events in order; concurrent emitters (`-race`); bounded history. | no |
| `report` | Hand-written fake `Store` that blocks on `ctx.Done()` or a delay. One table case per cancellation type: asserts returned error, `context.Cause`, which steps were cancelled, that `AfterFunc` cleanup ran once, that audit is written after cancel. Uses `testing/synctest` so timeouts run on a fake clock and tests stay fast and deterministic. | no |
| `scoring` | `ScoreContext` stops within one chunk of cancel and returns `ctx.Err()`; `Score` and `ScoreContext` produce the same result when not cancelled. | no |
| `report`, section 6 modes | Same fake `Store`, one table case per `Propagation` and `ScoreMode` value. Each asserts two times: when the caller got its answer, and when the underlying work actually stopped (the fake records both). Scoring uses a fake scorer that takes its work on the fake clock. `abandon-leaky` cannot run in a `synctest` bubble, which cannot end while one of its goroutines is blocked, and nothing outside the service can drain the channel it leaked. So that one test runs on the real clock with short timings, and shows the scoring goroutine still there after scoring ended. The leak lasts as long as the test binary, which documents it instead of hiding it. | no |
| `web` | `httptest`: NDJSON streaming and flush; client disconnect cancels the handler ctx; `X-Request-Deadline` parsing (table: valid, past, malformed); request timeout maps to 504; shutdown refuses new runs and cancels in-flight runs after the grace period. | no (fake app) |
| `store` | Integration tests against real Postgres: cancel during `pg_sleep` returns an error wrapping `context.Canceled` and the backend leaves `pg_stat_activity`; cancel mid-transaction leaves no rows; injected failure raises. Skipped unless `CANCELDEMO_TEST_DATABASE_URL` is set; `make test-integration` starts the DB and sets it. | yes |
| End to end | The scenario catalog *is* the acceptance suite: every scenario runs through the real server and store, and its `Expectation` is asserted against the recorded timeline. For the section 6 scenarios that includes orphaned-event duration, whether the query outlived the client in `pg_stat_activity`, and goroutine count after the run. `TestPoolExhaustion` runs a smaller burst (6 runs, 1s queries, hanging up at 300ms) on a 5-connection pool, and asserts that the slowest probe after the burst takes 1s or more with `dropped-context` load and less with `client-abort` load. Measured: 1.7–2.7s against 15–28ms, so the bound has wide margins on both sides. | yes |

**Not test-driven, and why:** the browser UI (`index.html`, `app.js`). It is presentation glue with no
practical test seam in a no-build-step setup. Its logic is kept thin: it renders events the server already
classified. It is verified manually by running each scenario, and the same behaviour is covered from the CLI
in the end-to-end suite.

## 12. Build and run

The `Makefile` is the entry point (`make help` lists targets):

| Target | Does |
|---|---|
| `make db-up` / `make db-down` | Start / stop Postgres via Docker Compose and apply the schema. |
| `make build` | `go build -o bin/canceldemo ./cmd/canceldemo` |
| `make test` | Unit tests with `-race`. |
| `make test-integration` | `db-up`, then store and end-to-end tests. |
| `make lint` | `gofmt` check and `go vet`. |
| `make serve` | Build and run the server with the UI at `http://localhost:8080`. |
| `make demo SCENARIO=client-abort` | Run one scenario from the CLI against the running server. |

`bin/` is gitignored.

## 13. Implementation plan

Tracer bullet first, then one cancellation type per slice. Every slice ends green and committed.

1. **Tracer bullet.** `happy-path` end to end: module, Makefile, compose, schema, store with one query,
   report with one step, `POST /api/runs` streaming NDJSON, a bare UI page, `canceldemo run`. Confirms the
   pgx cancel behaviour (open question 1).
2. **Client abort** (type 1): errgroup fan-out, UI Cancel, CLI Ctrl-C and `--cancel-after`, DB activity
   panel and `watch-db`, and `GET /api/runs/{id}/events` (moved up from slice 6: without it, nobody can see
   the cancellation land after the client hangs up).
3. **Deadlines and causes** (types 2, 3, 6): request and query timeouts, causes in every event, fallback when
   recommendations time out.
4. **Fail fast** (type 5).
5. **Transaction rollback** (type 7).
6. **Detached audit and AfterFunc cleanup** (types 8, 9). The `client-abort` expectation that `AfterFunc`
   cleanup ran is added here.
7. **Deadline propagation** (type 4).
8. **Graceful shutdown** (type 10), including the admin endpoint.
9. **Dropped context** (section 6): `Propagation` knob with `drop` and `no-ctx-api`, orphaned-event flagging,
   runtime gauges.
10. **Severed chain and background goroutines**: `new-root` and `request-ctx` modes.
11. **Uncancellable work**: `scoring` package and all four `ScoreMode`s, busy-scorer gauge.
12. **Pool exhaustion**: `canceldemo load`, pool stats, the healthy probe.
13. **Compare view** in the UI: code excerpts, pin and compare with `PairedWith`.
14. **README** with a presenter script: the order to run scenarios and what to point at in each.

## 14. Open questions

1. ~~**pgx cancel behaviour.**~~ Resolved in slice 1: both of pgx's handlers stop the query on the server (see
   section 4), so the planned `driver-closes-socket` scenario and its `DBCancelMode` knob were dropped.
   Orphaned server-side queries are shown by the dropped-context scenarios instead.
2. **Module path.** Proposed `github.com/grocky/demos/go-cancellation`. Confirm the remote.
3. **Repo-level tooling.** Each demo is self-contained in its own directory with its own `go.mod` and Makefile.
   A root Makefile or `go.work` can come later if more Go demos appear.
4. **Presenting without Docker.** If a demo machine may lack Docker, an in-memory store that honours context
   could be a fallback, at the cost of losing the "query killed on the server" proof. Proposed: not now.
