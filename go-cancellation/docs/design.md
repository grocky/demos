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
5. Ignoring the context has visible costs: leaked goroutines, queries that keep running, wasted work.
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
    B --> C["3. Save report<br/>(transaction: insert header + lines)"]
    C --> D["4. Audit log<br/>(detached: WithoutCancel + own timeout)"]
```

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
    TX["tx ctx<br/>database/sql rolls back on cancel"]
    AUD["audit ctx<br/>WithoutCancel(run ctx) + WithTimeout(auditTimeout)"]

    ROOT --> BASE --> REQ --> DL
    DL --> S1
    DL --> G
    G --> G1
    G --> G2
    G --> G3
    DL --> TX
    DL -. "WithoutCancel: values kept, cancellation cut" .-> AUD
```

## 4. Cancellation types and where they appear

Each row is one kind of cancellation. Each becomes at least one named scenario (section 5).

| # | Type | API | Triggered by | Originates at | Observed by | What the demo shows |
|---|---|---|---|---|---|---|
| 1 | Explicit cancel (client abort) | `WithCancel`, HTTP request ctx | UI Cancel button, CLI Ctrl-C or `--cancel-after` | UI / CLI | HTTP, app, DB | Closing the connection cancels `r.Context()`; the Postgres query disappears from `pg_stat_activity`. |
| 2 | Request deadline | `WithTimeoutCause` | Server `requestTimeout` knob | HTTP | app, DB | `ctx.Err()` is `DeadlineExceeded`; `context.Cause` is `ErrRequestTimeout`. |
| 3 | Per-step deadline | `WithTimeoutCause` | `queryTimeout` knob shorter than the request | App / DB | DB, then app | A child deadline fires without cancelling the parent; the app can fall back and continue. |
| 4 | Deadline propagation across processes | `WithDeadline` from header | CLI `--timeout` or UI timeout field | CLI / UI | HTTP and below | Without the header, the server keeps working after the client gave up. With it, the server stops at the same moment. |
| 5 | Sibling failure (fail fast) | `errgroup.WithContext` | `failStep` knob on one fan-out query | App | other fan-out queries | One query errors; the other two are cancelled mid-flight. |
| 6 | Cancel with cause | `WithCancelCause`, `context.Cause` | Any of the above | Any | All | Every timeline event records both `Err` and `Cause`, so the audience sees *why*, not just *that*. |
| 7 | Transaction rollback | `BeginTx(ctx)` | Cancel during step 3 | Any | DB | `database/sql` rolls the transaction back; no partial report rows exist afterwards. |
| 8 | Detached work | `WithoutCancel` | Cancel during or before step 4 | Any | (not observed: that is the point) | The audit row is written even though the request was cancelled. Has its own timeout so it cannot hang. |
| 9 | Cleanup on cancel | `AfterFunc` | Any cancellation | Any | App | A registered cleanup (release a reservation, log "abandoned") runs exactly once on cancel, and not at all on success. |
| 10 | Graceful shutdown | `signal.NotifyContext`, `Server.Shutdown`, `BaseContext` | SIGTERM / Ctrl-C on the server, or the admin endpoint | Process | Every in-flight run | New requests are refused; in-flight runs get a grace period, then are cancelled with cause `ErrServerShutdown`. |
| 11 | Ignored context (anti-pattern) | `WithoutCancel` used to simulate the bug | `ignoreContext` knob per layer | n/a | Nobody, which is the problem | Client aborts, yet the query keeps running and the goroutine count stays high until the work finishes. |

Two subtleties the demo calls out explicitly, because they surprise people:

- **`http.Server.Shutdown` does not cancel in-flight request contexts.** It only stops accepting connections
  and waits. Cancelling in-flight work needs a `BaseContext` that we cancel ourselves once the grace period
  ends. Scenario `graceful-shutdown` shows both phases.
- **How the driver cancels matters.** On cancel, pgx can either send a Postgres cancel request (the server
  stops the query) or just close the socket (the server may keep running `pg_sleep` until it next writes to
  the client). The DB activity panel makes the difference visible. The store exposes this as a server flag,
  `--db-cancel-mode=cancel-request|close-conn`. The pgx v5 default and the exact handler API are to be
  confirmed in the first implementation slice (see Open questions).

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
    IgnoreContext  map[Layer]bool         // simulate a layer that drops ctx
    ClientCancelAfter time.Duration       // client-side; used by CLI and UI, never sent to the server
    PropagateDeadline bool                // client sends X-Request-Deadline
}

type Scenario struct {
    Name        string
    Type        string // the cancellation type from section 4
    Description string
    Knobs       Knobs
    Expect      Expectation // what the run must show; drives the acceptance tests
}
```

| Scenario | Cancellation type(s) | Setup | Expected outcome |
|---|---|---|---|
| `happy-path` | none | short delays everywhere | Report saved, audit written, no cancellations. Baseline for comparison. |
| `client-abort` | 1, 6, 9 | 10s fan-out delays; client cancels at 1.5s | All three fan-out queries cancelled with `Canceled`; queries gone from `pg_stat_activity` within ~100ms; `AfterFunc` cleanup ran. |
| `request-timeout` | 2, 6 | `RequestTimeout=2s`, fan-out delay 5s | Cause `ErrRequestTimeout` at every layer; HTTP 504. |
| `query-timeout-fallback` | 3 | `QueryTimeout=500ms`, recommendations delay 3s | Only recommendations is cancelled (`ErrQueryTimeout`); app returns the report without recommendations; request succeeds. |
| `deadline-not-propagated` | 4 | client `--timeout=1s`, `PropagateDeadline=false`, delay 5s | Client gives up at 1s **and closes the connection**, so the server is cancelled by disconnect (type 1), not by deadline. Contrast with the next scenario. |
| `deadline-propagated` | 4, 2 | same, `PropagateDeadline=true` | Server ctx has a deadline from the header; cancellation cause is the propagated deadline; the server stops at the same time as the client, even if a proxy kept the connection open. |
| `fan-out-fail-fast` | 5, 6 | payments query raises an error at 1s, others delay 10s | Orders and recommendations cancelled; cause is the payments error. |
| `rollback-on-cancel` | 7 | save-report step delay 5s between inserts; client cancels at 1s into step 3 | Transaction rolled back; row count for the report is zero. |
| `detached-audit` | 8 | client cancels during step 2 | Audit row exists for a cancelled run, written after the request ended. |
| `graceful-shutdown` | 10 | long delays; presenter shuts the server down mid-run | Phase 1 "draining" (new runs refused, in-flight continue); phase 2 cancel with `ErrServerShutdown`. |
| `ignored-context` | 11 | `IgnoreContext[db]=true`, client cancels at 1s, delay 8s | Client sees cancel at 1s; DB query keeps running to 8s in `pg_stat_activity`; goroutine count stays elevated until then. |

## 6. Observability: the timeline

Seeing *where* cancellation landed is the whole demo, so it gets first-class support.

```go
// internal/timeline
type Event struct {
    RunID   string
    Elapsed time.Duration // since run start
    Layer   Layer         // client, http, app, db
    Step    Step          // load-customer, orders, payments, ...
    Kind    Kind          // start, done, cancelled, error, info
    Err     string        // ctx.Err() or the step error
    Cause   string        // context.Cause(ctx), when different from Err
}
```

- The run ID is request-scoped data, so it travels in the context under an unexported key. The `Hub` that
  records events is a dependency, passed to each layer's constructor (no globals).
- `POST /api/runs` responds with `application/x-ndjson`: one JSON event per line, flushed as it happens, then a
  final `result` line. One request carries both the work and its events, so aborting the stream **is** the
  client cancellation. No second channel is needed.
- Events emitted *after* the client disconnects (the `ignored-context` and `detached-audit` cases) cannot go
  back on that stream. The hub keeps the last N runs in memory; `GET /api/runs/{id}/events` returns the full
  timeline, and the UI fetches it after an abort to show the "afterlife" of the run.
- `GET /api/db/activity` returns the demo's rows from `pg_stat_activity` (filtered by `application_name`).
  The UI polls it every 250ms; `canceldemo watch-db` prints it.
- `GET /api/runtime` returns `runtime.NumGoroutine()` for the leak demo.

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

```mermaid
sequenceDiagram
    participant OS
    participant M as main
    participant S as http.Server
    participant R as in-flight run

    OS->>M: SIGTERM
    M->>M: root ctx Done (signal.NotifyContext)
    M->>S: Shutdown(ctx with drainTimeout)
    Note over S: stops accepting; new runs refused
    Note over R: keeps running (Shutdown does not cancel it)
    alt run finishes within drainTimeout
        R-->>S: response complete
    else drainTimeout expires
        M->>M: cancelBase(ErrServerShutdown)
        M-->>R: request ctx cancelled with cause ErrServerShutdown
        R-->>S: returns early
    end
    M->>M: wait for goroutines, close DB pool, exit
```

The admin endpoint `POST /api/admin/shutdown` triggers the same path as SIGTERM so it can be driven from the
UI. It is only registered when the server is started with `--allow-shutdown`, and it binds to localhost.

## 7. Interfaces

### HTTP API

| Method and path | Purpose |
|---|---|
| `GET /` | Embedded UI. |
| `GET /api/scenarios` | Scenario catalog (names, descriptions, knobs, expectations). |
| `POST /api/runs` | Start a run. Body: `{"scenario": "...", "knobs": {...overrides}}`. Optional header `X-Request-Deadline` (RFC 3339 with ms). Streams NDJSON events. |
| `GET /api/runs/{id}/events` | Full timeline for a recent run, including events after the client left. |
| `GET /api/db/activity` | Current demo queries from `pg_stat_activity`. |
| `GET /api/runtime` | Goroutine count. |
| `POST /api/admin/shutdown` | Trigger graceful shutdown (only with `--allow-shutdown`). |

### CLI

```text
canceldemo serve      [--addr :8080] [--db-url ...] [--drain-timeout 5s] [--db-cancel-mode cancel-request]
                      [--allow-shutdown]
canceldemo scenarios                          # list the catalog
canceldemo run        --scenario client-abort [--cancel-after 1.5s] [--timeout 1s] [--propagate-deadline]
                      [--knob request-timeout=2s ...] [--server http://localhost:8080]
canceldemo watch-db   [--server ...]          # live pg_stat_activity view
```

`run` builds its root context with `signal.NotifyContext`, so Ctrl-C is a real client cancellation. It prints
the timeline as a live table, coloured by layer, then the final cause.

### UI

A single page:

- **Scenario picker** with description and expected outcome, plus editable knobs.
- **Start** and **Cancel** buttons. Cancel calls `abort()` on the `AbortController` passed to `fetch`.
- **Timeline swimlanes**, one lane per layer (client, http, app, db), with events placed on a shared time axis
  and cancellation events marked with their cause.
- **DB activity panel** and **goroutine counter**, polled, so the audience watches queries vanish (or not).

## 8. Package layout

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
    store/                   # Postgres store, schema, activity query
      schema.sql
    web/                     # handlers, NDJSON streaming, deadline header, shutdown
      ui/                    # index.html, app.js, style.css (go:embed)
    client/                  # HTTP client used by `canceldemo run` and `watch-db`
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
    SaveReport(ctx context.Context, r Report, q Query) error
    WriteAudit(ctx context.Context, e AuditEntry) error
}
```

`Query` carries the injected delay and failure for that call. Keeping fault injection in an explicit argument,
rather than in context values, follows the rule that contexts carry only request-scoped data.

## 9. Dependencies

Standard library first. Two additions, each justified:

| Module | Why |
|---|---|
| `github.com/jackc/pgx/v5` (via `pgx/v5/stdlib`) | The standard library has no Postgres driver. Used through `database/sql`, so the demo code shows the idiomatic `QueryContext` API. pgx also controls *how* a cancel reaches the server. |
| `golang.org/x/sync/errgroup` | Fan-out with fail-fast cancellation. It is the idiom the audience will use in real code. |

Postgres runs from `compose.yaml` (Docker). Postgres was chosen over SQLite because it is a separate server
process: the demo can prove the query was stopped *on the server*, which is the most convincing part.

## 10. Testing strategy

Core logic is test-driven (red, green, refactor), black-box where practical, table-driven by default, run with
`-race`.

| Layer | Test approach | Needs Postgres |
|---|---|---|
| `scenario` | Table tests: catalog is valid, knob JSON round-trips, overrides merge onto presets. | no |
| `timeline` | Hub records and replays events in order; concurrent emitters (`-race`); bounded history. | no |
| `report` | Hand-written fake `Store` that blocks on `ctx.Done()` or a delay. One table case per cancellation type: asserts returned error, `context.Cause`, which steps were cancelled, that `AfterFunc` cleanup ran once, that audit is written after cancel. Uses `testing/synctest` so timeouts run on a fake clock and tests stay fast and deterministic. | no |
| `web` | `httptest`: NDJSON streaming and flush; client disconnect cancels the handler ctx; `X-Request-Deadline` parsing (table: valid, past, malformed); request timeout maps to 504; shutdown refuses new runs and cancels in-flight runs after the grace period. | no (fake app) |
| `store` | Integration tests against real Postgres: cancel during `pg_sleep` returns an error wrapping `context.Canceled` and the backend leaves `pg_stat_activity`; cancel mid-transaction leaves no rows; injected failure raises. Skipped unless `CANCELDEMO_TEST_DATABASE_URL` is set; `make test-integration` starts the DB and sets it. | yes |
| End to end | The scenario catalog *is* the acceptance suite: every scenario runs through the real server and store, and its `Expectation` is asserted against the recorded timeline. | yes |

**Not test-driven, and why:** the browser UI (`index.html`, `app.js`). It is presentation glue with no
practical test seam in a no-build-step setup. Its logic is kept thin: it renders events the server already
classified. It is verified manually by running each scenario, and the same behaviour is covered from the CLI
in the end-to-end suite.

## 11. Build and run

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

## 12. Implementation plan

Tracer bullet first, then one cancellation type per slice. Every slice ends green and committed.

1. **Tracer bullet.** `happy-path` end to end: module, Makefile, compose, schema, store with one query,
   report with one step, `POST /api/runs` streaming NDJSON, a bare UI page, `canceldemo run`. Confirms the
   pgx cancel behaviour (open question 1).
2. **Client abort** (type 1): full report steps, errgroup fan-out, UI Cancel, CLI Ctrl-C and `--cancel-after`,
   DB activity panel.
3. **Deadlines and causes** (types 2, 3, 6): request and query timeouts, causes in every event, fallback when
   recommendations time out.
4. **Fail fast** (type 5).
5. **Transaction rollback** (type 7).
6. **Detached audit and AfterFunc cleanup** (types 8, 9), plus `GET /api/runs/{id}/events` for post-disconnect
   events.
7. **Deadline propagation** (type 4).
8. **Graceful shutdown** (type 10), including the admin endpoint.
9. **Ignored context** (type 11) and the goroutine counter.
10. **README** with a presenter script: the order to run scenarios and what to point at in each.

## 13. Open questions

1. **pgx cancel behaviour.** Confirm what pgx v5 does by default when a context is cancelled (cancel request vs.
   socket deadline) and how to select each, so `--db-cancel-mode` can show both. Settle this in slice 1.
2. **Module path.** Proposed `github.com/grocky/demos/go-cancellation`. Confirm the remote.
3. **Repo-level tooling.** Each demo is self-contained in its own directory with its own `go.mod` and Makefile.
   A root Makefile or `go.work` can come later if more Go demos appear.
4. **Presenting without Docker.** If a demo machine may lack Docker, an in-memory store that honours context
   could be a fallback, at the cost of losing the "query killed on the server" proof. Proposed: not now.
