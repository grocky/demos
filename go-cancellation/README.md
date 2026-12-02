# Go context cancellation demo

A small UI → app → Postgres application for showing how `context.Context` cancellation travels through a real
system, what each layer sees when it happens, and what goes wrong when the context is not passed on. Every
scenario can be run from the UI or the CLI, and every one is also an acceptance test. See
[docs/design.md](docs/design.md) for the design.

## Run it

Requires Go 1.27 and Docker.

```sh
make db-up     # start Postgres on localhost:54329
make serve     # server and UI on http://localhost:8080
```

`make serve` runs `canceldemo serve --allow-shutdown`, so the graceful-shutdown scenario can ask the server to
shut down (only from this machine). Run `make serve` again afterwards. Other `serve` flags: `--drain-timeout`
(default 5s) and `--max-open-conns` (default 5; 0 for no cap).

In another terminal:

```sh
./bin/canceldemo scenarios                      # the catalog
./bin/canceldemo scenarios dropped-context      # one scenario: its code next to its pair's
./bin/canceldemo run --scenario client-abort    # Ctrl-C cancels a run, like the UI's Cancel button
./bin/canceldemo watch-db                       # the demo's queries on Postgres, live
./bin/canceldemo load --scenario dropped-context
```

`run` takes the scenario's own client settings by default; `--cancel-after`, `--timeout`,
`--propagate-deadline`, `--shutdown-server-after` and `--knobs '{"delays": {"orders": "8s"}}'` override them.
`make demo SCENARIO=...` and `make load LOAD=...` are shortcuts.

## Presenter script

Use the UI on a projector, with `watch-db` in a terminal beside it if there is room. In the UI, the left column
shows what is running on Postgres and the server's gauges, live. Above the timeline, **The code** shows the
lines that make the scenario what it is, next to those of the scenario it is paired with. In the timeline,
**orphaned** rows (orange) are work still going for a client that has left, and **detached** rows (blue) are
work that outlives the caller on purpose.

For a mistake and its fix, run one, click **Pin this run**, then **Run** the pair: the two timelines sit side by
side.

### Part 1: cancellation working as it should

1. **`happy-path`**: the baseline. Point at the four layers (client, http, app, db), the three queries
   running in parallel, and the notification sent in the background after the response.
2. **`client-abort`**: the client hangs up at 1.5s. Watch the three queries vanish from Postgres within about
   100ms, every layer record the cancellation, and the `AfterFunc` cleanup run at the moment of cancel.
3. **`request-timeout`**: the same stop, triggered by the server's own 2s deadline. Point at the cause each
   layer records: not just "deadline exceeded", but *which* deadline.
4. **`query-timeout-fallback`**: a timeout on one query only. Recommendations are cancelled and left out; the
   report still comes back. A child's deadline never ends its parent.
5. **`fan-out-fail-fast`**: payments fails, and the errgroup cancels the other two queries at once, with the
   failure as the cause.
6. **`rollback-on-cancel`**: cancelled halfway through saving. The header row was written; cancelling the
   transaction's context rolls it back, and no row is kept.
7. **`detached-audit`**: cancelled, yet audited. The audit's rows are blue: `WithoutCancel` keeps the run's
   values but not its cancellation, and its own timeout stops it hanging.
8. **`deadline-not-propagated`**, pinned, then **`deadline-propagated`**: the same 1s client timeout. Without
   the `X-Request-Deadline` header the server only sees a hang-up; with it, the server stops the work itself,
   records the client's deadline as the cause, and answers.
9. **`graceful-shutdown`**: at 1s the client asks the server to shut down. New connections are refused, the run
   in flight gets the drain time to finish, and only then is it cancelled, with the client told why. Restart
   the server afterwards.

### Part 2: when the context does not get through

10. **`dropped-context`**, pinned, then **`client-abort`**: the client leaves at 1s, but the orders query stays
    on Postgres until 5s, and the app saves a report nobody will read. Everything after the hang-up is orange.
11. **`non-context-api`**: the same outcome from code that passes `ctx` everywhere, through a store that calls
    `db.Query` instead of `db.QueryContext`. It compiles and passes `go vet`; the `noctx` and `contextcheck`
    linters catch it.
12. **Pool exhaustion**, in a terminal: `make load` (20 `dropped-context` runs at once, all hanging up at
    500ms), then `make load LOAD=client-abort`. While dropped work holds all five connections, a healthy request
    goes from about 20ms to many seconds (12–22s when measured); with cancellation working it stays at about
    20ms.
13. **`severed-chain`**, pinned, then **`severed-chain-fixed`**: a timeout added on `context.Background()` works,
    so it looks right, but neither the client hanging up nor the server's own timeout reaches the app any
    more. Deriving the same timeout from `ctx` fixes it.
14. **`request-ctx-in-background`**, pinned, then **`happy-path`**: the opposite mistake. Background work given
    the request's context is cancelled the moment the handler returns, so the notification is never sent.
15. **Work that has no context to cancel**: `uncancellable-step`, `abandon-uncancellable`, `abandon-leak`, then
    `cooperative-step`. Watch the gauges. Blocking delays the cancellation until scoring ends. Abandoning frees
    the caller but keeps a CPU busy for nobody. With an unbuffered channel the goroutine never exits, and each
    run adds one more to "scoring goroutines". Checking `ctx` between chunks stops it within 10ms.

## Develop

```sh
make help              # all targets
make test              # unit tests, race detector on
make test-integration  # also the Postgres and acceptance tests (starts the database)
make lint
```

The acceptance suite (`internal/acceptance`) runs every scenario in the catalog through the real server and
Postgres, and checks it against the scenario's expectations. The deliberately wrong code lives only in files
named `unpropagated.go`.
