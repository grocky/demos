# Go context cancellation demo

A small UI → app → Postgres application for showing how `context.Context` cancellation travels through a real
system, and what each layer sees when it happens. See [docs/design.md](docs/design.md) for the design and the
full list of planned scenarios.

## Run it

Requires Go 1.27 and Docker.

```sh
make db-up     # start Postgres on localhost:54329
make serve     # server and UI on http://localhost:8080
```

In another terminal:

```sh
./bin/canceldemo scenarios
./bin/canceldemo run --scenario happy-path

# A slow query, cancelled by the client after 1.5s. Ctrl-C cancels it the same way.
./bin/canceldemo run --knobs '{"delays": {"load-customer": "8s"}}' --cancel-after 1.5s
```

While a slow run is in flight, this shows the query on the Postgres server; after the cancel it is gone:

```sh
psql 'postgres://demo:demo@localhost:54329/canceldemo' \
  -c "select pid, state, query from pg_stat_activity where application_name = 'canceldemo' and state = 'active'"
```

## Develop

```sh
make help              # all targets
make test              # unit tests, race detector on
make test-integration  # also the Postgres tests (starts the database)
make lint
```
