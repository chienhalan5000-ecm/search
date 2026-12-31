# search

The search service of ECM. It will answer product searches from its own index and keep that index current from Kafka
events (ADR 0014). Today it is a skeleton: it proves the way from a Kafka event to the database and shows how a Go service
of ECM looks. The other Go services copy this shape.

One image, two processes:

- `search api` answers HTTP on `:8080`.
- `search worker` consumes `pricing.events` in the group `search.worker` and writes `search_db`. It also has HTTP on `:8080`,
  for health only.

Both have `/healthz` (the process answers; the container health check) and `/readyz` (PostgreSQL answers and, for the
worker, it is a member of its group). Both answer `{"status":"ok"}`. `search healthcheck` calls `/healthz`, because the
image has no shell.

## Run

On the PC, with the shared stack of the `infra` repository. The migrations run first.

    cd /opt/ecm/compose && ./ecm up search search-worker

With `APP_ENV=dev` there is a sample: the event `pricing.dev.pinged` ends up in `GET /dev/ping/{id}`. ECM-9 removes it.

| Variable | Used by | Meaning |
|---|---|---|
| `APP_ENV` | both | `dev` or `production` |
| `DATABASE_URL_FILE` | both | File with the PostgreSQL URL of `search_app` |
| `OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_ENDPOINT` | both | Name in traces, and `http://otel-collector:4318` |
| `KAFKA_BROKERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD_FILE` | worker | SASL SCRAM-SHA-512 |
| `HTTP_ADDR` | both | Optional, default `:8080` |

A missing or wrong setting stops the process with a message that names every problem.

## Test

Docker is enough, plus the deploy keys that read the private modules `go-platform` and `inbox`. On the PC they are in
`/opt/ecm/secrets`, as `go_platform_key` and `inbox_key`; elsewhere put them into the variables `GO_PLATFORM_KEY` and `INBOX_KEY`.
[deploy-key.sh](https://github.com/chienhalan5000-ecm/infra/blob/main/tools/git/deploy-key.sh) in `infra` makes the keys and gives them to CI.
The tests build the service with the race detector and run it against a real PostgreSQL and Kafka.

    test/run.sh up                      # once
    test/run.sh go test -race ./...     # about 4 minutes; add -run TestSameEventTwice for one test
    ../infra/ci/go/check.sh             # format, vet, staticcheck, go.mod, known vulnerabilities: the file that CI runs
    test/run.sh down

## Layout

- `main.go`: the commands, and the two lists to extend: `routes` for HTTP and `handlers` for events.
- `internal/ping`: the sample feature. A feature is one package with its HTTP handlers, event handlers and SQL.
- `modules`: the download of the Go modules, for the image and the tests, with the public key of `github.com`. Each private
  module has its own deploy key.
- `db/migrations`: dbmate, plain SQL, up and down. Never change one that is on `main`. The image `migrate` creates the table
  `processed_event` first, with `migrate.sh` of `inbox`.
- `*_test.go`: the tests of the running service; `harness_test.go` has the database, Kafka, collector and faults.

Settings, telemetry, HTTP and PostgreSQL come from [go-platform](https://github.com/chienhalan5000-ecm/go-platform), the Kafka
consumer and its table `processed_event` from [inbox](https://github.com/chienhalan5000-ecm/inbox) (ADR 0026). Both are private modules
with versions. The README of `go-platform` says how to take a new version. Run `test/run.sh up` again after that: only `up` downloads
modules with the deploy keys. Without it the tests stop with `could not read Username for 'https://github.com'`.

## Add a feature

1. Write the test in terms of what goes in (an event, a request) and what comes out.
2. Add a migration, then a package under `internal` with the handlers.
3. Register them in `main.go`, outside the `if` for `dev`. For events of another service add its topic to `topics`; the
   Kafka rights are in `infra/compose/tools/model.py`.

An HTTP handler returns its error. A `platform.Problem` is shown to the client; anything else becomes a 500 with a
`trace_id`, and the cause goes to the log. Use `platform.Query`, which refuses unknown parameters. Input that can be read
but is not accepted is a 422, for example a malformed id.

An event handler gets a transaction and must do all its work in it, because it can run more than once. Compare versions in
the SQL, as `ping.Pinged` does. What its error does to the message, and what the consumer promises, is in the README of
[inbox](https://github.com/chienhalan5000-ecm/inbox).

## Watch

Metrics go to the collector over OTLP, per topic:

| Metric | Alert when |
|---|---|
| `ecm.consumer.delay` | the age in seconds of the oldest event in work is above 60 |
| `ecm.consumer.dead_lettered` | it grows |
| `ecm.consumer.lag` | not an alert; events that wait |
| `ecm.consumer.applied`, `stale`, `duplicate`, `unknown` | not an alert; what happened to the events |

The delay is 0 when the worker is not connected to Kafka, so watch `/readyz` as well.
