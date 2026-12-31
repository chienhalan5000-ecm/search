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

Docker is enough, plus the deploy key that reads `go-platform`. On the PC it is in `/opt/ecm/secrets/go_platform_key`; elsewhere
put it into the variable `GO_PLATFORM_KEY`. The tests build the service with the race detector and run it against a real PostgreSQL and Kafka.

    test/run.sh up                      # once
    test/run.sh go test -race ./...     # about 4 minutes; add -run TestSameEventTwice for one test
    test/run.sh check                   # format, vet, staticcheck, go.mod, known vulnerabilities
    test/run.sh down

## Layout

- `main.go`: the commands, and the two lists to extend: `routes` for HTTP and `handlers` for events.
- `internal/ping`: the sample feature. A feature is one package with its HTTP handlers, event handlers and SQL.
- `internal/inbox`: the Kafka consumer. It knows nothing about search and becomes a module of its own (ADR 0026).
- `modules`: the download of the Go modules, for the image and the tests, with the public key of `github.com`.
- `db/migrations`: dbmate, plain SQL, up and down. Never change one that is on `main`.
- `*_test.go`: the tests of the running service; `harness_test.go` has the database, Kafka, collector and faults.

Settings, telemetry, HTTP and PostgreSQL come from [go-platform](https://github.com/chienhalan5000-ecm/go-platform), a private
module with versions. Its README says how to take a new version. Run `test/run.sh up` again after that: only `up` downloads modules
with the deploy key. Without it the tests stop with `could not read Username for 'https://github.com'`.

## Add a feature

1. Write the test in terms of what goes in (an event, a request) and what comes out.
2. Add a migration, then a package under `internal` with the handlers.
3. Register them in `main.go`, outside the `if` for `dev`. For events of another service add its topic to `topics`; the
   Kafka rights are in `infra/compose/tools/model.py`.

An HTTP handler returns its error. A `platform.Problem` is shown to the client; anything else becomes a 500 with a
`trace_id`, and the cause goes to the log. Use `platform.Query`, which refuses unknown parameters. Input that can be read
but is not accepted is a 422, for example a malformed id.

An event handler gets a transaction and must do all its work in it, because it can run more than once. Compare versions in
the SQL, as `ping.Pinged` does. Its error decides what happens to the message:

| The handler returns | What happens |
|---|---|
| an error of `Decode`, or one that wraps `inbox.ErrUnreadable` | `search.dlq` at once |
| an error that wraps `platform.ErrUnavailable` | the partition waits. Use it when a store other than PostgreSQL, such as MongoDB, does not answer; without it an outage moves good events to `search.dlq` |
| any other error, or a refusal of PostgreSQL because of the data | 5 attempts in about 3 seconds, then `search.dlq` |
| a PostgreSQL that is away, full, or lacks a table or a right | the partition waits; the handler has to do nothing |

Error texts go to the log and the dead letter, so they must not quote the payload. `platform.ErrorText` hides the values in errors of
pgx, `strconv` and URLs, not those in errors of other packages, such as `encoding/json`; the README of go-platform has the list. The
consumer promises:

- An event is stored once, however often it is delivered.
- Events of one key are handled in order. A failing event holds up only its own partition.
- A message without a valid `event_id`, `type` or `version` (1 to 2^53-1) goes to `search.dlq` at once. A type without a
  handler is skipped and counted.
- A dead letter is the unchanged message with the headers `dlq_reason`, `dlq_topic`, `dlq_partition` and `dlq_offset`. Its
  `event_id` is not saved, so it can be sent again after a repair.
- Each partition holds up to about 512 kB of waiting messages, or one larger message.

## Watch

Metrics go to the collector over OTLP, per topic:

| Metric | Alert when |
|---|---|
| `ecm.consumer.delay` | the age in seconds of the oldest event in work is above 60 |
| `ecm.consumer.dead_lettered` | it grows |
| `ecm.consumer.lag` | not an alert; events that wait |
| `ecm.consumer.applied`, `stale`, `duplicate`, `unknown` | not an alert; what happened to the events |

The delay is 0 when the worker is not connected to Kafka, so watch `/readyz` as well.
