# Search skeleton: results

Run on 2026-12-24 on the PC (VirtualBox VM, 16 vCPU, 15 GB RAM, Docker 29.8.0). Two other agents ran containers at the same
time, among them a Kafka client lab, so times are not from a quiet machine. PostgreSQL 18.7, Apache Kafka 4.4.0 (one node,
SASL SCRAM-SHA-512, ACLs as on the platform), Go 1.27.5, dbmate 2.39.0.

## Tests

    test/run.sh go test -race -count=3 -v ./...

    99 x PASS, 0 x FAIL, 0 x DATA RACE        (33 tests, 3 times; the benchmark is skipped)
    26452 messages, 24000 events, faults map[Kafka down:6 PostgreSQL down:6 kill:3 offset commits lost:3 stop:2]   (each time)
    ok  	github.com/chienhalan5000-ecm/search	730.272s
    ok  	github.com/chienhalan5000-ecm/search/internal/platform	1.021s

After that the fetch size was made smaller (see "Bugs"), and the suite ran once more: 33 x PASS, 250.751s. The last change, to
end the process when the HTTP server fails, was followed by the API tests only.

The tests start the real binary, built with the race detector. After every process the harness checks its log: no race, no
password, nothing from a payload, every line is JSON.

| Promise | Test | How it is forced | Measured |
|---|---|---|---|
| Same event twice | `SameEventTwice` | Sent 3 times | |
| Old version after new | `OldVersionAfterNew` | 1, 3, 2, 3 | |
| Broken message to `search.dlq` | `BrokenMessageGoesTo...` | 9 kinds: JSON, fields, headers, refused row. Key, value and headers compared | |
| Bounded retry | `RetrySucceedsBeforeTheLimit` | The cause goes away after the first failure | |
| One bad partition stops no other | `BrokenPartitionDoesNot...` | 5 broken messages next to 500 good ones | 0.4 to 0.5 s for the 500 |
| Dead letter cannot be written | `MissingDeadLetterTopicBlocks` | Topic deleted, later created | Nothing lost |
| Unknown type | `UnknownTypeIsSkipped` | | |
| Killed between the two commits | `KilledBetweenDatabaseAnd...` | A proxy swallows offset commits, then SIGKILL: 40 of 40 come again, 0 are stored twice | Takeover 15 s |
| Database away | `DatabaseOutageBlocks...` | Refused, silent, and a missing right, each over 12 s | 0 dead letters; all in 0.9 to 4.9 s after the end |
| Two workers, one leaves | `TwoWorkersOneLeaves` | SIGTERM under load | In order, 0 events handled twice |
| Blocked worker gives partitions away | `BlockedWorkerGives...` | Only its database connection is cut | Below 4 s, the limit of the test |
| More events than fit | `Backlog` | 3,000 in one partition | In order |
| `traceparent` is the parent | `TraceparentIsTheParent...` | Compared in a fake collector; also missing and malformed | |
| Kafka away, wrong password, missing right | `KafkaOutage`, `WrongKafkaPassword`, `MissingKafkaRights` | Proxy, wrong file, ACL removed | Outage and right recover without a restart |
| SIGTERM | `Stop...` (5 tests) | Running request, running event, silent database, no collector, group waiting for a dead worker | At most 7 s |
| Everything together | `RandomFaults` | 40 s, two workers | In order, nothing lost |
| API | `ErrorsAreProblems...`, `HealthAndReadiness`, `BadSetting...`, `MigrationsUpDownUp` and others | | `/readyz` answers 503 within 3 s when the database is silent |

A process built with the race detector sleeps 1 s when it ends, so real stops are 1 s shorter than the test prints.

### Red first

The first run was five tests against an empty `main`. Four failed, but mostly with "not ready", which says little (the
migration test passed, its SQL was there). So the consumer was then written the obvious way: poll, handle, retry 5 times, dead
letter, automatic offset commit. The API tests passed, 13 worker tests failed. These failures drove the design:

    TestSameEventTwice: 2 writes and 0 processed events, want 2 and 2
    TestBrokenMessageGoesToTheDeadLetterTopic: 6 dead letters, want 9; dead letter without the original headers: []
    TestBrokenPartitionDoesNotHoldUpOthers: timeout after 10s: the other partition
    TestDatabaseOutageBlocksWithoutDeadLetters: timeout after 20s: a delay above 12 s in the metrics

### Bugs the tests found in the real version

- **The dead letter was never written after one failed try.** franz-go keeps the context of the first `ProduceSync` in the
  record, and that one had ended. Every try needs a new `kgo.Record`.
- **Stopping could take over 10 s** in two cases. `LeaveGroup` waits for a rebalance that is going on, and that waits for the
  session of a dead worker; `Close` waits for the same without a limit. And `pgxpool.Close` waits up to 15 s for a silent
  server. Both have a limit now.
- **The `event_id` header went to the log unchecked.** Now only a valid UUID does.
- **Memory:** a waiting record keeps its whole fetch in memory. With fetches of 8 MB the worker needed 203 to 215 MB for
  messages of 900 kB, more than its limit. With 1 MB it needs 90 to 98 MB and is not slower.
- **A cut database connection gave a 500** instead of a 503 on the first request.

### Breaking the code on purpose

Each change was made in a copy, and the named test had to fail. All 22 are caught.

| Change | Caught by |
|---|---|
| Mark the offset before handling | `DatabaseOutage`, `MissingDeadLetterTopic` |
| Save `event_id` outside the transaction | `RetrySucceeds`, `BrokenMessage` |
| Ignore a repeated `event_id` | `SameEventTwice`, `KilledBetween` |
| Blame the message for every failure | `DatabaseOutage`: 29 dead letters |
| Never blame the message for a database error | `BrokenMessage`: blocks |
| Do not cancel the work of a partition that is taken away | `BlockedWorker`: 10 s |
| Do not wait for that work | `TwoWorkers`: 3 events handled twice |
| Do not commit when partitions are taken away | `TwoWorkers`: 773 events handled twice |
| Stop the running transaction with the partition | `StopFinishesTheRunningEvent` |
| Use one record for all tries of a dead letter | `MissingDeadLetterTopic` |
| Give up when the dead letter cannot be written | `MissingDeadLetterTopic`: lost |
| Do not resume a paused partition | `Backlog` |
| Replace the waiting batch | `Backlog` |
| Two goroutines for one partition | `Backlog`, `RandomFaults`: 5,498 writes out of order |
| Let an older version win | `OldVersionAfterNew` |
| Ignore `traceparent` | `TraceparentIsTheParent` |
| Treat an unknown type as broken | `UnknownType` |
| Log the raw `event_id` header | `BrokenMessage` |
| Close the client without a limit | `StopWhileTheGroupWaits` |
| No time limit in `/readyz` | `HealthAndReadiness` |
| Show the cause in a 500 | `ErrorsAreProblems` |
| Cut requests on SIGTERM | `StopFinishesTheRunningRequest` |

"Do not cancel" and "Stop the running transaction" were not caught at first. `BlockedWorker` got a time limit, and
`StopFinishesTheRunningEvent` was added.

## Measurements

    docker exec -e SEARCH_BENCH=1 ecm-dev-search-test-go-1 go test -count=1 -v -run TestBenchConsume .

Worker without the race detector, `GOMEMLIMIT=100MiB`, one transaction per event, two runs:

| Backlog | Rate | Peak RSS |
|---|---|---|
| 30,000 events in one partition | 1,500 to 1,700/s | 42 MB |
| 30,000 events in 6 partitions | 6,300/s | 98 to 100 MB |
| 300 events of 900 kB in 6 partitions | 1,200 to 1,300/s | 90 to 98 MB |

The container limit is 192 MB for the worker and 128 MB for the API.

On the shared stack:

    docker compose -f compose.yaml -f services/search.yaml --profile search up -d --build --wait search search-worker

| | `search` | `search-worker` |
|---|---|---|
| Idle RAM after 60 s (`docker stats`) | 3.3 MiB | 5.7 MiB |
| Container start to "started" in the log | 85 ms | 90 ms, 13 ms more until it is in the group |
| `docker stop` | not timed | 0.33 s, exit code 0 |

Image 41.8 MB. The API and the worker answer `ok` on `/healthz` and `/readyz`, the broker shows `search.worker` as STABLE with all
6 partitions of `pricing.events`, and a request to `/dev/ping/{id}` is in Jaeger with method, route and status only.

`govulncheck` v1.11.0 and `staticcheck` 0.8.2: nothing found. `actionlint` 1.7.12 on `ci.yml`: nothing found.

## Choices

Versions were checked on 2026-12-24 in the Go module proxy, APIs in Context7 (`/twmb/franz-go`,
`/open-telemetry/opentelemetry-go`, `/websites/sqlc_dev_en`, `/amacneil/dbmate`) and in `go doc` of the pinned franz-go.

| Module | Version | Released |
|---|---|---|
| franz-go | 1.22.4, as in the relay; 1.22.5 was one day old | 2026-12-02 |
| pgx | 5.13.0 | 2026-11-11 |
| OpenTelemetry Go SDK and OTLP HTTP exporters | 1.48.0 | 2026-12-03 |
| kadm, kmsg, otlp proto, protobuf | used directly by tests only | |

**Plain pgx, not sqlc.** Both were tried on the three queries of the sample. sqlc 1.32.0 works well here: it reads our dbmate
migrations, uses the `uuid` package of Go 1.27, takes 0.5 s, and refuses a wrong column name before any test runs. It costs
105 generated lines, a config file, a tool in CI and a check that the generated code is current, for three statements. The
big query of this service is one search function with optional filters and sort orders, which sqlc has to express with `CASE`
and `IS NULL` in fixed SQL. In a small trial (300,000 rows, sort by an indexed price) that was as fast as separate SQL in the
default plan mode, 0.1 ms, but took 45 ms when a generic plan was forced. Every query here runs in a test against a real
PostgreSQL anyway. A service with many fixed queries, such as settlement, should decide again; sqlc may be better there.

**One goroutine per partition, not "poll, handle all, commit".** With the simple loop, one broken event holds up every topic of
the service for the length of its retries. The price is a queue per partition, pause and resume.

**Marked offsets are committed once per second,** not after every event. A crash repeats up to about a second of work, which
`event_id` makes harmless. An orderly stop or rebalance commits at once and repeats nothing.

**What blames the message:** PostgreSQL errors of class 22 and 23, and errors or panics of the handler on a working connection.
Everything else waits. In doubt the partition blocks, which shows in `ecm.consumer.delay`.

**Session timeout 15 s,** not the 45 s of the client. It is the time without work after a crash.

**Own HTTP middleware and consumer span,** not `otelhttp` and `kotel`: little code, two dependencies less, and we record only the
attributes that the collector allows.

**CI runs `test/run.sh`,** not a GitHub service container. The tests need Kafka with SASL, ACLs and a listener that points to
the test, so PC and CI use the same compose file.

## Not proven

- The whole trace with pricing and the relay. The relay was not running; the parent runs it.
- `ci.yml` on GitHub. Its commands were run on the PC, except the check for changed migrations, which needs git.
- More than two workers, more than one topic, more than one Kafka node, and a change of the partition count.
- The worker inside its memory limit under load: the peak is the RSS of the process, without a container limit.
- Days of running. `processed_event` grows without a cleanup (see the comment in the migration).
- A crash of PostgreSQL itself; its connections were only cut or silent.
- Image scan with Trivy and OSV-Scanner.
