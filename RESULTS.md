# Search skeleton: results

Run on 2026-12-24 on the PC (VirtualBox VM, 16 vCPU, 15 GB RAM, Docker 29.8.0). Two other agents ran containers at the same
time, among them a Kafka client lab, so times are not from a quiet machine. PostgreSQL 18.7, Apache Kafka 4.4.0 (one node,
SASL SCRAM-SHA-512, ACLs as on the platform), Go 1.27.5, dbmate 2.39.0.

## Tests

After the changes of the review (see below):

    test/run.sh go test -race -count=2 -timeout 20m -v ./...

    82 x PASS, 0 x FAIL, 0 x DATA RACE        (41 tests, twice; the benchmark is skipped)
    26452 messages, 24000 events, faults map[Kafka down:6 PostgreSQL down:8 kill:4 offset commits lost:4 stop:2]   (each time)
    ok  	github.com/chienhalan5000-ecm/search	497.237s
    ok  	github.com/chienhalan5000-ecm/search/internal/platform	17.189s

The last edits after that were comments and a line break. Once more on the final code: 41 x PASS, 264.180s and 9.230s.
`test/run.sh check` found nothing.

Since ECM-61 the consumer is the module `inbox`, and `WhoIsToBlame` runs there. The numbers in this file are from before.

The tests start the real binary, built with the race detector. After every process the harness checks its log: no race, no
password, nothing from a payload, every line is JSON.

| Promise | Test | How it is forced | Measured |
|---|---|---|---|
| Same event twice | `SameEventTwice` | Sent 3 times | |
| Old version after new | `OldVersionAfterNew` | 1, 3, 2, 3 | |
| Broken message to `search.dlq` | `BrokenMessageGoesTo...` | 14 kinds: JSON, fields, headers, refused row. Only the refused row is tried 5 times. Key, value and headers compared | |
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
| SIGTERM | `Stop...` (6 tests) | Running request, running event, silent database, no collector, group waiting for a dead worker, stop during a rebalance, everything silent at once | At most 8.0 s |
| Who is to blame | `WhoIsToBlame` | Real refusals of PostgreSQL (21000, 44000, 54000, P0001), values that pgx cannot encode or scan, another store away | The last one waits, the others are dead letters without the value |
| Largest message | `LargestMessageCanBeDeadLettered` | 999,820 bytes of payload | |
| Memory | `MemoryOfABlockedWorker`, `MemoryWhileOnePartitionWaits` | 300 events of 900 kB, 30 partitions, database away; small events that wait next to large ones that are done | 79 to 96 MB, 31 MB |
| Everything together | `RandomFaults` | 40 s, two workers | In order, nothing lost |
| API | `ErrorsAreProblems...`, `HealthAndReadiness`, `BadSetting...`, `MigrationsUpDownUp` and others | | `/readyz` answers 503 within 3 s when the database is silent |

### Review of the skeleton

An independent review found these points. Each got a test that failed first, except where the table says so.

| Finding | Failing test before the fix | Now |
|---|---|---|
| SQLSTATE 21, 44, 54, P0 block a partition for ever | `WhoIsToBlame`: no dead letter after 8 s, for all four | Dead letter after 5 attempts |
| An outage of another store is blamed on the message | `WhoIsToBlame`: dead letter "product view: unavailable" | `ErrUnavailable`: the partition waits |
| A message that cannot be read is tried 5 times; `version` is not checked | `BrokenMessage`: 36 retries, want 4; 9 dead letters, want 14 | At once; `version` is 1 to 2^53-1 |
| A payload near 1 MB cannot be dead-lettered | `LargestMessage`: not finished after 15 s | `ProducerBatchMaxBytes(1<<20)` |
| Memory above the limit | See "Memory" | 512 kB per partition, counted in bytes |
| Values in the log and in `dlq_reason` | `WhoIsToBlame`: `unable to encode []string{"0901234567"}`; `PanicInAnHTTPHandler`: `panic: 0901234567` | Hidden, also in errors of `Scan` and in the text of a `RAISE` |
| A client that hangs up is logged as a 500 | `ClientThatHangsUp`: ERROR in the log, status 500 in the span | Neither |
| `handlers()` is nil in production | `ProductionHandlesEverythingButTheSample` | Only the sample depends on `APP_ENV`. `routes()` was right already |
| 422, and JSON from the health endpoints | `ErrorsAreProblems`, `HealthAndReadiness` | As in the contract. A query string that cannot be parsed stays a 400 |
| Stopping can take 13 s, not 9 | `StopWhenNothingAnswers`: exit code 1 after 9 s | The limits add up to 8.5 s, measured 7.9 to 8.0 s |
| `processed_event` is not mentioned | No test, it is a comment | In the package comment of `inbox` |

Found on the way: while the worker gives partitions away, its other events did not know about a stop and began new attempts
(`StopDuringARebalance`: 8 attempts ended after the stop, 6 were running). They end with the stop now.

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
  messages of 900 kB, more than its limit. The fetch is 1 MB since then, and since the review a waiting record is a copy.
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

Again for the code that the review changed. All 9 are caught:

| Change | Caught by |
|---|---|
| Keep the record of the client instead of a copy | `MemoryWhileOnePartitionWaits`: 185 MB |
| Take 500 records per poll | `MemoryOfABlockedWorker`: 179 MB |
| Count events instead of bytes | `MemoryOfABlockedWorker`: 302 MB |
| Do not resume a paused partition | `Backlog` |
| Let events begin a new attempt after the stop | `StopDuringARebalance` |
| A limit each for the last commit and for leaving | `StopWhenNothingAnswers` |
| Accept a `version` above 2^53-1 | `BrokenMessage` |
| Try an unreadable message again | `BrokenMessage` |
| Default batch size for dead letters | `LargestMessage` |

"Do not cancel" and "Stop the running transaction" were not caught at first. `BlockedWorker` got a time limit, and
`StopFinishesTheRunningEvent` was added.

## Measurements

    docker exec -e SEARCH_BENCH=1 ecm-dev-search-test-go-1 go test -count=3 -v -run TestBench .

Worker without the race detector, `GOMEMLIMIT=100MiB`, one transaction per event, messages not compressed, like those of the
relay. For this table `topics` in a copy of `main.go` had 5 topics with 6 partitions each. "Before" is the code before the
review. Three runs each:

| | Before | After |
|---|---|---|
| 30,000 events, one partition per topic | 4,900 to 5,600/s, 83 to 87 MB | 5,300 to 5,900/s, 88 to 90 MB |
| 30,000 events, 30 partitions | 5,200 to 5,900/s, 63 MB | 5,700 to 5,900/s, 103 to 105 MB |
| 300 events of 900 kB, 30 partitions | 910 to 980/s, 37 to 38 MB | 770 to 820/s, 40 to 42 MB |
| The same, database away for 20 s | 85 MB | 62 to 66 MB |
| Peak after the database came back | 115 to 117 MB | 87 to 93 MB |
| Delay of single events, median / 99 % | 1.5 to 1.7 ms / 9 to 14 ms | 1.5 to 1.7 ms / 4 to 16 ms |

The container limit is 192 MB for the worker and 128 MB for the API.

### Memory

The review saw 238 MB. With messages like those of the relay the old code stayed at 85 MB while blocked and 117 MB after. It
needs compressed messages to pass the limit: Kafka and the client limit a fetch by its compressed size, so 256 kB brought 5
messages of 900 kB per partition at once. The relay never compresses, but the limit must not depend on that. One run each,
5 topics, 30 partitions, 300 events of 900 kB, database away for 20 s:

| Option | Compressed with snappy | Not compressed | Delay of single events, median |
|---|---|---|---|
| Before: one batch in work, one waiting | 281 MB | 86 MB | 1.8 ms |
| Pause at the first batch | not measured | 59 MB | 270 ms |
| Pause at the first batch, `FetchMaxWait` 50 ms, not 500 | 170 MB | 59 MB | 28 ms |
| 512 kB per partition, 500 records per poll | 179 MB | not measured | not measured |
| **512 kB per partition, one record per poll** | 91 MB | 66 MB | 1.7 ms |

Pausing at the first batch is simple, but a resumed partition has to wait for the running fetch of the others. With a limit
in bytes a partition with small events is never paused in normal work. One record per poll is what makes the limit exact:
the client drops the rest of a fetch when the partition is paused, and reads it again later. The price is about 16 % of the
rate for messages of 900 kB, and with compressed ones it was 345/s instead of 1,200/s.

One fetch is still unpacked as a whole. A publisher that compresses very well could pass any limit with it. Setting
`compression.type=uncompressed` on the topics would rule that out; this belongs to the platform.

On the shared stack:

    docker compose -f compose.yaml -f services/search.yaml --profile search up -d --build --wait search search-worker

| | `search` | `search-worker` |
|---|---|---|
| Idle RAM after 60 s (`docker stats`) | 5.2 MiB | 6.3 MiB |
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

**What blames the message:** PostgreSQL errors of class 21, 22, 23, 44, 54 and P0, and errors or panics of the handler on a
working connection, unless they wrap `ErrUnavailable`. Everything else waits. In doubt the partition blocks, which shows in
`ecm.consumer.delay`. The consumer does not guess that a network error of a handler is an outage: the handler has to say it.

**Session timeout 15 s,** not the 45 s of the client. It is the time without work after a crash.

**Own HTTP middleware and consumer span,** not `otelhttp` and `kotel`: little code, two dependencies less, and we record only the
attributes that the collector allows.

**CI runs `test/run.sh`,** not a GitHub service container. The tests need Kafka with SASL, ACLs and a listener that points to
the test, so PC and CI use the same compose file.

## CI time

The last run of `ci.yml` on `main` took 9 min 39 s: 73 s to start the containers, 136 s for `check`, 361 s for the tests, of which
267 s are the tests and the rest is compiling. The budget is 2,000 minutes per month.

Done, in the harness only, no test is weaker: the Kafka client of the tests looks at new topics at once (it could wait 5 s per
test), and a process with the race detector no longer sleeps 1 s when it ends. The suite takes 249 to 264 s on the PC, before
278 s, although it has 8 more tests that need about 35 s. `t.Parallel` is used in `internal/platform`; in the main package all
tests share the consumer group and its topics, and the API tests that do not need them take 14 s together.

Not done:

| Option | Saves | Why not |
|---|---|---|
| Keep `/go` (modules and build cache) with `actions/cache` | At most about 3 min of compiling. On the PC a second `check` takes 3 s, the first 16 s | The volume must become a folder on the runner that uid 10001 can write. Only a run on GitHub can prove it |
| Skip the run on `main` after a merge | Half of the runs | Two merged branches would not be tested together. A decision for all repos |
| Random faults and outages only at night | 100 s | Weakens the check of a pull request |

## Not proven

- The whole trace with pricing and the relay in Jaeger. The event itself was checked on the shared stack: `POST /dev/ping` of
  pricing, 3 s later `GET /dev/ping/{id}` of search answers with the same id and version.
- `ci.yml` on GitHub. Its commands were run on the PC, except the check for changed migrations, which needs git.
- More than two workers, more than one Kafka node, and a change of the partition count. Five topics ran only in the benchmark.
- The worker inside its memory limit under load: the peak is the RSS of the process, without a container limit.
- A stop in under 9 s when Kafka goes silent in the middle of a rebalance and PostgreSQL is silent too: one more commit runs into
  its limit, and the process ends itself after 9 s with exit code 1. Its events come again, which is harmless.
- Days of running. `processed_event` grows without a cleanup (ECM-65).
- A crash of PostgreSQL itself; its connections were only cut or silent.
- Image scan with Trivy and OSV-Scanner.
