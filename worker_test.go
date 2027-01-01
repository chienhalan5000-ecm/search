package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/chienhalan5000-ecm/contracts"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

const processSpan = "process pricing.events"

func TestSameEventTwice(t *testing.T) {
	e := newEnv(t)
	e.ready("worker")
	first, other := pinged(e.newID(), 1), pinged(e.newID(), 1)
	publish(t, first, first, other)
	waitCommitted(t, 3, 10*time.Second)
	publish(t, first)
	waitCommitted(t, 4, 10*time.Second)
	if n := e.count("SELECT count(*) FROM audit"); n != 2 || e.processed() != 2 {
		t.Errorf("%d writes and %d processed events, want 2 and 2", n, e.processed())
	}
	waitFor(t, "2 counted duplicates", 5*time.Second, func() bool { return e.otlp.metric("ecm.consumer.duplicate") == 2 })
}

func TestOldVersionAfterNew(t *testing.T) {
	e := newEnv(t)
	e.ready("worker")
	id := e.newID()
	publish(t, pinged(id, 1), pinged(id, 3), pinged(id, 2), pinged(id, 3))
	waitCommitted(t, 4, 10*time.Second)
	if got := e.version(id); got != 3 {
		t.Errorf("version %d, want 3", got)
	}
	if n := e.count("SELECT count(*) FROM audit"); n != 2 || e.processed() != 4 {
		t.Errorf("%d writes and %d processed events, want 2 and 4", n, e.processed())
	}
	waitFor(t, "2 counted stale events", 5*time.Second, func() bool { return e.otlp.metric("ecm.consumer.stale") == 2 })
}

// The examples of the contract are what pricing promises to send.
func TestExamplesOfTheContract(t *testing.T) {
	e := newEnv(t)
	e.ready("worker")
	file, err := contracts.Files.ReadFile("events/pricing/pricing.dev.pinged.schema.json")
	check(t, err)
	var schema struct{ Examples []json.RawMessage }
	check(t, json.Unmarshal(file, &schema))
	if len(schema.Examples) == 0 {
		t.Fatal("the contract has no example")
	}
	for i, example := range schema.Examples {
		var want struct {
			ID      uuid.UUID
			Version int
		}
		check(t, json.Unmarshal(example, &want))
		ev := pinged(want.ID, want.Version)
		ev.payload = string(example)
		publish(t, ev)
		waitCommitted(t, i+1, 10*time.Second)
		if got := e.version(want.ID); got != want.Version {
			t.Errorf("example %d: version %d, want %d", i, got, want.Version)
		}
	}
	if n := len(deadLetters(t)); n != 0 {
		t.Errorf("%d dead letters, want 0", n)
	}
}

func TestUnknownTypeIsSkipped(t *testing.T) {
	e := newEnv(t)
	e.ready("worker")
	id := e.newID()
	publish(t, pinged(id, 1).with("type", "pricing.price.changed"), pinged(id, 2))
	waitCommitted(t, 2, 10*time.Second)
	if got := e.version(id); got != 2 || e.processed() != 1 {
		t.Errorf("version %d, %d processed events, want 2 and 1", got, e.processed())
	}
	if n := len(deadLetters(t)); n != 0 {
		t.Errorf("%d dead letters, want 0", n)
	}
	waitFor(t, "1 counted unknown event", 5*time.Second, func() bool { return e.otlp.metric("ecm.consumer.unknown") == 1 })
}

func TestSampleEventIsUnknownInProduction(t *testing.T) {
	e := newEnv(t)
	e.ready("worker", "APP_ENV", "production")
	id := e.newID()
	publish(t, pinged(id, 1))
	waitCommitted(t, 1, 10*time.Second)
	if got := e.version(id); got != 0 {
		t.Errorf("version %d, want 0", got)
	}
}

func TestBrokenMessageGoesToTheDeadLetterTopic(t *testing.T) {
	e := newEnv(t)
	e.exec("ALTER TABLE dev_ping ADD CONSTRAINT not_666 CHECK (version <> 666)")
	p := e.ready("worker")
	payload := func(ev event, s string) event { ev.payload = s; return ev }
	broken := map[string]struct {
		event  event
		reason string
	}{
		"not JSON":          {payload(pinged(e.idIn(0), 1), canary+"{"), "not valid JSON"},
		"wrong field type":  {payload(pinged(e.idIn(1), 1), `{"id":"`+e.newID().String()+`","version":"`+canary+`"}`), "version"},
		"wrong id":          {payload(pinged(e.idIn(2), 1), `{"id":"`+canary+`","version":1}`), "payload"},
		"no id":             {payload(pinged(e.idIn(3), 1), `{"version":1}`), "id"},
		"no version":        {payload(pinged(e.idIn(4), 1), `{"id":"`+e.newID().String()+`"}`), "version"},
		"no event_id":       {pinged(e.idIn(5), 1).without("event_id"), "event_id"},
		"wrong event_id":    {pinged(e.idIn(0), 1).with("event_id", canary), "event_id"},
		"no type":           {pinged(e.idIn(1), 1).without("type"), "type"},
		"no version header": {pinged(e.idIn(3), 1).without("version"), "header version"},
		"version 0":         {pinged(e.idIn(4), 1).with("version", "0"), "header version"},
		"version -1":        {pinged(e.idIn(5), 1).with("version", "-1"), "header version"},
		"version text":      {pinged(e.idIn(0), 1).with("version", canary), "header version"},
		"version 2^53":      {pinged(e.idIn(1), 1).with("version", "9007199254740992"), "header version"},
		"row refused":       {pinged(e.idIn(2), 666), "not_666"},
	}
	n := 0
	for name, b := range broken {
		b.event = b.event.with("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01").with("test", name)
		id := uuid.MustParse(b.event.key)
		publish(t, b.event, pinged(id, 5).with("version", "9007199254740991")) // the event behind it must still arrive
		n += 2
		broken[name] = b
	}
	waitCommitted(t, n, 60*time.Second)

	letters := deadLetters(t)
	if len(letters) != len(broken) {
		t.Errorf("%d dead letters, want %d", len(letters), len(broken))
	}
	for _, r := range letters {
		b, ok := broken[header(r, "test")]
		if !ok {
			t.Fatalf("dead letter without the original headers: %v", r.Headers)
		}
		if string(r.Key) != b.event.key || string(r.Value) != b.event.payload {
			t.Errorf("%s: key or value changed", header(r, "test"))
		}
		for k, v := range b.event.headers {
			if header(r, k) != v {
				t.Errorf("%s: header %s = %q, want %q", header(r, "test"), k, header(r, k), v)
			}
		}
		reason := header(r, "dlq_reason")
		if !strings.Contains(reason, b.reason) || strings.Contains(reason, canary) {
			t.Errorf("%s: reason %q must contain %q and no payload", header(r, "test"), reason, b.reason)
		}
		if header(r, "dlq_topic") != topic || header(r, "dlq_partition") != fmt.Sprint(partitionOf(b.event.key)) || header(r, "dlq_offset") == "" {
			t.Errorf("%s: origin %v", header(r, "test"), r.Headers)
		}
		if got := e.version(uuid.MustParse(b.event.key)); got != 5 {
			t.Errorf("%s: the next event of the key was not handled: version %d", header(r, "test"), got)
		}
	}
	// Trying again helps only when a handler failed, not when the message cannot be read.
	if got := strings.Count(p.logs(), "event failed, will retry"); got != 4 {
		t.Errorf("%d retries, want 4, all for the refused row", got)
	}
	// An operator must be able to send a repaired message again under the same event_id.
	if got := e.processed(); got != len(broken) {
		t.Errorf("%d processed events, want only the %d good ones", got, len(broken))
	}
	waitFor(t, "counted dead letters", 5*time.Second, func() bool {
		return e.otlp.metric("ecm.consumer.dead_lettered") == float64(len(broken))
	})
}

// The largest message that the relay can send must still fit with the headers of a dead letter.
func TestLargestMessageCanBeDeadLettered(t *testing.T) {
	e := newEnv(t)
	e.ready("worker")
	ev := pinged(e.newID(), 1)
	ev.payload += strings.Repeat("x", 999_820-len(ev.payload))
	publish(t, ev)
	waitCommitted(t, 1, 15*time.Second)
	if letters := deadLetters(t); len(letters) != 1 || string(letters[0].Value) != ev.payload {
		t.Errorf("%d dead letters, or the payload changed", len(letters))
	}
}

func TestRetrySucceedsBeforeTheLimit(t *testing.T) {
	e := newEnv(t)
	e.exec("ALTER TABLE dev_ping ADD CONSTRAINT not_666 CHECK (version <> 666)")
	p := e.ready("worker")
	id := e.newID()
	publish(t, pinged(id, 666))
	waitFor(t, "the first failure", 10*time.Second, func() bool { return strings.Contains(p.logs(), "not_666") })
	e.exec("ALTER TABLE dev_ping DROP CONSTRAINT not_666")
	waitCommitted(t, 1, 10*time.Second)
	if got := e.version(id); got != 666 || len(deadLetters(t)) != 0 {
		t.Errorf("version %d and %d dead letters, want 666 and 0", got, len(deadLetters(t)))
	}
}

func TestBrokenPartitionDoesNotHoldUpOthers(t *testing.T) {
	e := newEnv(t)
	e.exec("ALTER TABLE dev_ping ADD CONSTRAINT not_666 CHECK (version <> 666)")
	e.ready("worker")
	bad := pinged(e.idIn(0), 666)
	publish(t, bad, bad, bad, bad, bad)
	var good []event
	for range 500 {
		good = append(good, pinged(e.idIn(1), 1))
	}
	publish(t, good...)
	took := waitFor(t, "the other partition", 10*time.Second, func() bool { return e.processed() == len(good) })
	t.Logf("500 events of another partition took %s while 5 broken ones were retried", took)
	if n := len(deadLetters(t)); n >= 5 {
		t.Errorf("the broken partition was already finished, the test proves nothing")
	}
	waitCommitted(t, 505, 60*time.Second)
}

// More than the worker takes at once: it has to pause the partition and go on later.
func TestBacklog(t *testing.T) {
	e := newEnv(t)
	ids := []uuid.UUID{e.idIn(0), e.idIn(0), e.idIn(0)}
	const versions = 1000
	e.sequence(ids, versions, 0)()
	p := e.ready("worker")
	waitFor(t, "the lag in the metrics", 10*time.Second, func() bool { return e.otlp.metric("ecm.consumer.lag") > 1000 })
	took := waitFor(t, "all events", 60*time.Second, func() bool { return e.count("SELECT count(*) FROM audit") == versions*len(ids) })
	t.Logf("%d events of one partition in %s", versions*len(ids), took)
	e.inOrder(ids, versions)
	waitFor(t, "the lag to go back to 0", 5*time.Second, func() bool { return e.otlp.metric("ecm.consumer.lag") == 0 })
	p.stop()
}

func TestMissingDeadLetterTopicBlocks(t *testing.T) {
	e := newEnv(t)
	p := e.ready("worker")
	_, err := admin.DeleteTopics(t.Context(), dlq)
	check(t, err)
	id := e.newID()
	bad := pinged(id, 1)
	bad.payload = "{"
	publish(t, bad, pinged(id, 2))
	waitFor(t, "the failed write to be logged", 60*time.Second, func() bool { return strings.Contains(p.logs(), "cannot write to the dead-letter topic") })
	if got := committed(t); got != 0 || e.version(id) != 0 {
		t.Errorf("%d messages finished, version %d: the broken one is lost", got, e.version(id))
	}
	createTopic(t, dlq, 1)
	waitCommitted(t, 2, 90*time.Second)
	if n := len(deadLetters(t)); n == 0 || e.version(id) != 2 {
		t.Errorf("%d dead letters, version %d", n, e.version(id))
	}
}

func TestKilledBetweenDatabaseAndOffsetCommit(t *testing.T) {
	e := newEnv(t)
	kafkaLink.set(noCommit) // the broker never sees the offset commits
	p := e.ready("worker")
	var events []event
	for range 40 {
		events = append(events, pinged(e.newID(), 1))
	}
	publish(t, events...)
	waitFor(t, "all events in the database", 10*time.Second, func() bool { return e.processed() == 40 })
	p.kill()
	if got := committed(t); got != 0 {
		t.Fatalf("%d offsets are committed, the test proves nothing", got)
	}
	kafkaLink.set(open)

	start := time.Now()
	e.ready("worker")
	t.Logf("a new worker took over %s after the kill", time.Since(start).Round(100*time.Millisecond))
	waitCommitted(t, 40, 30*time.Second)
	if n := e.count("SELECT count(*) FROM audit"); n != 40 || e.processed() != 40 {
		t.Errorf("%d writes and %d processed events, want 40 and 40", n, e.processed())
	}
	waitFor(t, "40 counted duplicates", 5*time.Second, func() bool { return e.otlp.metric("ecm.consumer.duplicate") == 40 })
}

func TestDatabaseOutageBlocksWithoutDeadLetters(t *testing.T) {
	outages := map[string]struct{ begin, end func(e *env) }{
		"connections refused": {func(e *env) { e.pg.set(down) }, func(e *env) { e.pg.set(open) }},
		"no answer":           {func(e *env) { e.pg.set(hang) }, func(e *env) { e.pg.set(open) }},
		"rights missing": {func(e *env) { e.exec("REVOKE INSERT ON dev_ping FROM search_app") },
			func(e *env) { e.exec("GRANT INSERT ON dev_ping TO search_app") }},
	}
	for name, outage := range outages {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.ready("worker")
			outage.begin(e)
			var events []event
			for i := range 30 {
				events = append(events, pinged(e.idIn(int32(i%partitions)), 1))
			}
			publish(t, events...)
			// Much longer than the retries of a broken message last. The age must show the outage meanwhile.
			waitFor(t, "a delay above 12 s in the metrics", 20*time.Second, func() bool { return e.otlp.metric("ecm.consumer.delay") > 12 })
			if n := len(deadLetters(t)); n != 0 || committed(t) != 0 {
				t.Errorf("%d dead letters, %d finished messages, want 0 and 0", n, committed(t))
			}
			outage.end(e)
			t.Logf("all events are in %s after the end of the outage", waitCommitted(t, 30, 15*time.Second).Round(100*time.Millisecond))
			if e.processed() != 30 || len(deadLetters(t)) != 0 {
				t.Errorf("%d processed events, %d dead letters", e.processed(), len(deadLetters(t)))
			}
			waitFor(t, "the delay to go back to 0", 5*time.Second, func() bool { return e.otlp.metric("ecm.consumer.delay") == 0 })
		})
	}
}

func TestKafkaOutage(t *testing.T) {
	e := newEnv(t)
	p := e.ready("worker")
	publish(t, pinged(e.newID(), 1))
	waitCommitted(t, 1, 10*time.Second)
	kafkaLink.set(down)
	publish(t, pinged(e.newID(), 1))
	time.Sleep(3 * time.Second)
	if p.status("/healthz") != 200 {
		t.Error("healthz fails, but a restart does not repair Kafka")
	}
	kafkaLink.set(open)
	t.Logf("caught up %s after Kafka came back", waitCommitted(t, 2, 30*time.Second).Round(100*time.Millisecond))
	kafkaLink.set(down)
	t.Logf("stopped in %s without Kafka", p.stop())
}

// Rights can come after the worker, for example when a new topic is provisioned. It must recover without a person.
func TestMissingKafkaRights(t *testing.T) {
	e := newEnv(t)
	read := kadm.NewACLs().Topics(topic).ResourcePatternType(kadm.ACLPatternLiteral).Operations(kadm.OpRead).Allow("User:search").AllowHosts()
	revoke := kadm.NewACLs().Topics(topic).ResourcePatternType(kadm.ACLPatternLiteral).Operations(kadm.OpRead).Allow("User:search").AllowHosts()
	_, err := admin.DeleteACLs(t.Context(), revoke)
	check(t, err)
	grant := func() {
		_, err := admin.CreateACLs(context.Background(), read)
		check(t, err)
	}
	t.Cleanup(grant)
	p := e.start("worker")
	publish(t, pinged(e.newID(), 1))
	waitFor(t, "the missing right to be logged", 20*time.Second, func() bool { return strings.Contains(p.logs(), "TOPIC_AUTHORIZATION_FAILED") })
	time.Sleep(5 * time.Second)
	t.Logf("%d log lines without the right", strings.Count(p.logs(), "\n"))
	grant()
	t.Logf("working %s after the right came", waitCommitted(t, 1, 60*time.Second).Round(100*time.Millisecond))
}

func TestWrongKafkaPassword(t *testing.T) {
	e := newEnv(t)
	file := filepath.Join(t.TempDir(), "password")
	check(t, os.WriteFile(file, []byte("wrong-password"), 0o600))
	p := e.start("worker", "KAFKA_PASSWORD_FILE", file)
	time.Sleep(8 * time.Second)
	if p.status("/healthz") != 200 || p.status("/readyz") != 503 {
		t.Errorf("healthz %d, readyz %d, want 200 and 503", p.status("/healthz"), p.status("/readyz"))
	}
	log := p.logs()
	if lines := strings.Count(log, "\n"); lines > 50 || !strings.Contains(log, "SASL_AUTHENTICATION_FAILED") || strings.Contains(log, "wrong-password") {
		t.Errorf("%d log lines in 8 s, want a few that name the cause", lines)
	}
}

func TestStopFinishesTheRunningEvent(t *testing.T) {
	e := newEnv(t)
	p := e.ready("worker")
	tx, err := e.db.Begin(t.Context())
	check(t, err)
	_, err = tx.Exec(t.Context(), "LOCK TABLE dev_ping")
	check(t, err)
	publish(t, pinged(e.newID(), 1))
	waitFor(t, "the event to wait for the lock", 10*time.Second, func() bool {
		return e.count("SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND wait_event_type = 'Lock'", e.name) == 1
	})
	released := make(chan error, 1)
	time.AfterFunc(time.Second, func() { released <- tx.Rollback(t.Context()) })
	p.stop()
	check(t, <-released)
	if e.processed() != 1 || committed(t) != 1 {
		t.Errorf("%d processed events, %d finished messages, want 1 and 1", e.processed(), committed(t))
	}
}

func TestStopWhileTheDatabaseHangs(t *testing.T) {
	e := newEnv(t)
	p := e.ready("worker")
	publish(t, pinged(e.newID(), 1))
	waitCommitted(t, 1, 10*time.Second)
	e.pg.set(hang)
	publish(t, pinged(e.newID(), 2))
	time.Sleep(time.Second)
	t.Logf("stopped in %s", p.stop())
}

// The worst case: the last event, the offset commit, leaving the group, the database and the collector all run into their
// limits. They have to add up to less than the 9 seconds after which the process gives up with exit code 1.
func TestStopWhenNothingAnswers(t *testing.T) {
	e := newEnv(t)
	collector := &proxy{}
	check(t, collector.listen("127.0.0.1:0", strings.TrimPrefix(e.otlp.URL, "http://")))
	p := e.ready("worker", "OTEL_EXPORTER_OTLP_ENDPOINT", "http://"+collector.addr)
	kafkaLink.set(noCommit) // so there is an offset left to commit
	publish(t, pinged(e.newID(), 1))
	waitFor(t, "the first event", 10*time.Second, func() bool { return e.processed() == 1 })
	e.pg.set(hang)
	publish(t, pinged(e.newID(), 1))
	waitFor(t, "the event to be in work", 5*time.Second, func() bool { return e.otlp.metric("ecm.consumer.delay") > 0 })
	kafkaLink.set(hang)
	collector.set(hang)
	t.Logf("stopped in %s", p.stop())
}

// While the worker gives partitions away it cannot stop polling. Its other events must know about the stop all the same.
func TestStopDuringARebalanceWhileTheDatabaseHangs(t *testing.T) {
	e := newEnv(t)
	p := e.ready("worker")
	e.pg.set(hang)
	for i := range int32(partitions) {
		publish(t, pinged(e.idIn(i), 1))
	}
	waitFor(t, "the events to be in work", 5*time.Second, func() bool { return e.otlp.metric("ecm.consumer.lag") == partitions })
	e.start("worker")
	waitFor(t, "the rebalance", 10*time.Second, func() bool { return strings.Contains(p.logs(), "giving partitions away") })
	t.Logf("stopped in %s", p.stop())
	_, log, _ := strings.Cut(p.logs(), `"msg":"stopping"`)
	if n := strings.Count(log, "event waits"); n > partitions {
		t.Errorf("%d attempts ended after the stop, at most %d were running: new ones began", n, partitions)
	}
}

// sequence publishes versions 1..n of several ids, mixed, from its own goroutine. A part of the messages comes twice, as
// after a crash of the relay. It returns the number of messages.
func (e *env) sequence(ids []uuid.UUID, n int, pause time.Duration) (wait func() int) {
	var wg sync.WaitGroup
	messages := 0
	wg.Go(func() {
		rng := rand.New(rand.NewSource(seed))
		for v := 1; v <= n; v++ {
			var batch []event
			for _, id := range ids {
				ev := pinged(id, v)
				batch = append(batch, ev)
				if rng.Intn(10) == 0 {
					batch = append(batch, ev)
				}
			}
			publish(e.t, batch...)
			messages += len(batch)
			time.Sleep(pause)
		}
	})
	return func() int { wg.Wait(); return messages }
}

// inOrder checks that every version of every id was written exactly once and in order.
func (e *env) inOrder(ids []uuid.UUID, n int) {
	e.t.Helper()
	bad := e.count(`SELECT count(*) FROM (SELECT version, row_number() OVER (PARTITION BY id ORDER BY seq) AS want FROM audit)
		WHERE version <> want`)
	if total := e.count("SELECT count(*) FROM audit"); bad != 0 || total != n*len(ids) || e.processed() != total {
		e.t.Errorf("%d writes, %d out of order, %d processed events, want %d writes in order", total, bad, e.processed(), n*len(ids))
	}
}

func (e *env) newIDs(n int) (ids []uuid.UUID) {
	for range n {
		ids = append(ids, e.newID())
	}
	return ids
}

func TestTwoWorkersOneLeaves(t *testing.T) {
	e := newEnv(t)
	leaving := e.ready("worker")
	ids := e.newIDs(30)
	wait := e.sequence(ids, 300, 20*time.Millisecond) // about 6 seconds
	staying := e.ready("worker")
	time.Sleep(time.Second)
	t.Logf("left in %s", leaving.stop())
	total := wait()
	waitCommitted(t, total, 20*time.Second)
	staying.stop() // which sends the last metrics
	e.inOrder(ids, 300)
	// Partitions that are handed over in an orderly way are not handled twice.
	if handled := e.otlp.metric("ecm.consumer.applied") + e.otlp.metric("ecm.consumer.duplicate"); int(handled) != total {
		t.Errorf("%v events handled, want %d", handled, total)
	}
	for name, count := range e.otlp.perProcess("ecm.consumer.applied") {
		t.Logf("%s: %v events", name, count)
		if count == 0 {
			t.Errorf("%s had nothing to do, the test proves nothing", name)
		}
	}
	if n := len(deadLetters(t)); n != 0 {
		t.Errorf("%d dead letters", n)
	}
}

// A worker that waits for its database must still give partitions away, or it stops the whole group.
func TestBlockedWorkerGivesPartitionsAway(t *testing.T) {
	e := newEnv(t)
	broken := &proxy{}
	check(t, broken.listen("127.0.0.1:0", os.Getenv("TEST_PG_HOST")+":5432"))
	file := filepath.Join(t.TempDir(), "dsn")
	check(t, os.WriteFile(file, []byte(dsn("search_app", appPass, broken.addr, e.name)), 0o600))
	blocked := e.ready("worker", "DATABASE_URL_FILE", file)
	broken.set(down)
	var events []event
	for i := range 60 {
		events = append(events, pinged(e.idIn(int32(i%partitions)), 1))
	}
	publish(t, events...)
	waitFor(t, "the worker to be blocked", 10*time.Second, func() bool { return strings.Contains(blocked.logs(), "will retry") })

	start := time.Now()
	e.ready("worker")
	waitFor(t, "the healthy worker to do its half", 20*time.Second, func() bool { return e.processed() == 30 })
	took := time.Since(start)
	t.Logf("the healthy worker had its 3 partitions done after %s", took.Round(100*time.Millisecond))
	if took > 4*time.Second {
		t.Error("the blocked worker kept the partitions until a timeout")
	}
	t.Logf("the blocked worker left in %s", blocked.stop())
	waitCommitted(t, 60, 20*time.Second)
	if e.processed() != 60 || len(deadLetters(t)) != 0 {
		t.Errorf("%d processed events, %d dead letters", e.processed(), len(deadLetters(t)))
	}
}

// The group waits for the session of a dead worker to end. Whoever is told to stop meanwhile must not wait for it.
func TestStopWhileTheGroupWaitsForADeadWorker(t *testing.T) {
	e := newEnv(t)
	e.ready("worker").kill()
	p := e.start("worker")
	waitFor(t, "healthz", 5*time.Second, func() bool { return p.status("/healthz") == 200 })
	time.Sleep(time.Second)
	if p.status("/readyz") == 200 {
		t.Fatal("the worker is already in the group, the test proves nothing")
	}
	t.Logf("stopped in %s", p.stop())
}

func TestTraceparentIsTheParentOfTheConsumerSpan(t *testing.T) {
	e := newEnv(t)
	e.ready("worker")
	ev := pinged(e.newID(), 1).with("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	publish(t, ev, pinged(e.newID(), 1), pinged(e.newID(), 1).with("traceparent", "00-nonsense"))
	waitFor(t, "3 spans", 10*time.Second, func() bool { return len(e.otlp.named(processSpan)) == 3 })
	roots := 0
	for _, s := range e.otlp.named(processSpan) {
		if s.Kind != tracepb.Span_SPAN_KIND_CONSUMER {
			t.Errorf("kind %s", s.Kind)
		}
		if len(s.ParentSpanId) == 0 {
			roots++
			continue
		}
		if hex.EncodeToString(s.TraceId) != "0af7651916cd43dd8448eb211c80319c" || hex.EncodeToString(s.ParentSpanId) != "b7ad6b7169203331" {
			t.Errorf("trace %x, parent %x", s.TraceId, s.ParentSpanId)
		}
		for key, want := range map[string]string{
			"messaging.system": "kafka", "messaging.operation.name": "process", "messaging.operation.type": "process",
			"messaging.destination.name": topic, "messaging.consumer.group.name": group, "messaging.kafka.offset": "0",
			"messaging.destination.partition.id": strconv.Itoa(int(partitionOf(ev.key))),
			"ecm.event_id":                       ev.headers["event_id"], "ecm.event_type": "pricing.dev.pinged",
		} {
			if got := attribute(s, key); got != want {
				t.Errorf("%s = %q, want %q", key, got, want)
			}
		}
	}
	if roots != 2 {
		t.Errorf("%d spans without a parent, want 2", roots)
	}
}

// Everything at once: two workers that are killed or stopped, cuts of PostgreSQL and Kafka, repeated messages.
func TestRandomFaults(t *testing.T) {
	e := newEnv(t)
	workers := []*process{e.ready("worker"), e.start("worker")}
	ids := e.newIDs(60)
	const versions = 400
	wait := e.sequence(ids, versions, 100*time.Millisecond) // about 40 seconds
	faults := map[string]int{}
	for end := time.Now().Add(40 * time.Second); time.Now().Before(end); time.Sleep(time.Duration(200+e.rng.Intn(1500)) * time.Millisecond) {
		switch i := e.rng.Intn(2); e.rng.Intn(5) {
		case 0:
			faults["kill"]++
			workers[i].kill()
			workers[i] = e.start("worker")
		case 1:
			faults["stop"]++
			workers[i].stop()
			workers[i] = e.start("worker")
		case 2:
			faults["PostgreSQL down"]++
			e.pg.set(down)
			time.Sleep(time.Duration(e.rng.Intn(1500)) * time.Millisecond)
			e.pg.set(open)
		case 3:
			faults["Kafka down"]++
			kafkaLink.set(down)
			time.Sleep(time.Duration(e.rng.Intn(1500)) * time.Millisecond)
			kafkaLink.set(open)
		case 4:
			faults["offset commits lost"]++
			kafkaLink.set(noCommit)
			time.Sleep(time.Duration(e.rng.Intn(1500)) * time.Millisecond)
			kafkaLink.set(down) // and the connections with the unanswered requests
			kafkaLink.set(open)
		}
	}
	total := wait()
	waitCommitted(t, total, 90*time.Second)
	e.inOrder(ids, versions)
	if n := len(deadLetters(t)); n != 0 {
		t.Errorf("%d dead letters", n)
	}
	t.Logf("%d messages, %d events, faults %v", total, versions*len(ids), faults)
}

// records returns n events with size extra bytes, spread over the partitions of all topics.
func (e *env) records(n int, partitions int32, size int) (records []*kgo.Record) {
	for i := range n {
		ev := pinged(e.newID(), 1)
		ev.payload = strings.Replace(ev.payload, canary, strings.Repeat("x", size), 1)
		r := &kgo.Record{Topic: topics[i%len(topics)], Partition: int32(i/len(topics)) % partitions, Key: []byte(ev.key), Value: []byte(ev.payload)}
		for k, v := range ev.headers {
			r.Headers = append(r.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
		records = append(records, r)
	}
	return records
}

// The container has 192 MB.
const memoryLimit = 130

// What a worker holds while it cannot work must fit its container, also with the topics that ECM-9 adds. To the worker
// one topic with 30 partitions is the same as 5 topics with 6.
func TestMemoryOfABlockedWorker(t *testing.T) {
	e := newEnv(t)
	withoutRaceDetector(t)
	_, err := admin.DeleteTopics(t.Context(), topic)
	check(t, err)
	createTopic(t, topic, 30)
	// The relay does not compress. A publisher that does must not break the limit: a small fetch then has large messages.
	compressing, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("TEST_KAFKA_ADMIN")), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()))
	check(t, err)
	defer compressing.Close()
	check(t, compressing.ProduceSync(t.Context(), e.records(300, 30, 900_000)...).FirstErr())
	e.pg.set(down)
	p := e.start("worker", "GOMEMLIMIT", "100MiB")
	waitFor(t, "all partitions to have work", 20*time.Second, func() bool { return e.otlp.metric("ecm.consumer.lag") == 300 })
	time.Sleep(3 * time.Second) // what would come on top comes now
	if peak := p.peakMemory(); peak > memoryLimit {
		t.Errorf("peak %d MB, want at most %d", peak, memoryLimit)
	} else {
		t.Logf("peak %d MB", peak)
	}
	e.pg.set(open)
	waitCommitted(t, 300, 60*time.Second)
}

// Small events that wait must not keep the large ones in memory that came with them and are done.
func TestMemoryWhileOnePartitionWaits(t *testing.T) {
	e := newEnv(t)
	withoutRaceDetector(t)
	p := e.ready("worker", "GOMEMLIMIT", "100MiB")
	waiting := e.idIn(0)
	publish(t, pinged(waiting, 1))
	waitCommitted(t, 1, 10*time.Second)
	tx, err := e.db.Begin(t.Context())
	check(t, err)
	defer tx.Rollback(t.Context())
	_, err = tx.Exec(t.Context(), "SELECT FROM dev_ping WHERE id = $1 FOR UPDATE", waiting)
	check(t, err)
	const rounds = 200
	for v := range rounds {
		batch := []event{pinged(waiting, v+2)}
		for i := int32(1); i <= 4; i++ {
			large := pinged(e.idIn(i), 1)
			large.payload = strings.Replace(large.payload, canary, strings.Repeat("x", 200_000), 1)
			batch = append(batch, large)
		}
		publish(t, batch...)
	}
	waitFor(t, "the other partitions", 30*time.Second, func() bool { return e.processed() == 1+4*rounds })
	if peak := p.peakMemory(); peak > memoryLimit {
		t.Errorf("peak %d MB, want at most %d", peak, memoryLimit)
	} else {
		t.Logf("peak %d MB", peak)
	}
	check(t, tx.Rollback(t.Context()))
	waitCommitted(t, 1+5*rounds, 30*time.Second)
}

// TestBench measures, it checks nothing: docker exec -e SEARCH_BENCH=1 ... go test -run TestBench -v .
func TestBench(t *testing.T) {
	if os.Getenv("SEARCH_BENCH") == "" {
		t.Skip("SEARCH_BENCH is not set")
	}
	withoutRaceDetector(t)
	for _, c := range []struct {
		name       string
		n          int
		partitions int32
		size       int
		blocked    bool
	}{
		{"one partition", 30_000, 1, 0, false},
		{"all partitions", 30_000, 6, 0, false},
		{"all partitions, 900 kB each", 300, 6, 900_000, false},
		{"all partitions, 900 kB each, database away for 20 s", 300, 6, 900_000, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			check(t, kafka.ProduceSync(context.Background(), e.records(c.n, c.partitions, c.size)...).FirstErr())
			if c.blocked {
				e.pg.set(down)
			}
			p := e.start("worker", "GOMEMLIMIT", "100MiB")
			if c.blocked {
				time.Sleep(20 * time.Second)
				t.Logf("peak %d MB while blocked", p.peakMemory())
				e.pg.set(open)
			}
			waitFor(t, "ready", 30*time.Second, func() bool { return p.status("/readyz") == 200 })
			took := waitFor(t, "all", 10*time.Minute, func() bool { return e.processed() == c.n })
			t.Logf("%d events in %s, %.0f per second, peak %d MB", c.n, took.Round(time.Millisecond),
				float64(c.n)/took.Seconds(), p.peakMemory())
		})
	}
	t.Run("delay of single events", func(t *testing.T) {
		e := newEnv(t)
		e.exec("ALTER TABLE audit ADD at timestamptz DEFAULT clock_timestamp()")
		e.ready("worker", "GOMEMLIMIT", "100MiB")
		id := e.newID()
		sent := map[int64]time.Time{}
		for v := range int64(300) {
			sent[v+1] = time.Now()
			publish(t, pinged(id, int(v+1)))
			time.Sleep(20 * time.Millisecond)
		}
		waitFor(t, "all", 30*time.Second, func() bool { return e.processed() == 300 })
		rows, err := e.db.Query(t.Context(), "SELECT version, at FROM audit")
		check(t, err)
		var delays []time.Duration
		var version int64
		var at time.Time
		_, err = pgx.ForEachRow(rows, []any{&version, &at}, func() error {
			delays = append(delays, at.Sub(sent[version]))
			return nil
		})
		check(t, err)
		slices.Sort(delays)
		t.Logf("median %s, 99%% %s, max %s", delays[150], delays[297], delays[299])
	})
}
