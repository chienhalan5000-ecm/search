package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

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
	e.ready("worker")
	payload := func(ev event, s string) event { ev.payload = s; return ev }
	broken := map[string]struct {
		event  event
		reason string
	}{
		"not JSON":         {payload(pinged(e.idIn(0), 1), canary+"{"), "not valid JSON"},
		"wrong field type": {payload(pinged(e.idIn(1), 1), `{"id":"`+e.newID().String()+`","version":"`+canary+`"}`), "version"},
		"wrong id":         {payload(pinged(e.idIn(2), 1), `{"id":"`+canary+`","version":1}`), "payload"},
		"no id":            {payload(pinged(e.idIn(3), 1), `{"version":1}`), "id"},
		"no version":       {payload(pinged(e.idIn(4), 1), `{"id":"`+e.newID().String()+`"}`), "version"},
		"no event_id":      {pinged(e.idIn(5), 1).without("event_id"), "event_id"},
		"wrong event_id":   {pinged(e.idIn(0), 1).with("event_id", canary), "event_id"},
		"no type":          {pinged(e.idIn(1), 1).without("type"), "type"},
		"row refused":      {pinged(e.idIn(2), 666), "not_666"},
	}
	n := 0
	for name, b := range broken {
		b.event = b.event.with("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01").with("test", name)
		id := uuid.MustParse(b.event.key)
		publish(t, b.event, pinged(id, 5)) // the event behind it must still arrive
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
	// An operator must be able to send a repaired message again under the same event_id.
	if got := e.processed(); got != len(broken) {
		t.Errorf("%d processed events, want only the %d good ones", got, len(broken))
	}
	waitFor(t, "counted dead letters", 5*time.Second, func() bool {
		return e.otlp.metric("ecm.consumer.dead_lettered") == float64(len(broken))
	})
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
	e.ready("worker")
	bad := pinged(e.idIn(0), 1)
	bad.payload = "{"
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

// TestBenchConsume measures, it checks nothing: docker exec -e SEARCH_BENCH=1 ... go test -run TestBenchConsume -v .
func TestBenchConsume(t *testing.T) {
	if os.Getenv("SEARCH_BENCH") == "" {
		t.Skip("SEARCH_BENCH is not set")
	}
	for _, c := range []struct {
		name       string
		n          int
		partitions int32
		size       int
	}{
		{"one partition", 30_000, 1, 0},
		{"six partitions", 30_000, 6, 0},
		{"six partitions, 900 kB each", 300, 6, 900_000},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			var records []*kgo.Record
			for i := range c.n {
				ev := pinged(e.newID(), 1)
				ev.payload = strings.Replace(ev.payload, canary, strings.Repeat("x", c.size), 1)
				r := &kgo.Record{Topic: topic, Partition: int32(i) % c.partitions, Key: []byte(ev.key), Value: []byte(ev.payload)}
				for k, v := range ev.headers {
					r.Headers = append(r.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
				}
				records = append(records, r)
			}
			check(t, kafka.ProduceSync(context.Background(), records...).FirstErr())
			p := e.ready("worker", "GOMEMLIMIT", "100MiB")
			took := waitFor(t, "all", 10*time.Minute, func() bool { return e.processed() == c.n })
			status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", p.cmd.Process.Pid))
			check(t, err)
			_, peak, _ := strings.Cut(string(status), "VmHWM:")
			peak, _, _ = strings.Cut(peak, "\n")
			t.Logf("%d events in %s, %.0f per second, peak RSS %s", c.n, took.Round(time.Millisecond),
				float64(c.n)/took.Seconds(), strings.TrimSpace(peak))
		})
	}
}
