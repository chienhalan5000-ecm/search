package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	colmetric "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	metricpb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// The tests drive the real binary, built with the race detector, against a real PostgreSQL and Kafka. They run one
// after the other, because the topics and the consumer group have fixed names.

const (
	seed       = 20261224 // of all generated data
	topic      = "pricing.events"
	dlq        = "search.dlq"
	group      = "search.worker"
	partitions = 6
	canary     = "canary-0901234567" // in every payload; it must never reach a log
	appPass    = "pw-app-x9f3"       // of the throwaway database role
)

var (
	searchBin string
	inboxDir  string // the module inbox, in the version of go.mod
	kafkaLink = &proxy{framed: true}
	kafka     *kgo.Client // admin
	admin     *kadm.Client
	envNo     int
	processNo int
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "search")
	must(err)
	searchBin = filepath.Join(dir, "search")
	if out, err := exec.Command("go", "build", "-race", "-o", searchBin, ".").CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build: %s\n", out)
		os.Exit(1)
	}
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/chienhalan5000-ecm/inbox").Output()
	must(err)
	inboxDir = strings.TrimSpace(string(out))
	must(kafkaLink.listen(":9094", os.Getenv("TEST_KAFKA_PROXIED")))
	kafka, err = kgo.NewClient(kgo.SeedBrokers(os.Getenv("TEST_KAFKA_ADMIN")), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchCompression(kgo.NoCompression()), // like the relay
		kgo.MetadataMinAge(50*time.Millisecond))           // or a new topic can take 5 seconds to be seen
	must(err)
	admin = kadm.NewClient(kafka)
	must(createRoles())
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func waitFor(t testing.TB, what string, limit time.Duration, cond func() bool) time.Duration {
	t.Helper()
	start := time.Now()
	for !cond() {
		if time.Since(start) > limit {
			t.Fatalf("timeout after %s: %s", limit, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return time.Since(start)
}

// ---- database ----

func dsn(user, password, host, db string) string {
	return (&url.URL{Scheme: "postgres", User: url.UserPassword(user, password), Host: host, Path: db,
		RawQuery: "sslmode=disable"}).String()
}

func adminDSN(db string) string {
	return dsn("postgres", os.Getenv("TEST_PG_PASSWORD"), os.Getenv("TEST_PG_HOST")+":5432", db)
}

func createRoles() error {
	ctx := context.Background()
	c, err := pgx.Connect(ctx, adminDSN("postgres"))
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	_, err = c.Exec(ctx, `DO $$ BEGIN
		IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'search_app') THEN
			CREATE ROLE search_app LOGIN PASSWORD '`+appPass+`';
			CREATE ROLE search_migrate LOGIN PASSWORD '`+appPass+`';
		END IF;
		ALTER ROLE search_app SET statement_timeout = '5s';
	END $$`)
	return err
}

// env is everything one test needs: a migrated database set up like the platform does it, empty topics, a collector.
type env struct {
	t    testing.TB
	name string
	db   *pgxpool.Pool // superuser, for checks and faults
	pg   *proxy        // between the service and PostgreSQL
	otlp *collector
	rng  *rand.Rand
}

func newEnv(t testing.TB) *env {
	t.Helper()
	ctx := t.Context()
	envNo++
	e := &env{t: t, name: fmt.Sprintf("search_%d_%d", os.Getpid(), envNo), pg: &proxy{},
		rng: rand.New(rand.NewSource(seed)), otlp: newCollector(t)}
	root, err := pgx.Connect(ctx, adminDSN("postgres"))
	check(t, err)
	defer root.Close(ctx)
	for _, sql := range []string{
		"CREATE DATABASE DB OWNER search_migrate", "REVOKE ALL ON DATABASE DB FROM PUBLIC",
		"GRANT CONNECT ON DATABASE DB TO search_app",
	} {
		_, err := root.Exec(ctx, strings.ReplaceAll(sql, "DB", e.name))
		check(t, err)
	}
	e.db, err = pgxpool.New(ctx, adminDSN(e.name))
	check(t, err)
	t.Cleanup(func() {
		e.db.Close()
		root, err := pgx.Connect(context.Background(), adminDSN("postgres"))
		check(t, err)
		defer root.Close(context.Background())
		_, err = root.Exec(context.Background(), "DROP DATABASE "+e.name+" WITH (FORCE)")
		check(t, err)
	})
	e.exec(`REVOKE ALL ON SCHEMA public FROM PUBLIC; GRANT USAGE ON SCHEMA public TO search_app;
		ALTER DEFAULT PRIVILEGES FOR ROLE search_migrate IN SCHEMA public
			GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO search_app`)
	e.migrate("sh", filepath.Join(inboxDir, "migrate.sh")) // first, like the image
	e.dbmate("--migration-lock", "migrate", "--strict")
	// Every accepted write of dev_ping, in order.
	e.exec(`CREATE TABLE audit (seq bigserial, id uuid, version bigint);
		CREATE FUNCTION audit() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS
			$$ BEGIN INSERT INTO public.audit (id, version) VALUES (NEW.id, NEW.version); RETURN NEW; END $$;
		CREATE TRIGGER audit AFTER INSERT OR UPDATE ON dev_ping FOR EACH ROW EXECUTE FUNCTION audit()`)
	check(t, e.pg.listen("127.0.0.1:0", os.Getenv("TEST_PG_HOST")+":5432"))
	t.Cleanup(func() { e.pg.set(down) })
	kafkaLink.set(open)
	resetKafka(t)
	return e
}

func (e *env) dbmate(args ...string) string {
	e.t.Helper()
	return e.migrate("dbmate", append([]string{"--no-dump-schema"}, args...)...)
}

// migrate runs a command as search_migrate.
func (e *env) migrate(name string, args ...string) string {
	e.t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "DATABASE_URL=" + dsn("search_migrate", appPass, os.Getenv("TEST_PG_HOST")+":5432", e.name)}
	out, err := cmd.CombinedOutput()
	if err != nil {
		e.t.Fatalf("%s %v: %v\n%s", name, args, err, out)
	}
	return string(out)
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	_, err := e.db.Exec(context.Background(), sql, args...)
	check(e.t, err)
}

func (e *env) count(sql string, args ...any) (n int) {
	e.t.Helper()
	check(e.t, e.db.QueryRow(context.Background(), sql, args...).Scan(&n))
	return n
}

// version is what the service stored for id, 0 when there is nothing.
func (e *env) version(id uuid.UUID) int {
	e.t.Helper()
	return e.count("SELECT coalesce((SELECT version FROM dev_ping WHERE id = $1), 0)", id)
}

func (e *env) processed() int {
	e.t.Helper()
	return e.count("SELECT count(*) FROM processed_event")
}

// ---- Kafka ----

// resetKafka gives the test empty topics and a group without members or offsets.
func resetKafka(t testing.TB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// A killed worker stays a member until its session ends. Do not wait for that.
	var described kadm.DescribedGroups
	waitFor(t, "the group coordinator", 20*time.Second, func() (ok bool) { // the first use of a new Kafka creates it
		var err error
		described, err = admin.DescribeGroups(ctx, group)
		return err == nil
	})
	if members := described[group].Members; len(members) > 0 {
		req := kmsg.NewPtrLeaveGroupRequest()
		req.Group = group
		for _, m := range members {
			member := kmsg.NewLeaveGroupRequestMember()
			member.MemberID = m.MemberID
			req.Members = append(req.Members, member)
		}
		_, err := req.RequestWith(ctx, kafka)
		check(t, err)
	}
	all := append([]string{dlq}, topics...)
	deleted, err := admin.DeleteTopics(ctx, all...)
	check(t, err)
	for _, d := range deleted {
		if d.Err != nil && !errors.Is(d.Err, kerr.UnknownTopicOrPartition) {
			t.Fatal(d.Err)
		}
	}
	if _, err := admin.DeleteGroup(ctx, group); err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		t.Fatal(err)
	}
	for _, name := range topics {
		createTopic(t, name, partitions)
	}
	createTopic(t, dlq, 1)
	kafka.PurgeTopicsFromClient(all...) // it remembers the ids of the deleted ones
}

func createTopic(t testing.TB, name string, n int32) {
	t.Helper()
	waitFor(t, "create "+name, 20*time.Second, func() bool { // a topic of that name may still be going away
		r, err := admin.CreateTopic(context.Background(), n, 1, nil, name)
		return err == nil && r.Err == nil
	})
	waitFor(t, name+" to have a leader", 20*time.Second, func() bool {
		offsets, err := admin.ListEndOffsets(context.Background(), name)
		return err == nil && offsets.Error() == nil && len(offsets[name]) == int(n)
	})
}

// event is a message as the relay writes it. A nil header value leaves the header out.
type event struct {
	key     string
	payload string
	headers map[string]string
}

func pinged(id uuid.UUID, version int) event {
	return event{key: id.String(), payload: fmt.Sprintf(`{"id":%q,"version":%d,"note":%q}`, id, version, canary),
		headers: map[string]string{"event_id": uuid.New().String(), "type": "pricing.dev.pinged", "version": strconv.Itoa(version)}}
}

func (ev event) with(header, value string) event {
	headers := map[string]string{header: value}
	for k, v := range ev.headers {
		if k != header {
			headers[k] = v
		}
	}
	ev.headers = headers
	return ev
}

func (ev event) without(header string) event {
	ev = ev.with(header, "")
	delete(ev.headers, header)
	return ev
}

func partitionOf(key string) int32 { return int32(crc32.ChecksumIEEE([]byte(key)) % partitions) }

func publish(t testing.TB, events ...event) {
	t.Helper()
	records := make([]*kgo.Record, len(events))
	for i, ev := range events {
		records[i] = &kgo.Record{Topic: topic, Partition: partitionOf(ev.key), Key: []byte(ev.key), Value: []byte(ev.payload)}
		for k, v := range ev.headers {
			records[i].Headers = append(records[i].Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
	}
	check(t, kafka.ProduceSync(context.Background(), records...).FirstErr())
}

func (e *env) newID() uuid.UUID {
	var id uuid.UUID
	e.rng.Read(id[:])
	return id
}

// idIn returns an id whose events go to the partition.
func (e *env) idIn(partition int32) uuid.UUID {
	for {
		if id := e.newID(); partitionOf(id.String()) == partition {
			return id
		}
	}
}

// committed is the sum of the offsets the group has committed, which is the number of messages it has finished.
func committed(t testing.TB) (n int64) {
	t.Helper()
	offsets, err := admin.FetchOffsets(context.Background(), group)
	if errors.Is(err, kerr.GroupIDNotFound) {
		return 0
	}
	check(t, err)
	offsets.Each(func(o kadm.OffsetResponse) {
		if o.At > 0 {
			n += o.At
		}
	})
	return n
}

func waitCommitted(t testing.TB, n int, limit time.Duration) time.Duration {
	t.Helper()
	return waitFor(t, fmt.Sprintf("%d messages finished", n), limit, func() bool { return committed(t) == int64(n) })
}

// deadLetters returns everything in the dead-letter topic.
func deadLetters(t testing.TB) (records []*kgo.Record) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ends, err := admin.ListEndOffsets(ctx, dlq)
	check(t, err)
	end, _ := ends.Lookup(dlq, 0)
	if end.Offset == 0 {
		return nil
	}
	c, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("TEST_KAFKA_ADMIN")), kgo.ConsumeTopics(dlq),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()))
	check(t, err)
	defer c.Close()
	for int64(len(records)) < end.Offset {
		fetches := c.PollFetches(ctx)
		check(t, fetches.Err())
		records = append(records, fetches.Records()...)
	}
	return records
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// ---- the service process ----

type process struct {
	t    testing.TB
	cmd  *exec.Cmd
	addr string
	done chan struct{}
	mu   sync.Mutex
	log  bytes.Buffer
}

// settings returns the environment of a correct configuration.
func (e *env) settings() map[string]string {
	dir := e.t.TempDir()
	check(e.t, os.WriteFile(filepath.Join(dir, "dsn"), []byte(dsn("search_app", appPass, e.pg.addr, e.name)+"\n"), 0o600))
	check(e.t, os.WriteFile(filepath.Join(dir, "kafka"), []byte(os.Getenv("TEST_KAFKA_PASSWORD")+"\n"), 0o600))
	return map[string]string{
		"APP_ENV":                     "dev",
		"DATABASE_URL_FILE":           filepath.Join(dir, "dsn"),
		"KAFKA_BROKERS":               "search-test-go:9094",
		"KAFKA_USERNAME":              "search",
		"KAFKA_PASSWORD_FILE":         filepath.Join(dir, "kafka"),
		"OTEL_SERVICE_NAME":           "search-test",
		"OTEL_EXPORTER_OTLP_ENDPOINT": e.otlp.URL,
		"OTEL_BSP_SCHEDULE_DELAY":     "50",
		"OTEL_METRIC_EXPORT_INTERVAL": "100",
		"GORACE":                      "halt_on_error=1 exitcode=66 atexit_sleep_ms=0",
	}
}

// start runs `search <command>`. Settings are pairs of name and value on top of settings().
func (e *env) start(command string, overrides ...string) *process {
	e.t.Helper()
	settings := e.settings()
	for i := 0; i < len(overrides); i += 2 {
		settings[overrides[i]] = overrides[i+1]
	}
	processNo++
	p := &process{t: e.t, addr: fmt.Sprintf("127.0.0.1:%d", 18000+processNo), done: make(chan struct{})}
	p.cmd = exec.Command(searchBin, command)
	if settings["OTEL_SERVICE_NAME"] != "" {
		settings["OTEL_SERVICE_NAME"] += strconv.Itoa(processNo) // the collector tells the processes apart by it
	}
	p.cmd.Env = []string{"HTTP_ADDR=" + p.addr}
	for k, v := range settings {
		p.cmd.Env = append(p.cmd.Env, k+"="+v)
	}
	pipe, err := p.cmd.StdoutPipe()
	check(e.t, err)
	p.cmd.Stderr = p.cmd.Stdout
	check(e.t, p.cmd.Start())
	go func() {
		lines := bufio.NewReader(pipe)
		for {
			line, err := lines.ReadString('\n')
			p.mu.Lock()
			p.log.WriteString(line)
			p.mu.Unlock()
			if err != nil {
				break
			}
		}
		p.cmd.Wait()
		close(p.done)
	}()
	e.t.Cleanup(func() {
		p.kill()
		log := p.logs()
		for _, secret := range []string{canary, os.Getenv("TEST_KAFKA_PASSWORD"), appPass} {
			if strings.Contains(log, secret) {
				e.t.Errorf("the log contains %q", secret)
			}
		}
		if strings.Contains(log, "DATA RACE") {
			e.t.Errorf("race detected")
		}
		for line := range strings.Lines(log) {
			if !json.Valid([]byte(line)) {
				e.t.Errorf("log line is not JSON: %s", line)
				break
			}
		}
		if e.t.Failed() {
			if len(log) > 8000 {
				log = log[:4000] + "\n...\n" + log[len(log)-4000:]
			}
			e.t.Logf("search %s %s log:\n%s", command, p.addr, log)
		}
	})
	return p
}

// ready starts the command and waits for /readyz.
func (e *env) ready(command string, overrides ...string) *process {
	e.t.Helper()
	p := e.start(command, overrides...)
	waitFor(e.t, command+" to be ready", 30*time.Second, func() bool { return p.status("/readyz") == 200 })
	return p
}

// withoutRaceDetector makes the test start the program as it is in the image. The race detector needs many times the memory.
func withoutRaceDetector(t testing.TB) {
	t.Helper()
	race := searchBin
	t.Cleanup(func() { searchBin = race })
	searchBin = filepath.Join(t.TempDir(), "search")
	if out, err := exec.Command("go", "build", "-o", searchBin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %s", out)
	}
}

// peakMemory is the largest resident set so far, in MB.
func (p *process) peakMemory() int {
	p.t.Helper()
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", p.cmd.Process.Pid))
	check(p.t, err)
	_, peak, _ := strings.Cut(string(status), "VmHWM:")
	kB, err := strconv.Atoi(strings.Fields(peak)[0])
	check(p.t, err)
	return kB / 1000
}

func (p *process) logs() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.log.String()
}

// kill is SIGKILL: no cleanup code runs.
func (p *process) kill() {
	p.cmd.Process.Kill()
	<-p.done
}

// stop is a normal shutdown and must succeed within the 10 seconds that Docker gives.
func (p *process) stop() time.Duration {
	p.t.Helper()
	start := time.Now()
	p.cmd.Process.Signal(syscall.SIGTERM)
	if code := p.exit(10 * time.Second); code != 0 {
		p.t.Fatalf("exit code %d", code)
	}
	return time.Since(start)
}

func (p *process) exit(limit time.Duration) int {
	p.t.Helper()
	select {
	case <-p.done:
	case <-time.After(limit):
		p.t.Fatalf("still running after %s", limit)
	}
	return p.cmd.ProcessState.ExitCode()
}

// status returns 0 when nothing answers.
func (p *process) status(path string) int {
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + p.addr + path)
	if err != nil {
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

func (p *process) request(method, path string, headers ...string) (*http.Response, string) {
	p.t.Helper()
	req, err := http.NewRequest(method, "http://"+p.addr+path, nil)
	check(p.t, err)
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	check(p.t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	check(p.t, err)
	return resp, string(body)
}

// ---- a collector that keeps what it receives ----

type collector struct {
	*httptest.Server
	mu      sync.Mutex
	spans   []*tracepb.Span
	metrics map[string]map[string]float64 // name -> process -> latest value, summed over attributes
}

func newCollector(t testing.TB) *collector {
	c := &collector{metrics: map[string]map[string]float64{}}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return // the process was killed while it was sending
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		switch r.URL.Path {
		case "/v1/traces":
			var req coltrace.ExportTraceServiceRequest
			if err := proto.Unmarshal(body, &req); err != nil {
				t.Error(err)
			}
			for _, rs := range req.ResourceSpans {
				for _, ss := range rs.ScopeSpans {
					c.spans = append(c.spans, ss.Spans...)
				}
			}
		case "/v1/metrics":
			var req colmetric.ExportMetricsServiceRequest
			if err := proto.Unmarshal(body, &req); err != nil {
				t.Error(err)
			}
			for _, rm := range req.ResourceMetrics {
				process := ""
				for _, a := range rm.Resource.Attributes {
					if a.Key == "service.name" {
						process = a.Value.GetStringValue()
					}
				}
				for _, sm := range rm.ScopeMetrics {
					for _, m := range sm.Metrics {
						points := m.GetSum().GetDataPoints()
						if m.GetGauge() != nil {
							points = m.GetGauge().DataPoints
						}
						if c.metrics[m.Name] == nil {
							c.metrics[m.Name] = map[string]float64{}
						}
						c.metrics[m.Name][process] = sum(points)
					}
				}
			}
		}
	}))
	t.Cleanup(c.Close)
	return c
}

func sum(points []*metricpb.NumberDataPoint) (total float64) {
	for _, p := range points {
		total += p.GetAsDouble() + float64(p.GetAsInt())
	}
	return total
}

func (c *collector) metric(name string) (total float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, v := range c.metrics[name] {
		total += v
	}
	return total
}

func (c *collector) perProcess(name string) map[string]float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.metrics[name])
}

func (c *collector) named(name string) (spans []*tracepb.Span) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.spans {
		if s.Name == name {
			spans = append(spans, s)
		}
	}
	return spans
}

func attribute(s *tracepb.Span, key string) string {
	for _, a := range s.Attributes {
		if a.Key == key {
			if v := a.Value.GetStringValue(); v != "" {
				return v
			}
			return strconv.FormatInt(a.Value.GetIntValue(), 10)
		}
	}
	return ""
}

// ---- a TCP proxy between the service and PostgreSQL or Kafka ----

type mode int

const (
	open     mode = iota
	down          // connections are closed, new ones too
	hang          // connections stay open, nothing goes through
	noCommit      // Kafka only: requests that commit offsets are swallowed
)

type proxy struct {
	framed bool // look at Kafka requests
	addr   string

	mu     sync.Mutex
	target string
	mode   mode
	conns  map[net.Conn]bool
}

func (p *proxy) listen(addr, target string) error {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	p.addr, p.target, p.conns = l.Addr().String(), target, map[net.Conn]bool{}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	return nil
}

func (p *proxy) now() mode {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.mode
}

func (p *proxy) set(m mode) {
	p.mu.Lock()
	defer p.mu.Unlock()
	was := p.mode
	p.mode = m
	if m == down || was == hang {
		for c := range p.conns {
			c.Close()
		}
	}
}

func (p *proxy) serve(client net.Conn) {
	defer client.Close()
	if p.now() == down {
		return
	}
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer server.Close()
	p.mu.Lock()
	p.conns[client], p.conns[server] = true, true
	p.mu.Unlock()
	go func() {
		defer server.Close()
		defer client.Close()
		if p.framed {
			p.copyRequests(server, client)
		} else {
			p.copy(server, client)
		}
	}()
	p.copy(client, server)
	p.mu.Lock()
	delete(p.conns, client)
	delete(p.conns, server)
	p.mu.Unlock()
}

func (p *proxy) copy(dst, src net.Conn) {
	buf := make([]byte, 64<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 && p.now() != hang {
			dst.Write(buf[:n])
		}
		if err != nil {
			return
		}
	}
}

func (p *proxy) copyRequests(dst, src net.Conn) {
	in := bufio.NewReader(src)
	for {
		size := make([]byte, 4)
		if _, err := io.ReadFull(in, size); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(size))
		if _, err := io.ReadFull(in, body); err != nil {
			return
		}
		m, key := p.now(), kmsg.Key(binary.BigEndian.Uint16(body))
		if m == hang || m == noCommit && key == kmsg.OffsetCommit {
			continue
		}
		dst.Write(append(size, body...))
	}
}
