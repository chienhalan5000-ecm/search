package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

func TestHealthAndReadiness(t *testing.T) {
	for _, command := range []string{"api", "worker"} {
		t.Run(command, func(t *testing.T) {
			e := newEnv(t)
			p := e.ready(command)
			for _, path := range []string{"/healthz", "/readyz"} {
				resp, body := p.request("GET", path)
				if resp.StatusCode != 200 || body != `{"status":"ok"}` || resp.Header.Get("Content-Type") != "application/json" {
					t.Errorf("%s: %d %v %s", path, resp.StatusCode, resp.Header, body)
				}
			}
			healthcheck := exec.Command(searchBin, "healthcheck")
			healthcheck.Env = []string{"HTTP_ADDR=" + p.addr}
			check(t, healthcheck.Run())

			for name, broken := range map[string]mode{"connections refused": down, "no answer": hang} {
				e.pg.set(broken)
				start := time.Now()
				if got := p.status("/readyz"); got != 503 {
					t.Errorf("%s: readyz = %d, want 503", name, got)
				}
				if took := time.Since(start); took > 3*time.Second {
					t.Errorf("%s: readyz took %s", name, took)
				}
				if got := p.status("/healthz"); got != 200 {
					t.Errorf("%s: healthz = %d, want 200: a restart does not repair the database", name, got)
				}
				e.pg.set(open)
				t.Logf("%s: ready again after %s", name, waitFor(t, "ready again", 10*time.Second, func() bool { return p.status("/readyz") == 200 }))
			}
			t.Logf("stopped in %s", p.stop())
			if healthcheck := exec.Command(searchBin, "healthcheck"); healthcheck.Run() == nil {
				t.Error("healthcheck succeeds without a server")
			}
		})
	}
}

func TestStartsWithoutDatabase(t *testing.T) {
	e := newEnv(t)
	e.pg.set(down)
	p := e.start("api")
	waitFor(t, "healthz", 5*time.Second, func() bool { return p.status("/healthz") == 200 })
	if got := p.status("/readyz"); got != 503 {
		t.Errorf("readyz = %d, want 503", got)
	}
	e.pg.set(open)
	waitFor(t, "ready", 10*time.Second, func() bool { return p.status("/readyz") == 200 })
}

func TestBadSettingStopsTheProcess(t *testing.T) {
	e := newEnv(t)
	secret := filepath.Join(t.TempDir(), "secret")
	check(t, os.WriteFile(secret, []byte("postgres://search_app:hunter2-secret@host:notaport/db"), 0o600))
	empty := filepath.Join(t.TempDir(), "empty")
	check(t, os.WriteFile(empty, []byte("\n"), 0o600))
	for _, c := range []struct{ command, name, value string }{
		{"api", "APP_ENV", ""},
		{"api", "APP_ENV", "staging"},
		{"api", "DATABASE_URL_FILE", ""},
		{"api", "DATABASE_URL_FILE", "/does/not/exist"},
		{"api", "DATABASE_URL_FILE", secret},
		{"api", "DATABASE_URL_FILE", empty},
		{"api", "OTEL_SERVICE_NAME", ""},
		{"api", "OTEL_EXPORTER_OTLP_ENDPOINT", ""},
		{"api", "OTEL_EXPORTER_OTLP_ENDPOINT", "otel-collector:4318"},
		{"worker", "KAFKA_BROKERS", ""},
		{"worker", "KAFKA_BROKERS", "kafka"},
		{"worker", "KAFKA_USERNAME", ""},
		{"worker", "KAFKA_PASSWORD_FILE", ""},
		{"worker", "KAFKA_PASSWORD_FILE", empty},
	} {
		p := e.start(c.command, c.name, c.value)
		if code := p.exit(5 * time.Second); code != 1 {
			t.Errorf("%s=%q: exit code %d, want 1", c.name, c.value, code)
		}
		if log := p.logs(); !strings.Contains(log, c.name) || strings.Contains(log, "hunter2") {
			t.Errorf("%s=%q: the message must name the setting and hide the secret: %s", c.name, c.value, log)
		}
	}
	// The API does not use Kafka, so it must not ask for it.
	e.ready("api", "KAFKA_BROKERS", "", "KAFKA_USERNAME", "", "KAFKA_PASSWORD_FILE", "")
}

type problem struct {
	Title   string `json:"title"`
	Status  int    `json:"status"`
	Detail  string `json:"detail"`
	TraceID string `json:"trace_id"`
}

func TestErrorsAreProblemsWithoutInternals(t *testing.T) {
	e := newEnv(t)
	p := e.ready("api")
	id := e.newID().String()
	problemOf := func(want int, method, path string) (problem, *http.Response) {
		t.Helper()
		resp, body := p.request(method, path)
		var got problem
		if err := json.Unmarshal([]byte(body), &got); err != nil {
			t.Fatalf("%s %s: %d %s", method, path, resp.StatusCode, body)
		}
		if resp.StatusCode != want || got.Status != want || got.Title == "" || len(got.TraceID) != 32 {
			t.Errorf("%s %s: %d %s", method, path, resp.StatusCode, body)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
			t.Errorf("%s %s: content type %q", method, path, ct)
		}
		for _, internal := range []string{"dev_ping", "SQLSTATE", "goroutine", ".go:", "search_app"} {
			if strings.Contains(body, internal) {
				t.Errorf("%s %s: the body contains %q: %s", method, path, internal, body)
			}
		}
		return got, resp
	}
	problemOf(404, "GET", "/nothing")
	problemOf(404, "GET", "/dev/ping/"+id)
	problemOf(422, "GET", "/dev/ping/42")
	problemOf(400, "GET", "/dev/ping/"+id+"?colour=%zz")
	if _, resp := problemOf(405, "POST", "/healthz"); resp.Header.Get("Allow") != "GET, HEAD" {
		t.Errorf("Allow = %q", resp.Header.Get("Allow"))
	}
	if got, _ := problemOf(422, "GET", "/dev/ping/"+id+"?colour=red"); !strings.Contains(got.Detail, "colour") {
		t.Errorf("detail does not name the unknown field: %q", got.Detail)
	}

	e.exec("ALTER TABLE dev_ping RENAME TO gone")
	got, _ := problemOf(500, "GET", "/dev/ping/"+id)
	waitFor(t, "the log to have the cause and the trace id "+got.TraceID, 5*time.Second, func() bool {
		log := p.logs() // copied by a goroutine, so the line can come after the answer
		return strings.Contains(log, got.TraceID) && strings.Contains(log, "42P01")
	})
	e.pg.set(down)
	problemOf(503, "GET", "/dev/ping/"+id)
}

// A client that hangs up is not a failure of the service.
func TestClientThatHangsUpIsNotLoggedAsAnError(t *testing.T) {
	e := newEnv(t)
	p := e.ready("api")
	tx, err := e.db.Begin(t.Context())
	check(t, err)
	defer tx.Rollback(t.Context())
	_, err = tx.Exec(t.Context(), "LOCK TABLE dev_ping")
	check(t, err)
	ctx, hangUp := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, "GET", "http://"+p.addr+"/dev/ping/"+e.newID().String(), nil)
	check(t, err)
	time.AfterFunc(time.Second, hangUp)
	if _, err := http.DefaultClient.Do(req); err == nil {
		t.Fatal("the request got an answer, the test proves nothing")
	}
	waitFor(t, "the span", 5*time.Second, func() bool { return len(e.otlp.named("GET /dev/ping/{id}")) == 1 })
	if span := e.otlp.named("GET /dev/ping/{id}")[0]; span.Status.GetCode() != tracepb.Status_STATUS_CODE_UNSET || attribute(span, "http.response.status_code") != "" {
		t.Errorf("span: %v %v", span.Status, span.Attributes)
	}
	if log := p.logs(); strings.Contains(log, `"level":"ERROR"`) {
		t.Errorf("the log has an error:\n%s", log)
	}
}

func TestReadPing(t *testing.T) {
	e := newEnv(t)
	id := e.newID()
	e.exec("INSERT INTO dev_ping VALUES ($1, 7)", id)
	p := e.ready("api")
	resp, body := p.request("GET", "/dev/ping/"+id.String(), "traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	if want := `{"id":"` + id.String() + `","version":7}`; resp.StatusCode != 200 || strings.TrimSpace(body) != want {
		t.Errorf("%d %s, want %s", resp.StatusCode, body, want)
	}
	// The span has the route, not the id, and continues the trace of the caller.
	waitFor(t, "the span", 5*time.Second, func() bool { return len(e.otlp.named("GET /dev/ping/{id}")) == 1 })
	span := e.otlp.named("GET /dev/ping/{id}")[0]
	if hex.EncodeToString(span.TraceId) != "0af7651916cd43dd8448eb211c80319c" || hex.EncodeToString(span.ParentSpanId) != "b7ad6b7169203331" {
		t.Errorf("trace %x, parent %x", span.TraceId, span.ParentSpanId)
	}
	if attribute(span, "http.route") != "/dev/ping/{id}" || attribute(span, "http.response.status_code") != "200" {
		t.Errorf("attributes: %v", span.Attributes)
	}
}

func TestDevRoutesAreOffInProduction(t *testing.T) {
	e := newEnv(t)
	id := e.newID()
	e.exec("INSERT INTO dev_ping VALUES ($1, 7)", id)
	if got := e.ready("api", "APP_ENV", "production").status("/dev/ping/" + id.String()); got != 404 {
		t.Errorf("status %d, want 404", got)
	}
}

func TestStopFinishesTheRunningRequest(t *testing.T) {
	e := newEnv(t)
	id := e.newID()
	e.exec("INSERT INTO dev_ping VALUES ($1, 7)", id)
	p := e.ready("api", "OTEL_EXPORTER_OTLP_ENDPOINT", "http://192.0.2.1:4318") // nothing is there, packets are lost
	tx, err := e.db.Begin(t.Context())
	check(t, err)
	_, err = tx.Exec(t.Context(), "LOCK TABLE dev_ping")
	check(t, err)

	status := make(chan int, 1)
	go func() { status <- p.status("/dev/ping/" + id.String()) }()
	waitFor(t, "the request to wait for the lock", 5*time.Second, func() bool {
		return e.count("SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND wait_event_type = 'Lock'", e.name) == 1
	})
	released := make(chan error, 1)
	time.AfterFunc(time.Second, func() { released <- tx.Rollback(t.Context()) })
	took := p.stop()
	check(t, <-released)
	if got := <-status; got != 200 {
		t.Errorf("the running request got %d, want 200", got)
	}
	t.Logf("stopped in %s with a running request and no collector", took)
}

func TestMigrationsUpDownUp(t *testing.T) {
	e := newEnv(t) // has applied them once
	schema := func() string {
		var s string
		check(t, e.db.QueryRow(t.Context(), `SELECT coalesce(string_agg(x, E'\n' ORDER BY x), '') FROM (
			SELECT table_name || '.' || column_name || ' ' || data_type FROM information_schema.columns
				WHERE table_schema = 'public' AND table_name <> 'audit'
			UNION ALL SELECT grantee || ' ' || privilege_type || ' ' || table_name FROM information_schema.table_privileges
				WHERE table_schema = 'public' AND grantee = 'search_app') AS t(x)`).Scan(&s))
		return s
	}
	full := schema()
	if strings.Contains(full, "search_app INSERT schema_migrations") || !strings.Contains(full, "search_app INSERT processed_event") {
		t.Errorf("rights of the app role:\n%s", full)
	}
	if e.count(`SELECT has_table_privilege('search_app', 'inbox_migrations',
		'SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')::int`) != 0 {
		t.Error("the app role has a right on inbox_migrations")
	}
	for strings.Contains(e.dbmate("status"), "[X]") {
		e.dbmate("rollback")
	}
	// processed_event stays, it belongs to the module inbox.
	if got := schema(); !strings.Contains(got, "search_app INSERT processed_event") || strings.Contains(got, "dev_ping") ||
		!strings.Contains(got, "search_app INSERT schema_migrations") {
		t.Errorf("after down:\n%s", got)
	}
	e.dbmate("--migration-lock", "migrate", "--strict")
	if got := schema(); got != full {
		t.Errorf("after up, down, up:\n%s\nwant:\n%s", got, full)
	}
}
