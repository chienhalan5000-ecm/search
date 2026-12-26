package inbox

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	platform "github.com/chienhalan5000-ecm/go-platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const canary = "0901234567" // must never reach a log or a dead letter

// The sample handler cannot fail in these ways, so they are tested with handlers of their own on a real PostgreSQL and
// Kafka. An empty reason means that the partition waits.
func TestWhoIsToBlame(t *testing.T) {
	run := func(sql string, args ...any) Handler {
		return func(ctx context.Context, tx pgx.Tx, _ Event) (bool, error) {
			_, err := tx.Exec(ctx, sql, args...)
			return true, err
		}
	}
	for name, c := range map[string]struct {
		handler Handler
		reason  string
	}{
		"same id twice in one upsert": {run("INSERT INTO item VALUES (1), (1) ON CONFLICT (id) DO UPDATE SET id = 1"), "21000"},
		"view refuses the row":        {run("INSERT INTO small_item VALUES (100)"), "44000"},
		"text too long for tsvector":  {run("SELECT to_tsvector('simple', string_agg(n::text, ' ')) FROM generate_series(1, 200000) n"), "54000"},
		"trigger refuses the row":     {run("INSERT INTO item VALUES (-1)"), "P0001"},
		"value does not fit the type": {run("SELECT $1::int", []string{canary}), "encode"},
		"column does not fit the variable": {func(ctx context.Context, tx pgx.Tx, _ Event) (bool, error) {
			var n uint64
			return true, tx.QueryRow(ctx, "SELECT -"+canary+"::numeric").Scan(&n)
		}, "column 0"},
		"another store is away": {func(context.Context, pgx.Tx, Event) (bool, error) {
			return false, fmt.Errorf("product view: %w", platform.ErrUnavailable)
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			reason := deadLetterOf(t, c.handler)
			if c.reason == "" && reason != "" || !strings.Contains(reason, c.reason) || strings.Contains(reason, canary) {
				t.Errorf("reason %q, want one with %q", reason, c.reason)
			}
		})
	}
}

// deadLetterOf lets a consumer handle one event and returns the reason in the dead letter, "" when the event still waits
// after a time that is long enough for all attempts.
func deadLetterOf(t *testing.T, handler Handler) (reason string) {
	dsn := url.URL{Scheme: "postgres", User: url.UserPassword("postgres", os.Getenv("TEST_PG_PASSWORD")),
		Host: os.Getenv("TEST_PG_HOST") + ":5432", Path: "postgres"}
	cfg, err := pgxpool.ParseConfig(dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1 // which has the temporary tables
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `CREATE TEMP TABLE processed_event (event_id uuid PRIMARY KEY);
			CREATE TEMP TABLE item (id int PRIMARY KEY);
			CREATE TEMP VIEW small_item AS SELECT id FROM item WHERE id < 100 WITH CHECK OPTION;
			CREATE FUNCTION pg_temp.refuse() RETURNS trigger LANGUAGE plpgsql AS
				$$ BEGIN RAISE EXCEPTION 'no item for `+canary+`'; END $$;
			CREATE TRIGGER refuse BEFORE INSERT ON item FOR EACH ROW WHEN (NEW.id < 0) EXECUTE FUNCTION pg_temp.refuse()`)
		return err
	}
	db, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	topic := "platform-test." + uuid.New().String()
	client, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("TEST_KAFKA_ADMIN")), kgo.ConsumeTopics(topic),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	if _, err := admin.CreateTopic(t.Context(), 1, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	defer admin.DeleteTopic(context.Background(), topic)

	c := &Consumer{db: db, client: client, deadLetters: topic, handlers: map[string]Handler{"test.event": handler}}
	if err := c.measure(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	if !c.handle(ctx, &kgo.Record{Topic: "test.events", Value: []byte("{}"), Headers: []kgo.RecordHeader{
		{Key: "event_id", Value: []byte(uuid.New().String())}, {Key: "type", Value: []byte("test.event")}, {Key: "version", Value: []byte("1")},
	}}) {
		return ""
	}
	fetches := client.PollFetches(t.Context())
	if err := fetches.Err(); err != nil {
		t.Fatal(err)
	}
	return headerOf(fetches.Records()[0], "dlq_reason")
}
