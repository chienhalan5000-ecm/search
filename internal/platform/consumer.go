package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const (
	maxAttempts      = 5                      // before a message goes to the dead-letter topic
	firstRetry       = 200 * time.Millisecond // doubles: about 3 seconds for all attempts
	maxOutagePause   = 5 * time.Second        // between attempts while the database is away
	attemptTimeout   = 6 * time.Second        // longer than the statement_timeout of the app role
	releaseTimeout   = 7 * time.Second        // for the running attempt of a partition that is taken away
	kafkaTimeout     = 2 * time.Second        // for the last commit and for leaving the group
	commitInterval   = time.Second            // a crash repeats the work of about this long
	sessionTimeout   = 15 * time.Second       // after a crash the partitions wait this long for a new worker
	pollRecords      = 500
	fetchWait        = 500 * time.Millisecond // a resumed partition can wait this long for its next fetch
	fetchMaxBytes    = 1 << 20                // a waiting record keeps its whole fetch in memory
	partitionMaxSize = 256 << 10
)

// Event is one message of the outbox relay.
type Event struct {
	ID      uuid.UUID
	Type    string
	payload []byte
}

// Decode reads the payload. Unknown fields are fine: publishers add fields before consumers know them. The error says
// where the payload is wrong, never what it contains, because it goes to the log.
func (e Event) Decode(into any) error {
	err := json.Unmarshal(e.payload, into)
	var syntax *json.SyntaxError
	var field *json.UnmarshalTypeError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &syntax):
		return fmt.Errorf("payload: not valid JSON at byte %d", syntax.Offset)
	case errors.As(err, &field):
		return fmt.Errorf("payload: field %q has the wrong type", field.Field)
	default:
		return errors.New("payload: a field has a value that is not allowed")
	}
}

// Handler stores the result of one event. tx also holds the row that marks the event as done, so both commit or neither.
// applied is false when the event changes nothing because a newer version is already there. The handler may run again for
// the same event, so it must not do anything that a rollback does not undo. An error text must not quote the payload.
type Handler func(ctx context.Context, tx pgx.Tx, e Event) (applied bool, err error)

// errUnavailable marks errors that the message did not cause. They never lead to a dead letter.
var errUnavailable = errors.New("database unavailable")

// Consumer handles the events of some topics in one consumer group.
//
//   - Every event is handled at least once, and its result is stored once: event_id is saved in the same transaction.
//   - Events of one partition, and so of one key, are handled one after the other. A failing event holds up only its own
//     partition.
//   - An offset is committed only after the transaction, or after Kafka has confirmed the dead letter.
type Consumer struct {
	client      *kgo.Client
	db          *pgxpool.Pool
	group       string
	topics      []string
	deadLetters string
	handlers    map[string]Handler
	joined      atomic.Bool
	counters    map[string]metric.Int64Counter

	mu   sync.Mutex
	busy map[topicPartition]*partition // only partitions with records in work
}

type topicPartition struct {
	topic     string
	partition int32
}

// partition is one goroutine and the records it has to handle. It ends when it runs out of records.
type partition struct {
	topicPartition
	ctx    context.Context // ends when the partition is taken away
	cancel context.CancelFunc
	done   chan struct{}

	// Guarded by Consumer.mu.
	queue   []*kgo.Record
	paused  bool
	current *kgo.Record
	end     int64 // offset after the last record that Kafka has
}

func NewConsumer(cfg KafkaConfig, db *pgxpool.Pool, group string, topics []string, deadLetters string,
	handlers map[string]Handler) (*Consumer, error) {
	c := &Consumer{db: db, group: group, topics: topics, deadLetters: deadLetters, handlers: handlers,
		busy: map[topicPartition]*partition{}}
	if err := c.measure(); err != nil {
		return nil, err
	}
	var err error
	c.client, err = kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.SASL(scram.Auth{User: cfg.Username, Pass: cfg.Password}.AsSha512Mechanism()),
		kgo.ClientID(group),
		kgo.WithLogger(kafkaLog{}),

		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), // a new group reads everything that is there
		kgo.SessionTimeout(sessionTimeout),
		kgo.FetchMaxWait(fetchWait),
		kgo.FetchMaxBytes(fetchMaxBytes),
		kgo.FetchMaxPartitionBytes(partitionMaxSize),

		// Only marked records are committed. Partitions cannot be taken away between a poll and AllowRebalance, so
		// every polled record is known to dispatch before release runs.
		kgo.AutoCommitMarks(),
		kgo.AutoCommitInterval(commitInterval),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			slog.Info("joined the group", "group", group, "new_partitions", assigned)
			c.joined.Store(true)
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
			slog.Info("giving partitions away", "group", group, "partitions", revoked)
			c.release(revoked)
			c.commit(ctx)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			slog.Warn("lost the group membership", "group", group, "partitions", lost)
			c.joined.Store(false)
			c.release(lost)
		}),

		// For dead letters.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.NoCompression()), // clients in other languages may not read snappy
	)
	return c, err
}

// Ready says whether the worker is a member of its group.
func (c *Consumer) Ready() error {
	if !c.joined.Load() {
		return errors.New("not a member of the consumer group")
	}
	return nil
}

// Run consumes until stop ends. Then it finishes the running transactions, commits their offsets and leaves the group.
func (c *Consumer) Run(stop context.Context) {
	for {
		fetches := c.client.PollRecords(stop, pollRecords)
		if stop.Err() != nil {
			break
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			slog.Error("cannot read from Kafka", "topic", topic, "partition", partition, "error", err.Error())
		})
		fetches.EachPartition(c.dispatch)
		c.client.AllowRebalance()
	}
	c.client.AllowRebalance()
	c.release(nil)
	c.commit(context.Background())
	// Leaving waits for a rebalance that is going on, and that can wait for the session of a dead worker to end. Close
	// waits for the same without a limit, so after a timeout only the end of the process is left.
	ctx, cancel := context.WithTimeout(context.Background(), kafkaTimeout)
	defer cancel()
	if err := c.client.LeaveGroupContext(ctx); err != nil {
		slog.Warn("did not leave the group cleanly", "error", err.Error())
		return
	}
	c.client.Close()
}

// commit stores the offsets of the finished events now instead of within commitInterval.
func (c *Consumer) commit(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, kafkaTimeout)
	defer cancel()
	if err := c.client.CommitMarkedOffsets(ctx); err != nil {
		slog.Warn("offsets not committed, some events will come again", "error", err.Error())
	}
}

// dispatch gives records to the goroutine of their partition.
func (c *Consumer) dispatch(fetched kgo.FetchTopicPartition) {
	if len(fetched.Records) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	key := topicPartition{fetched.Topic, fetched.Partition}
	p := c.busy[key]
	if p == nil {
		p = &partition{topicPartition: key, done: make(chan struct{})}
		p.ctx, p.cancel = context.WithCancel(context.Background())
		c.busy[key] = p
		defer func() { go c.work(p) }()
	} else if !p.paused {
		// One batch in work and one waiting are enough. This bounds the memory when the database is slow.
		p.paused = true
		c.client.PauseFetchPartitions(map[string][]int32{key.topic: {key.partition}})
	}
	p.queue = append(p.queue, fetched.Records...)
	p.end = fetched.HighWatermark
}

func (c *Consumer) work(p *partition) {
	defer close(p.done)
	defer p.cancel()
	for {
		c.mu.Lock()
		records := p.queue
		p.queue = nil
		c.resume(p)
		if len(records) == 0 {
			if c.busy[p.topicPartition] == p {
				delete(c.busy, p.topicPartition)
			}
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
		for _, r := range records {
			c.mu.Lock()
			p.current = r
			c.mu.Unlock()
			if !c.handle(p.ctx, r) {
				return // taken away: release has already forgotten p, and the next owner starts at this record
			}
			c.client.MarkCommitRecords(r)
		}
	}
}

// resume needs c.mu.
func (c *Consumer) resume(p *partition) {
	if p.paused {
		p.paused = false
		c.client.ResumeFetchPartitions(map[string][]int32{p.topic: {p.partition}})
	}
}

// release stops the work on partitions, nil for all, and waits until the running attempts are over. Attempts have a time
// limit and pauses end at once, so the group never waits long for a worker whose database is away.
func (c *Consumer) release(partitions map[string][]int32) {
	var released []*partition
	c.mu.Lock()
	for key, p := range c.busy {
		if partitions == nil || slices.Contains(partitions[key.topic], key.partition) {
			p.cancel()
			c.resume(p)
			delete(c.busy, key)
			released = append(released, p)
		}
	}
	c.mu.Unlock()
	limit := time.After(releaseTimeout)
	for _, p := range released {
		select {
		case <-p.done:
		case <-limit:
			// Only a hanging dead-letter write gets here. Two workers may now handle the same event, which event_id
			// and version make harmless.
			slog.Warn("a partition was given away while its last event was still in work")
			return
		}
	}
}

// handle returns when the record is settled: stored, skipped or a dead letter. It returns false when ctx ended first.
func (c *Consumer) handle(ctx context.Context, r *kgo.Record) (settled bool) {
	typ := headerOf(r, "type")
	handler := c.handlers[typ]
	if handler == nil && typ != "" {
		c.count(r, "unknown")
		return true
	}
	// Only a real id may reach logs and traces, not whatever is in the header.
	id, idErr := uuid.Parse(headerOf(r, "event_id"))
	spanCtx, span := c.startSpan(ctx, r, id, typ)
	defer span.End()
	log := slog.With("topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "event_id", id.String(), "type", typ)
	attempt := func() (string, error) {
		switch {
		case typ == "":
			return "", errors.New("header type is missing")
		case idErr != nil:
			return "", errors.New("header event_id is missing or not a UUID")
		}
		return c.attempt(spanCtx, handler, Event{ID: id, Type: typ, payload: r.Value})
	}

	failures, outages := 0, 0
	for ctx.Err() == nil {
		outcome, err := attempt()
		if err == nil {
			c.count(r, outcome)
			return true
		}
		var pause time.Duration
		if errors.Is(err, errUnavailable) {
			outages++
			pause = backoff(outages, maxOutagePause)
			log.ErrorContext(spanCtx, "event waits for the database, will retry", "error", ErrorText(err), "retry_in", pause.String())
		} else if failures++; failures < maxAttempts {
			pause = backoff(failures, time.Minute)
			log.WarnContext(spanCtx, "event failed, will retry", "error", ErrorText(err), "retry_in", pause.String())
		} else {
			span.SetStatus(codes.Error, "")
			return c.deadLetter(ctx, spanCtx, log, r, ErrorText(err))
		}
		sleep(ctx, pause)
	}
	span.SetAttributes(attribute.String("error.type", "partition_revoked"))
	return false
}

// attempt runs the handler once in one transaction. It does not stop when the partition is taken away: finishing takes
// milliseconds, and an aborted transaction would be done again by the next owner.
func (c *Consumer) attempt(ctx context.Context, handler Handler, e Event) (outcome string, err error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), attemptTimeout)
	defer cancel()
	conn, err := c.db.Acquire(ctx)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errUnavailable, err)
	}
	defer conn.Release()
	defer func() { err = blame(err, conn.Conn()) }()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errUnavailable, err)
	}
	defer tx.Rollback(ctx) // does nothing after a commit

	tag, err := tx.Exec(ctx, "INSERT INTO processed_event (event_id) VALUES ($1) ON CONFLICT DO NOTHING", e.ID)
	if err != nil {
		return "", err
	}
	if tag.RowsAffected() == 0 {
		return "duplicate", nil
	}
	applied, err := call(ctx, handler, tx, e)
	if err != nil {
		return "", err
	}
	outcome = "applied"
	if !applied {
		outcome = "stale"
	}
	return outcome, tx.Commit(ctx)
}

// call turns a panic into an error. Otherwise one message could stop the worker again and again.
func call(ctx context.Context, handler Handler, tx pgx.Tx, e Event) (applied bool, err error) {
	defer func() {
		if v := recover(); v != nil {
			slog.ErrorContext(ctx, "event handler panicked", "stack", string(debug.Stack()))
			err = fmt.Errorf("handler panicked: %T", v) // the value could quote the payload
		}
	}()
	return handler(ctx, tx, e)
}

// blame decides whether the message or the database is the cause. Only errors that the data causes, and errors that the
// handler returned on a working connection, count against the message. In doubt the partition waits: a message that waits
// can still be handled, order included; one in the dead-letter topic needs a person.
func blame(err error, conn *pgx.Conn) error {
	var pg *pgconn.PgError
	switch {
	case err == nil || errors.Is(err, errUnavailable):
		return err
	case errors.As(err, &pg):
		if blamesData(pg) {
			return err
		}
	case !conn.IsClosed(): // pgx closes a connection after any network error or timeout
		return err
	}
	return fmt.Errorf("%w: %w", errUnavailable, err)
}

// deadLetter keeps the message as it is and adds why and from where. It does not give up: a message that is neither
// handled nor stored would be lost.
func (c *Consumer) deadLetter(ctx, spanCtx context.Context, log *slog.Logger, r *kgo.Record, reason string) (settled bool) {
	headers := append(slices.Clone(r.Headers),
		kgo.RecordHeader{Key: "dlq_reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq_topic", Value: []byte(r.Topic)},
		kgo.RecordHeader{Key: "dlq_partition", Value: strconv.AppendInt(nil, int64(r.Partition), 10)},
		kgo.RecordHeader{Key: "dlq_offset", Value: strconv.AppendInt(nil, r.Offset, 10)},
	)
	for failures := 1; ctx.Err() == nil; failures++ {
		// A new record every time: the client keeps the first context in it, and that one has ended.
		letter := &kgo.Record{Topic: c.deadLetters, Key: r.Key, Value: r.Value, Headers: headers}
		produceCtx, cancel := context.WithTimeout(context.WithoutCancel(spanCtx), attemptTimeout)
		err := c.client.ProduceSync(produceCtx, letter).FirstErr()
		cancel()
		if err == nil {
			log.ErrorContext(spanCtx, "event moved to the dead-letter topic", "reason", reason)
			c.count(r, "dead_lettered")
			return true
		}
		pause := backoff(failures, maxOutagePause)
		log.ErrorContext(spanCtx, "cannot write to the dead-letter topic, will retry", "error", err.Error(), "retry_in", pause.String())
		sleep(ctx, pause)
	}
	return false
}

// startSpan continues the trace of the request that caused the event.
func (c *Consumer) startSpan(ctx context.Context, r *kgo.Record, id uuid.UUID, typ string) (context.Context, trace.Span) {
	attrs := []attribute.KeyValue{
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.operation.name", "process"),
		attribute.String("messaging.operation.type", "process"),
		attribute.String("messaging.destination.name", r.Topic),
		attribute.String("messaging.destination.partition.id", strconv.Itoa(int(r.Partition))),
		attribute.String("messaging.consumer.group.name", c.group),
		attribute.Int64("messaging.kafka.offset", r.Offset),
		attribute.String("ecm.event_id", id.String()),
		attribute.String("ecm.event_type", typ),
	}
	return tracer.Start(propagator.Extract(ctx, headerCarrier{r}), "process "+r.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attrs...))
}

type headerCarrier struct{ record *kgo.Record }

func (h headerCarrier) Get(key string) string { return headerOf(h.record, key) }
func (h headerCarrier) Set(string, string)    {}
func (h headerCarrier) Keys() []string        { return nil }

func headerOf(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// measure registers the metrics. The outcome is part of the name because the collector removes attributes it does not
// know.
func (c *Consumer) measure() error {
	meter := otel.Meter("ecm/platform")
	c.counters = map[string]metric.Int64Counter{}
	for outcome, what := range map[string]string{
		"applied":       "Events that changed something",
		"stale":         "Events that came after a newer version",
		"duplicate":     "Events that were handled before",
		"unknown":       "Events of a type this service does not handle",
		"dead_lettered": "Events that could not be handled",
	} {
		counter, err := meter.Int64Counter("ecm.consumer."+outcome, metric.WithDescription(what))
		if err != nil {
			return err
		}
		c.counters[outcome] = counter
	}
	delay, err := meter.Float64ObservableGauge("ecm.consumer.delay", metric.WithUnit("s"),
		metric.WithDescription("Age of the oldest event in work, 0 when there is none"))
	if err != nil {
		return err
	}
	lag, err := meter.Int64ObservableGauge("ecm.consumer.lag",
		metric.WithDescription("Events that Kafka had at the last fetch and that are not finished"))
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, topic := range c.topics {
			oldest, waiting := 0.0, int64(0)
			for key, p := range c.busy {
				if key.topic == topic && p.current != nil {
					oldest = max(oldest, time.Since(p.current.Timestamp).Seconds())
					waiting += p.end - p.current.Offset
				}
			}
			o.ObserveFloat64(delay, oldest, topicAttribute(topic))
			o.ObserveInt64(lag, waiting, topicAttribute(topic))
		}
		return nil
	}, delay, lag)
	return err
}

func topicAttribute(topic string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("messaging.destination.name", topic))
}

func (c *Consumer) count(r *kgo.Record, outcome string) {
	c.counters[outcome].Add(context.Background(), 1, topicAttribute(r.Topic))
}

// kafkaLog passes warnings of the Kafka client on. They name brokers and topics, never the content of a message.
type kafkaLog struct{}

func (kafkaLog) Level() kgo.LogLevel { return kgo.LogLevelWarn }
func (kafkaLog) Log(_ kgo.LogLevel, msg string, keyvals ...any) {
	slog.Warn("kafka client: "+msg, keyvals...)
}

// backoff doubles from firstRetry up to limit, with jitter.
func backoff(failures int, limit time.Duration) time.Duration {
	d := min(limit, firstRetry<<min(failures-1, 20))
	return d/2 + rand.N(d/2)
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
