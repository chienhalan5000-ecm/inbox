package inbox

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	platform "github.com/chienhalan5000-ecm/go-platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	oldRows = "INSERT INTO processed_event SELECT uuidv7(), now() - interval '30 days 1 minute' FROM generate_series(1, 10001)"
	oldLeft = "SELECT count(*)::text FROM processed_event WHERE processed_at < now() - interval '30 days'"
)

// asApp connects with the role of the service.
func (d database) asApp(t *testing.T) *pgx.Conn { return connect(t, d.name+"_app", d.name+"_db") }

func cleanupOnce(t *testing.T, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) (deleted int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := db.QueryRow(ctx, "SELECT inbox_cleanup()").Scan(&deleted); err != nil {
		t.Fatal(err)
	}
	return deleted
}

func TestCleanupKeepsWhatIsYoungerThan30Days(t *testing.T) {
	d := newDatabase(t, "cleanup")
	d.migrate(t, true)
	d.exec(t, oldRows)
	d.exec(t, "INSERT INTO processed_event VALUES (uuidv7(), now() - interval '29 days 23 hours 59 minutes'), (uuidv7(), now())")
	app := d.asApp(t)
	for _, want := range []int{5000, 5000, 1, 0} {
		if n := cleanupOnce(t, app); n != want {
			t.Errorf("deleted %d rows, want %d", n, want)
		}
	}
	if n := d.text(t, "SELECT count(*)::text FROM processed_event"); n != "2" {
		t.Errorf("%s rows left, want the 2 young ones", n)
	}
}

func TestTwoCleanupsDoNotWaitForEachOther(t *testing.T) {
	d := newDatabase(t, "twice")
	d.migrate(t, true)
	d.exec(t, oldRows)
	first, err := d.asApp(t).Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	second := d.asApp(t)
	if n := cleanupOnce(t, first); n != 5000 {
		t.Errorf("the first deleted %d rows, want 5000", n)
	}
	if n := cleanupOnce(t, second); n != 0 {
		t.Errorf("the second deleted %d rows while the first was at it, want 0", n)
	}
	if err := first.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := cleanupOnce(t, second); n != 5000 {
		t.Errorf("the second deleted %d rows after the first, want 5000", n)
	}

	// The way of the consumers, at the same time.
	d.exec(t, oldRows)
	var wg sync.WaitGroup
	for range 4 {
		db := d.pool(t)
		wg.Go(func() {
			if _, err := (&Consumer{db: db}).deleteOld(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n := d.text(t, oldLeft); n != "0" {
		t.Errorf("%s old rows left, want 0", n)
	}
}

func TestTheServiceCannotChangeOrDeleteRows(t *testing.T) {
	d := newDatabase(t, "rights")
	d.migrate(t, true)
	app := d.asApp(t)
	for sql, allowed := range map[string]bool{
		"INSERT INTO processed_event (event_id) VALUES (uuidv7())":                        true,
		"INSERT INTO processed_event (event_id) VALUES (uuidv7()) ON CONFLICT DO NOTHING": true,
		"SELECT * FROM processed_event":                                                   true,
		"UPDATE processed_event SET processed_at = now()":                                 false,
		"DELETE FROM processed_event":                                                     false,
		"TRUNCATE processed_event":                                                        false,
		"CREATE OR REPLACE FUNCTION inbox_cleanup() RETURNS bigint LANGUAGE sql RETURN 1": false,
	} {
		_, err := app.Exec(t.Context(), sql)
		var pg *pgconn.PgError
		if refused := errors.As(err, &pg) && pg.Code == "42501"; allowed && err != nil || !allowed && !refused {
			t.Errorf("%s: %v, allowed should be %t", sql, err, allowed)
		}
	}
	if d.text(t, "SELECT has_function_privilege('public', 'inbox_cleanup()', 'EXECUTE')::text") != "false" {
		t.Error("every role may call inbox_cleanup")
	}
}

// logged keeps what slog writes until the test ends.
type logged struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *logged) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *logged) count(s string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.text.String(), s)
}

// A consumer with the role of the service, whose cleanup fails at first: it logs that, handles events, and deletes the old rows
// at a later try. An event of 29 days ago that comes again is still skipped after that.
func TestConsumerCleansUpWhileItWorks(t *testing.T) {
	logs := &logged{}
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	defer slog.SetDefault(before)
	d := newDatabase(t, "tidy")
	d.migrate(t, true)
	d.exec(t, oldRows)
	d.exec(t, "ALTER FUNCTION inbox_cleanup() RENAME TO away")
	again, id := uuid.New(), uuid.New()
	d.exec(t, "INSERT INTO processed_event VALUES ('"+again.String()+"', now() - interval '29 days')")

	kafka, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("TEST_KAFKA_ADMIN")), kgo.MetadataMinAge(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer kafka.Close()
	topic, group := "other."+uuid.New().String(), "sample."+uuid.New().String()
	if _, err := kadm.NewClient(kafka).CreateTopic(t.Context(), 1, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	defer kadm.NewClient(kafka).DeleteTopic(context.Background(), topic)
	publish := func(id uuid.UUID) {
		t.Helper()
		if err := kafka.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Value: []byte("{}"), Headers: []kgo.RecordHeader{
			{Key: "event_id", Value: []byte(id.String())}, {Key: "type", Value: []byte("other.made")}, {Key: "version", Value: []byte("1")},
		}}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	handled := make(chan uuid.UUID, 10)
	consumer, err := NewConsumer(platform.KafkaConfig{Brokers: []string{"kafka:9092"}, Username: "sample", Password: os.Getenv("TEST_KAFKA_PASSWORD")},
		d.pool(t), group, []string{topic}, "sample.dlq", map[string]Handler{
			"other.made": func(_ context.Context, _ pgx.Tx, e Event) (bool, error) { handled <- e.ID; return true, nil }})
	if err != nil {
		t.Fatal(err)
	}
	if consumer.cleanup != time.Hour {
		t.Errorf("cleanup every %s, want every hour", consumer.cleanup)
	}
	consumer.cleanup = 200 * time.Millisecond
	stop, cancel := context.WithCancel(t.Context())
	var running sync.WaitGroup
	running.Go(func() { consumer.Run(stop) })
	defer func() { cancel(); running.Wait() }()
	next := func() uuid.UUID {
		t.Helper()
		select {
		case id := <-handled:
			return id
		case <-time.After(30 * time.Second):
			t.Fatal("no event was handled")
			return uuid.UUID{}
		}
	}
	waitFor := func(what string, done func() bool) {
		t.Helper()
		for end := time.Now().Add(30 * time.Second); !done(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal("timeout: " + what)
			}
		}
	}

	waitFor("two failed tries", func() bool { return logs.count("old rows of processed_event not deleted") >= 2 })
	publish(id)
	if got := next(); got != id {
		t.Fatalf("handled %s, want %s", got, id)
	}
	if n := d.text(t, oldLeft); n != "10001" {
		t.Fatalf("%s old rows, want 10001 before the function is back", n)
	}
	d.exec(t, "ALTER FUNCTION away() RENAME TO inbox_cleanup")
	waitFor("the cleanup", func() bool { return d.text(t, oldLeft) == "0" })
	waitFor("the log line", func() bool { return logs.count("rows=10001") == 1 })
	last := uuid.New()
	publish(again)
	publish(last)
	if got := next(); got != last {
		t.Errorf("handled %s, want %s: the event of 29 days ago was handled again", got, last)
	}
}

func (d database) pool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	db, err := pgxpool.New(t.Context(), address(d.name+"_app", d.name+"_db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}
