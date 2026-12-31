package inbox

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	platform "github.com/chienhalan5000-ecm/go-platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The way of a service, NewConsumer and Run, with the Kafka user and the rights of the platform: an event that comes twice, a
// bad one while the dead-letter topic is missing, and a good one after it. A killed worker, moved partitions and cut
// connections are tested through the worker of search.
func TestRun(t *testing.T) {
	d := newDatabase(t, "run")
	d.migrate(t, true)
	d.exec(t, "CREATE TABLE item (seq bigint GENERATED ALWAYS AS IDENTITY, id uuid)")
	db, err := pgxpool.New(t.Context(), address("run_migrate", "run_db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	kafka, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("TEST_KAFKA_ADMIN")), kgo.MetadataMinAge(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer kafka.Close()
	admin := kadm.NewClient(kafka)
	const dlq = "sample.dlq"
	topic, group := "other."+uuid.New().String(), "sample."+uuid.New().String()
	if _, err := admin.CreateTopic(t.Context(), 1, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	defer admin.DeleteTopic(context.Background(), topic)
	if _, err := admin.DeleteTopic(t.Context(), dlq); err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Fatal(err)
	}

	var calls atomic.Int32
	store := func(ctx context.Context, tx pgx.Tx, e Event) (bool, error) {
		calls.Add(1)
		var payload struct{ ID uuid.UUID }
		if err := e.Decode(&payload); err != nil {
			return false, err
		}
		_, err := tx.Exec(ctx, "INSERT INTO item (id) VALUES ($1)", payload.ID)
		return true, err
	}
	event := func(id, payload string) *kgo.Record {
		return &kgo.Record{Topic: topic, Key: []byte("key"), Value: []byte(payload), Headers: []kgo.RecordHeader{
			{Key: "event_id", Value: []byte(id)}, {Key: "type", Value: []byte("other.made")}, {Key: "version", Value: []byte("1")}}}
	}
	good := func(id string) *kgo.Record { return event(id, `{"id":"`+id+`"}`) }
	first, bad, last := uuid.New().String(), uuid.New().String(), uuid.New().String()
	if err := kafka.ProduceSync(t.Context(), good(first), good(first), event(bad, canary), good(last)).FirstErr(); err != nil {
		t.Fatal(err)
	}

	stored := func() string {
		return d.text(t, "SELECT coalesce(string_agg(id::text, ' ' ORDER BY seq), '') FROM item")
	}
	// finished is how many messages the group has committed.
	finished := func() int64 {
		offsets, err := admin.FetchOffsets(t.Context(), group)
		if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			t.Fatal(err)
		}
		at, _ := offsets.Lookup(topic, 0)
		return at.At
	}
	waitFor := func(what string, done func() bool) {
		t.Helper()
		for end := time.Now().Add(30 * time.Second); !done(); time.Sleep(50 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("timeout: %s; stored %q, %d messages finished", what, stored(), finished())
			}
		}
	}

	consumer, err := NewConsumer(platform.KafkaConfig{Brokers: []string{"kafka:9092"}, Username: "sample", Password: os.Getenv("TEST_KAFKA_PASSWORD")},
		db, group, []string{topic}, dlq, map[string]Handler{"other.made": store})
	if err != nil {
		t.Fatal(err)
	}
	stop, cancel := context.WithCancel(t.Context())
	ended := make(chan struct{})
	go func() { consumer.Run(stop); close(ended) }()
	defer func() { cancel(); <-ended }()

	waitFor("the bad event", func() bool { return calls.Load() == 2 && finished() == 2 })
	time.Sleep(3 * time.Second) // longer than the interval of commits
	if stored() != first || finished() != 2 {
		t.Fatalf("without a dead-letter topic: stored %q, %d messages finished; want %q and 2", stored(), finished(), first)
	}
	if _, err := admin.CreateTopic(t.Context(), 1, 1, nil, dlq); err != nil {
		t.Fatal(err)
	}
	waitFor("the last event", func() bool { return stored() == first+" "+last })
	cancel()
	<-ended
	if n := finished(); n != 4 || calls.Load() != 3 {
		t.Errorf("%d messages finished after %d calls, want 4 after 3", n, calls.Load())
	}

	reader, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("TEST_KAFKA_ADMIN")), kgo.ConsumeTopics(dlq),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	fetches := reader.PollFetches(t.Context())
	if err := fetches.Err(); err != nil {
		t.Fatal(err)
	}
	letter := fetches.Records()[0]
	if fetches.NumRecords() != 1 || headerOf(letter, "event_id") != bad || string(letter.Value) != canary ||
		headerOf(letter, "dlq_topic") != topic || headerOf(letter, "dlq_offset") != "2" || strings.Contains(headerOf(letter, "dlq_reason"), canary) {
		t.Errorf("%d dead letters, the first: %v", fetches.NumRecords(), letter)
	}
}
