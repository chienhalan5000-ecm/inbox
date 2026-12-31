package inbox

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
	"uuid"

	platform "github.com/chienhalan5000-ecm/go-platform"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// What the cleanup costs the events that are handled meanwhile. bench/run.sh runs it, bench/RESULTS.md has the numbers.
//
// Each round fills processed_event with 1M rows and publishes events at a fixed rate to a real consumer. In a round "cleanup" the
// rows are too old and the consumer deletes them, in a round "idle" they are not and the same calls find nothing. The rounds
// alternate. The time of an event is from the moment it is given to Kafka until its transaction is committed.
func TestBenchCleanup(t *testing.T) {
	out := os.Getenv("BENCH_OUT") // out/<date>-<this>-cleanup.bench and -idle.bench
	if out == "" {
		t.Skip("only with BENCH_OUT, see bench/run.sh")
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	files := map[string]*os.File{}
	for _, variant := range []string{"cleanup", "idle"} {
		f, err := os.OpenFile(out+"-"+variant+".bench", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		files[variant] = f
		fmt.Fprint(f, os.Getenv("BENCH_HEADER"), "\nUnit total-B assume=exact better=lower\nUnit row-B assume=exact better=lower\n")
	}
	spans := &commits{}
	otel.SetTracerProvider(spans)
	window := 5 * time.Second // of a round "idle"; as long as the cleanup before it took
	for round := range 11 {
		for _, variant := range []string{"cleanup", "idle"} {
			latencies, took, size := benchRound(t, spans, variant == "cleanup", window)
			if variant == "cleanup" {
				window = took
			}
			if round == 0 {
				continue // warms up
			}
			slices.Sort(latencies)
			at := func(p float64) int64 { return latencies[int(p*float64(len(latencies)-1))].Nanoseconds() }
			line := fmt.Sprintf("BenchmarkEvent/200_per_s %d %d p50-ns/op %d p95-ns/op %d p99-ns/op %d max-ns/op\n",
				len(latencies), at(0.5), at(0.95), at(0.99), at(1))
			if variant == "cleanup" {
				line += fmt.Sprintf("BenchmarkCleanup/1M_rows 1 %d ns/op\n", took.Nanoseconds())
			}
			if round == 1 {
				line += fmt.Sprintf("BenchmarkSize/1M_rows 1 %d total-B %d row-B\n", size, size/1_000_000)
			}
			fmt.Fprint(files[variant], line)
			t.Log(variant, line)
		}
	}
}

func benchRound(t *testing.T, spans *commits, old bool, window time.Duration) (latencies []time.Duration, took time.Duration, size int64) {
	const partitions, rate = 5, 200
	d := newDatabase(t, "bench")
	d.migrate(t, true)
	age := "10 days"
	if old {
		age = "40 days"
	}
	d.exec(t, "ALTER FUNCTION inbox_cleanup() RENAME TO away") // so that the cleanup begins with the events
	d.exec(t, "INSERT INTO processed_event SELECT uuidv7(shift => -interval '"+age+"' + n * interval '1 ms'), now() - interval '"+age+
		"' + n * interval '1 ms' FROM generate_series(1, 1000000) n")
	d.exec(t, "VACUUM ANALYZE processed_event")
	if _, err := connect(t, "postgres", "bench_db").Exec(t.Context(), "CHECKPOINT"); err != nil {
		t.Fatal(err)
	}
	if err := d.conn.QueryRow(t.Context(), "SELECT pg_total_relation_size('processed_event')").Scan(&size); err != nil {
		t.Fatal(err)
	}

	kafka, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("TEST_KAFKA_ADMIN")), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerLinger(0))
	if err != nil {
		t.Fatal(err)
	}
	defer kafka.Close()
	topic, group := "other."+uuid.New().String(), "sample."+uuid.New().String()
	if _, err := kadm.NewClient(kafka).CreateTopic(t.Context(), partitions, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	defer kadm.NewClient(kafka).DeleteTopic(context.Background(), topic)
	db := d.pool(t)
	defer db.Close()
	consumer, err := NewConsumer(platform.KafkaConfig{Brokers: []string{"kafka:9092"}, Username: "sample", Password: os.Getenv("TEST_KAFKA_PASSWORD")},
		db, group, []string{topic}, "sample.dlq", map[string]Handler{
			"other.made": func(ctx context.Context, _ pgx.Tx, e Event) (bool, error) {
				var sent int64
				err := e.Decode(&sent)
				if s, ok := trace.SpanFromContext(ctx).(*commitSpan); ok {
					s.sent = sent
				}
				return true, err
			}})
	if err != nil {
		t.Fatal(err)
	}
	consumer.cleanup = 5 * time.Millisecond
	stop, cancel := context.WithCancel(t.Context())
	var running sync.WaitGroup
	running.Go(func() { consumer.Run(stop) })
	defer func() { cancel(); running.Wait() }()

	publish := func(n int) {
		payload, _ := json.Marshal(time.Now().UnixNano())
		kafka.Produce(t.Context(), &kgo.Record{Topic: topic, Partition: int32(n % partitions), Value: payload, Headers: []kgo.RecordHeader{
			{Key: "event_id", Value: []byte(uuid.NewV7().String())}, {Key: "type", Value: []byte("other.made")},
			{Key: "version", Value: []byte(strconv.Itoa(n + 1))}}}, func(_ *kgo.Record, err error) {
			if err != nil {
				t.Error(err)
			}
		})
	}
	settled := func(n int) {
		for end := time.Now().Add(30 * time.Second); spans.count() < n; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%d of %d events handled", spans.count(), n)
			}
		}
	}
	for n := range partitions * 20 { // joins the group and warms up
		publish(n)
	}
	settled(partitions * 20)
	spans.take()

	d.exec(t, "ALTER FUNCTION away() RENAME TO inbox_cleanup")
	start := time.Now()
	done := make(chan struct{})
	watcher := connect(t, "bench_migrate", "bench_db")
	go func() {
		defer close(done)
		for left := true; old && left; time.Sleep(20 * time.Millisecond) {
			if err := watcher.QueryRow(t.Context(), "SELECT EXISTS (SELECT FROM processed_event WHERE processed_at < now() - interval '30 days')").Scan(&left); err != nil {
				t.Error(err)
				return
			}
		}
		took = time.Since(start)
	}()
	n := 0
	tick := time.NewTicker(time.Second / rate)
	defer tick.Stop()
	for working := true; working; n++ {
		<-tick.C
		publish(n)
		select {
		case <-done:
			working = !old && time.Since(start) < window
		default:
		}
	}
	settled(n)
	return spans.take(), cmp.Or(took, window), size
}

// commits is a tracer that notes when the span of an event ends, which is right after the COMMIT.
type commits struct {
	noop.TracerProvider
	mu   sync.Mutex
	took []time.Duration
}

type commitTracer struct {
	noop.Tracer
	to *commits
}

type commitSpan struct {
	noop.Span
	to   *commits
	sent int64
}

func (c *commits) Tracer(string, ...trace.TracerOption) trace.Tracer { return commitTracer{to: c} }

func (t commitTracer) Start(ctx context.Context, _ string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	s := &commitSpan{to: t.to}
	return trace.ContextWithSpan(ctx, s), s
}

func (s *commitSpan) End(...trace.SpanEndOption) {
	s.to.mu.Lock()
	defer s.to.mu.Unlock()
	s.to.took = append(s.to.took, time.Since(time.Unix(0, s.sent)))
}

func (c *commits) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.took)
}

func (c *commits) take() (all []time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	all, c.took = c.took, nil
	return all
}
