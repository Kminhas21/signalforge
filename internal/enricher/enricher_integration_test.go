//go:build integration

package enricher

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/signalforge/signalforge/internal/enrich"
	sfkafka "github.com/signalforge/signalforge/internal/kafka"
	"github.com/signalforge/signalforge/internal/source"
	"github.com/signalforge/signalforge/internal/store"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type deterministicLLM struct {
	output enrich.Enrichment
	calls  atomic.Int32
}

func (d *deterministicLLM) Enrich(context.Context, enrich.RawEvent) (enrich.Enrichment, error) {
	d.calls.Add(1)
	return d.output, nil
}

func TestKafkaToEnricherToPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	kafkaContainer, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = kafkaContainer.Terminate(context.Background()) })
	brokers, err := kafkaContainer.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}

	postgresContainer, err := tcpostgres.Run(ctx, "postgres:16.4",
		tcpostgres.WithDatabase("signalforge"),
		tcpostgres.WithUsername("signalforge"),
		tcpostgres.WithPassword("integration-only"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = postgresContainer.Terminate(context.Background()) })
	databaseURL, err := postgresContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}

	const topic = "events.raw.enricher.integration"
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kadm.NewClient(admin).CreateTopic(ctx, 1, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	admin.Close()

	fixture, err := os.ReadFile("../../testdata/events.raw.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var event source.RawEvent
	if err := json.Unmarshal(fixture, &event); err != nil {
		t.Fatal(err)
	}
	producer, err := sfkafka.NewProducer(brokers)
	if err != nil {
		t.Fatal(err)
	}
	if err := producer.Publish(ctx, topic, event); err != nil {
		t.Fatal(err)
	}
	if err := producer.Publish(ctx, topic, event); err != nil {
		t.Fatal(err)
	}
	producer.Close()

	db, err := store.Open(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.EnsureSchema(ctx); err != nil {
		t.Fatal(err)
	}
	consumer, err := NewKafkaConsumer(brokers, topic, "enricher")
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	want := enrich.Enrichment{Category: "feature", Summary: "Deterministic integration summary", Tags: []string{"fixture", "kafka"}}
	llm := &deterministicLLM{output: want}
	runCtx, stop := context.WithCancel(ctx)
	assertCtx, assertCancel := context.WithTimeout(ctx, 10*time.Second)
	defer assertCancel()
	runResult := make(chan error, 1)
	go func() { runResult <- New(consumer, llm, db).Run(runCtx) }()

	queryPool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer queryPool.Close()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		var category, summary string
		var tags []string
		var raw []byte
		var count int
		err = queryPool.QueryRow(assertCtx, `SELECT category, summary, tags, raw FROM events WHERE id = $1`, event.ID).Scan(&category, &summary, &tags, &raw)
		if err == nil && llm.calls.Load() == 2 {
			if err := queryPool.QueryRow(ctx, `SELECT count(*) FROM events WHERE id = $1`, event.ID).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 1 {
				t.Fatalf("rows for replayed event = %d, want 1", count)
			}
			if category != want.Category || summary != want.Summary || !reflect.DeepEqual(tags, want.Tags) {
				t.Fatalf("enrichment = (%q, %q, %v), want %#v", category, summary, tags, want)
			}
			var gotRaw, wantRaw any
			if json.Unmarshal(raw, &gotRaw) != nil || json.Unmarshal(fixture, &wantRaw) != nil || !reflect.DeepEqual(gotRaw, wantRaw) {
				t.Fatalf("raw = %s, want %s", raw, fixture)
			}
			break
		}
		select {
		case runErr := <-runResult:
			t.Fatalf("enricher stopped before row was visible: %v", runErr)
		case <-assertCtx.Done():
			t.Fatal(assertCtx.Err())
		case <-ticker.C:
		}
	}
	stop()
	if err := <-runResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() shutdown error = %v", err)
	}
}
