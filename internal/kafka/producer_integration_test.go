//go:build integration

package kafka

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/signalforge/signalforge/internal/source"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestProducerPublishesKnownEventToKafka(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	container, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = container.Terminate(context.Background()) })
	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	adminClient, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kadm.NewClient(adminClient).CreateTopic(ctx, 1, 1, nil, "events.raw.integration"); err != nil {
		t.Fatal(err)
	}
	adminClient.Close()

	fixture, err := os.ReadFile("../../testdata/events.raw.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var event source.RawEvent
	if err := json.Unmarshal(fixture, &event); err != nil {
		t.Fatal(err)
	}

	producer, err := NewProducer(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := producer.Publish(ctx, "events.raw.integration", event); err != nil {
		t.Fatal(err)
	}

	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"events.raw.integration": {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	record, err := consumer.PollFetches(ctx).Records(), error(nil)
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(record) != 1 {
		t.Fatalf("records = %d, want 1", len(record))
	}
	if string(record[0].Key) != event.Repo {
		t.Fatalf("key = %q", record[0].Key)
	}
	if string(record[0].Value) != string(fixture) {
		var got, want map[string]any
		if json.Unmarshal(record[0].Value, &got) != nil || json.Unmarshal(fixture, &want) != nil || !mapsEqual(got, want) {
			t.Fatalf("value = %s, want %s", record[0].Value, fixture)
		}
	}
	if got := header(record[0].Headers, "traceparent"); !validTraceparent(got) {
		t.Fatalf("traceparent = %q", got)
	}
}
