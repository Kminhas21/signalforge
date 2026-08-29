//go:build integration

package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/signalforge/signalforge/internal/source"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func recordsFromFetches(fetches kgo.Fetches) ([]*kgo.Record, error) {
	var fetchErrors []error
	for _, fetchErr := range fetches.Errors() {
		fetchErrors = append(fetchErrors, fmt.Errorf("Kafka fetch error for topic %q partition %d: %w", fetchErr.Topic, fetchErr.Partition, fetchErr.Err))
	}
	if err := errors.Join(fetchErrors...); err != nil {
		return nil, err
	}
	return fetches.Records(), nil
}

func TestRecordsFromFetchesReportsEveryKafkaError(t *testing.T) {
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{{
		Topic: "events.raw.integration",
		Partitions: []kgo.FetchPartition{
			{Partition: 0, Err: errors.New("first fetch failure")},
			{Partition: 1, Err: errors.New("second fetch failure")},
		},
	}}}}

	_, err := recordsFromFetches(fetches)
	if err == nil {
		t.Fatal("recordsFromFetches() error = nil, want every Kafka fetch error")
	}
	for _, want := range []string{"partition 0: first fetch failure", "partition 1: second fetch failure"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("recordsFromFetches() error = %q, want %q", err, want)
		}
	}
}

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
	record, err := recordsFromFetches(consumer.PollFetches(ctx))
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
