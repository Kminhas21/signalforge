package enricher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/signalforge/signalforge/internal/enrich"
	"github.com/signalforge/signalforge/internal/source"
	"github.com/signalforge/signalforge/internal/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

type Consumer interface {
	Fetch(context.Context) (*kgo.Record, error)
	Commit(context.Context, *kgo.Record) error
}

type EventStore interface {
	Upsert(context.Context, source.RawEvent, []byte, enrich.Enrichment) error
}

type Service struct {
	consumer Consumer
	llm      enrich.LLMClient
	store    EventStore
}

func New(consumer Consumer, llm enrich.LLMClient, eventStore EventStore) *Service {
	return &Service{consumer: consumer, llm: llm, store: eventStore}
}

func (s *Service) Run(ctx context.Context) error {
	for {
		record, err := s.consumer.Fetch(ctx)
		if err != nil {
			return err
		}
		var event source.RawEvent
		if err := json.Unmarshal(record.Value, &event); err != nil {
			return fmt.Errorf("decode events.raw record: %w", err)
		}
		recordCtx := telemetry.ContextWithTraceparent(ctx, recordHeader(record, "traceparent"))
		recordCtx, consumeSpan := otel.Tracer("signalforge/enricher").Start(recordCtx, "kafka.consume")
		consumeSpan.SetAttributes(attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", record.Topic))
		enrichCtx, enrichSpan := otel.Tracer("signalforge/enricher").Start(recordCtx, "enricher.enrich")
		out, err := s.llm.Enrich(enrichCtx, event)
		enrichSpan.End()
		if err != nil {
			consumeSpan.End()
			return fmt.Errorf("enrich event %q: %w", event.ID, err)
		}
		if err := out.Validate(); err != nil {
			consumeSpan.End()
			return fmt.Errorf("validate enrichment for event %q: %w", event.ID, err)
		}
		persistCtx, persistSpan := otel.Tracer("signalforge/enricher").Start(recordCtx, "enricher.persist")
		err = s.store.Upsert(persistCtx, event, record.Value, out)
		persistSpan.End()
		if err != nil {
			consumeSpan.End()
			return err
		}
		commitCtx, commitSpan := otel.Tracer("signalforge/enricher").Start(recordCtx, "kafka.commit")
		err = s.consumer.Commit(commitCtx, record)
		commitSpan.End()
		consumeSpan.End()
		if err != nil {
			return fmt.Errorf("commit event %q offset: %w", event.ID, err)
		}
	}
}

func recordHeader(record *kgo.Record, key string) string {
	for _, header := range record.Headers {
		if header.Key == key {
			return string(header.Value)
		}
	}
	return ""
}

type KafkaConsumer struct {
	client  *kgo.Client
	pending []*kgo.Record
}

func NewKafkaConsumer(brokers []string, topic, group string) (*KafkaConsumer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	return &KafkaConsumer{client: client}, nil
}

func (c *KafkaConsumer) Fetch(ctx context.Context) (*kgo.Record, error) {
	if len(c.pending) > 0 {
		record := c.pending[0]
		c.pending = c.pending[1:]
		return record, nil
	}
	fetches := c.client.PollFetches(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var fetchErrors []error
	for _, fetchErr := range fetches.Errors() {
		fetchErrors = append(fetchErrors, fmt.Errorf("topic %q partition %d: %w", fetchErr.Topic, fetchErr.Partition, fetchErr.Err))
	}
	if err := errors.Join(fetchErrors...); err != nil {
		return nil, fmt.Errorf("fetch Kafka record: %w", err)
	}
	records := fetches.Records()
	if len(records) == 0 {
		return nil, fmt.Errorf("Kafka poll returned no records")
	}
	c.pending = append(c.pending, records[1:]...)
	return records[0], nil
}

func (c *KafkaConsumer) Commit(ctx context.Context, record *kgo.Record) error {
	return c.client.CommitRecords(ctx, record)
}

func (c *KafkaConsumer) Close() { c.client.Close() }
