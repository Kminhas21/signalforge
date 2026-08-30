package kafka

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/signalforge/signalforge/internal/source"
	"github.com/signalforge/signalforge/internal/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

type Producer struct{ client *kgo.Client }

func NewProducer(brokers []string) (*Producer, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Producer{client: client}, nil
}

func (p *Producer) Publish(ctx context.Context, topic string, event source.RawEvent) error {
	ctx, span := otel.Tracer("signalforge/kafka").Start(ctx, "kafka.publish")
	span.SetAttributes(attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", topic))
	defer span.End()
	message, err := MessageForEvent(ctx, topic, event)
	if err != nil {
		return err
	}
	return p.client.ProduceSync(ctx, message).FirstErr()
}

func (p *Producer) Close() { p.client.Close() }

func MessageForEvent(ctx context.Context, topic string, event source.RawEvent) (*kgo.Record, error) {
	value, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("marshal event: %w", err)
	}
	traceparent := telemetry.Traceparent(ctx)
	if traceparent == "" {
		traceID := make([]byte, 16)
		spanID := make([]byte, 8)
		if _, err := rand.Read(traceID); err != nil {
			return nil, fmt.Errorf("generate trace id: %w", err)
		}
		if _, err := rand.Read(spanID); err != nil {
			return nil, fmt.Errorf("generate span id: %w", err)
		}
		traceparent = "00-" + hex.EncodeToString(traceID) + "-" + hex.EncodeToString(spanID) + "-01"
	}
	return &kgo.Record{Topic: topic, Key: []byte(event.Repo), Value: value, Headers: []kgo.RecordHeader{{Key: "traceparent", Value: []byte(traceparent)}}}, nil
}
