package telemetry_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/signalforge/signalforge/internal/enrich"
	"github.com/signalforge/signalforge/internal/enricher"
	"github.com/signalforge/signalforge/internal/ingester"
	"github.com/signalforge/signalforge/internal/kafka"
	"github.com/signalforge/signalforge/internal/source"
	"github.com/signalforge/signalforge/internal/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	tracetest "go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestDisabledRuntimeExportsNoSpansAndShutsDown(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	runtime, err := telemetry.NewRuntime(telemetry.Config{ServiceName: "test"}, exporter)
	if err != nil {
		t.Fatal(err)
	}
	_, span := runtime.TracerProvider.Tracer("test").Start(context.Background(), "not-exported")
	span.End()
	if got := exporter.GetSpans(); len(got) != 0 {
		t.Fatalf("exported spans = %d, want 0", len(got))
	}
	if err := runtime.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestKafkaTraceContextLinksIngesterAndEnricherSpans(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	runtime, err := telemetry.NewRuntime(telemetry.Config{Enabled: true, ServiceName: "test"}, exporter)
	if err != nil {
		t.Fatal(err)
	}
	otel.SetTracerProvider(runtime.TracerProvider)
	t.Cleanup(func() {
		_ = runtime.Shutdown(context.Background())
		otel.SetTracerProvider(trace.NewNoopTracerProvider())
	})

	publisher := &tracePublisher{}
	event := source.RawEvent{ID: "event-1", Repo: "acme/widget", EventType: "PushEvent"}
	service := ingester.New(traceSource{event: event}, publisher, "events.raw", time.Now)
	if err := service.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	consumer := &traceConsumer{record: publisher.record}
	worker := enricher.New(consumer, traceLLM{}, traceStore{})
	if err := worker.Run(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	spans := exporter.GetSpans()
	byName := map[string]tracetest.SpanStub{}
	for _, span := range spans {
		byName[span.Name] = span
	}
	assertParent(t, byName, "ingester.source.fetch", "ingester.poll")
	assertParent(t, byName, "ingester.publish", "ingester.poll")
	assertParent(t, byName, "kafka.consume", "ingester.publish")
	assertParent(t, byName, "enricher.enrich", "kafka.consume")
	assertParent(t, byName, "enricher.persist", "kafka.consume")
	assertParent(t, byName, "kafka.commit", "kafka.consume")
	if value, ok := spanAttribute(byName["kafka.consume"], "messaging.system"); !ok || value.AsString() != "kafka" {
		t.Fatalf("kafka.consume messaging.system = %v, want kafka", value)
	}
}

func assertParent(t *testing.T, spans map[string]tracetest.SpanStub, child, parent string) {
	t.Helper()
	childSpan, childOK := spans[child]
	parentSpan, parentOK := spans[parent]
	if !childOK || !parentOK {
		t.Fatalf("spans missing child=%q parent=%q: %#v", child, parent, spans)
	}
	if childSpan.Parent.SpanID() != parentSpan.SpanContext.SpanID() || childSpan.SpanContext.TraceID() != parentSpan.SpanContext.TraceID() {
		t.Fatalf("%s is not child of %s", child, parent)
	}
}

func spanAttribute(span tracetest.SpanStub, key string) (attribute.Value, bool) {
	for _, attribute := range span.Attributes {
		if string(attribute.Key) == key {
			return attribute.Value, true
		}
	}
	return attribute.Value{}, false
}

type traceSource struct{ event source.RawEvent }

func (s traceSource) Fetch(context.Context) ([]source.RawEvent, error) {
	return []source.RawEvent{s.event}, nil
}
func (traceSource) Name() string { return "fixture" }

type tracePublisher struct{ record *kgo.Record }

func (p *tracePublisher) Publish(ctx context.Context, topic string, event source.RawEvent) error {
	var err error
	p.record, err = kafka.MessageForEvent(ctx, topic, event)
	return err
}
func (*tracePublisher) Close() {}

type traceConsumer struct{ record *kgo.Record }

func (c *traceConsumer) Fetch(context.Context) (*kgo.Record, error) {
	if c.record == nil {
		return nil, context.Canceled
	}
	record := c.record
	c.record = nil
	return record, nil
}
func (*traceConsumer) Commit(context.Context, *kgo.Record) error { return nil }

type traceLLM struct{}

func (traceLLM) Enrich(context.Context, enrich.RawEvent) (enrich.Enrichment, error) {
	return enrich.Enrichment{Category: "other", Summary: "trace test", Tags: []string{}}, nil
}

type traceStore struct{}

func (traceStore) Upsert(context.Context, source.RawEvent, []byte, enrich.Enrichment) error {
	return nil
}

func TestEnabledRuntimeExportsAndFlushesSpans(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	runtime, err := telemetry.NewRuntime(telemetry.Config{Enabled: true, ServiceName: "test"}, exporter)
	if err != nil {
		t.Fatal(err)
	}
	_, span := runtime.TracerProvider.Tracer("test").Start(context.Background(), "flushed")
	span.End()
	if got := exporter.GetSpans(); len(got) != 1 || got[0].Name != "flushed" {
		t.Fatalf("exported spans before shutdown = %#v", got)
	}
	if err := runtime.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestTraceHandlerAddsTraceAndCorrelationIDs(t *testing.T) {
	var output bytes.Buffer
	provider := sdktrace.NewTracerProvider()
	ctx, span := provider.Tracer("test").Start(context.Background(), "operation")
	defer span.End()
	logger := slog.New(telemetry.TraceHandler(slog.NewJSONHandler(&output, nil)))
	logger.InfoContext(ctx, "traceable")
	if got, want := output.String(), span.SpanContext().TraceID().String(); !strings.Contains(got, `"trace_id":"`+want+`"`) || !strings.Contains(got, `"correlation_id":"`+want+`"`) {
		t.Fatalf("log = %s", got)
	}
}
